//! Races at the actual immutable manifest publication boundary, not token checks.
use crate::{
    mutation::FixedVersionCommit, recovery::fence_with_handler, WriteIntent, WriteResolution,
};
use async_trait::async_trait;
use datafusion::arrow::{
    array::Int64Array,
    datatypes::{DataType, Field, Schema},
    record_batch::{RecordBatch, RecordBatchIterator},
};
use lance_sdk::{
    dataset::{
        write::{CommitBuilder, InsertBuilder},
        WriteMode, WriteParams,
    },
    io::ObjectStore,
    Dataset,
};
use lance_table::{
    format::{IndexMetadata, Manifest},
    io::commit::{
        CommitError, CommitHandler, ManifestLocation, ManifestNamingScheme, ManifestWriter,
        RenameCommitHandler,
    },
    transaction::Transaction,
};
use std::sync::Arc;
use tokio::sync::Semaphore;

#[derive(Debug)]
pub(super) struct Boundary {
    pub(super) arrived: Semaphore,
    pub(super) release: Semaphore,
    pub(super) lost_reply: bool,
    pub(super) never_publish: bool,
    pub(super) inner: Arc<dyn CommitHandler>,
}
impl Boundary {
    fn new(lost_reply: bool) -> Arc<Self> {
        Self::with_inner(lost_reply, Arc::new(RenameCommitHandler))
    }
    pub(super) fn with_inner(lost_reply: bool, inner: Arc<dyn CommitHandler>) -> Arc<Self> {
        Arc::new(Self {
            arrived: Semaphore::new(0),
            release: Semaphore::new(0),
            lost_reply,
            never_publish: false,
            inner,
        })
    }
}
#[async_trait]
impl CommitHandler for Boundary {
    async fn commit(
        &self,
        manifest: &mut Manifest,
        indices: Option<Vec<IndexMetadata>>,
        base: &object_store::path::Path,
        store: &ObjectStore,
        writer: ManifestWriter,
        naming: ManifestNamingScheme,
        transaction: Option<lance_table::format::Transaction>,
    ) -> Result<ManifestLocation, CommitError> {
        self.arrived.add_permits(1);
        self.release.acquire().await.unwrap().forget();
        if self.never_publish {
            return Err(CommitError::OtherError(lance_sdk::Error::io(
                "injected fence never published",
            )));
        }
        let result = self
            .inner
            .commit(manifest, indices, base, store, writer, naming, transaction)
            .await?;
        if self.lost_reply {
            Err(CommitError::OtherError(lance_sdk::Error::io(
                "injected lost fence response",
            )))
        } else {
            Ok(result)
        }
    }
}
fn reader(
    value: i64,
) -> RecordBatchIterator<std::vec::IntoIter<Result<RecordBatch, arrow_schema::ArrowError>>> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from(vec![value]))],
    )
    .unwrap();
    RecordBatchIterator::new(vec![Ok(batch)].into_iter(), schema)
}
async fn fixture() -> (tempfile::TempDir, Arc<Dataset>, Transaction, WriteIntent) {
    let dir = tempfile::tempdir().unwrap();
    let (ds, tx, intent) = fixture_at(dir.path().join("table.lance").to_str().unwrap()).await;
    (dir, ds, tx, intent)
}
pub(super) async fn fixture_at(uri: &str) -> (Arc<Dataset>, Transaction, WriteIntent) {
    use lance_sdk::io::{ObjectStoreParams, StorageOptionsAccessor};
    let params = WriteParams {
        store_params: Some(ObjectStoreParams {
            storage_options_accessor: Some(Arc::new(StorageOptionsAccessor::with_static_options(
                crate::storage_options(),
            ))),
            ..Default::default()
        }),
        ..Default::default()
    };
    let ds = Arc::new(Dataset::write(reader(1), uri, Some(params)).await.unwrap());
    let params = WriteParams {
        mode: WriteMode::Append,
        ..Default::default()
    };
    let mut tx = InsertBuilder::new(ds.clone())
        .with_params(&params)
        .execute_uncommitted(reader(2).collect::<Result<Vec<_>, _>>().unwrap())
        .await
        .unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    tx.transaction_properties = Some(Arc::new(
        [
            ("erica.mutation_id".into(), id.clone()),
            ("erica.rows".into(), "1".into()),
        ]
        .into(),
    ));
    let intent = WriteIntent {
        kind: crate::WriteKind::Dml,
        uri: ds.uri().to_owned(),
        read_version: 1,
        mutation_id: id,
        creation_transaction: ds
            .read_transaction_by_version(1)
            .await
            .unwrap()
            .unwrap()
            .uuid,
    };
    (ds, tx, intent)
}
pub(super) async fn worker(
    ds: Arc<Dataset>,
    tx: Transaction,
    inner: Arc<dyn CommitHandler>,
) -> lance_sdk::Result<Dataset> {
    CommitBuilder::new(ds)
        .with_commit_handler(Arc::new(FixedVersionCommit { expected: 2, inner }))
        .with_max_retries(0)
        .execute(tx)
        .await
}

#[tokio::test]
async fn fence_wins_even_when_worker_already_passed_the_guard() {
    let (_dir, ds, tx, intent) = fixture().await;
    let boundary = Boundary::new(false);
    let task = tokio::spawn(worker(ds, tx, boundary.clone()));
    boundary.arrived.acquire().await.unwrap().forget();
    assert_eq!(
        crate::fence_write(&intent).await.unwrap(),
        WriteResolution::Fenced
    );
    boundary.release.add_permits(1);
    assert!(
        task.await.unwrap().is_err(),
        "worker cannot publish after fence wins"
    );
    let latest = Dataset::open(&intent.uri).await.unwrap();
    assert_eq!(latest.version_id(), 2);
    assert_eq!(latest.count_rows(None).await.unwrap(), 1);
    assert_eq!(
        crate::fence_write(&intent).await.unwrap(),
        WriteResolution::Fenced
    );
    assert_eq!(
        Dataset::open(&intent.uri).await.unwrap().version_id(),
        2,
        "repeated fence does not advance version"
    );
}

#[tokio::test]
async fn worker_wins_while_fence_is_at_publication_boundary() {
    let (_dir, ds, tx, intent) = fixture().await;
    let boundary = Boundary::new(false);
    let task = {
        let intent = intent.clone();
        let boundary = boundary.clone();
        tokio::spawn(async move { fence_with_handler(&intent, Some(boundary)).await })
    };
    boundary.arrived.acquire().await.unwrap().forget();
    worker(ds, tx, Arc::new(RenameCommitHandler)).await.unwrap();
    boundary.release.add_permits(1);
    assert_eq!(task.await.unwrap().unwrap(), WriteResolution::Committed(1));
    let latest = Dataset::open(&intent.uri).await.unwrap();
    assert_eq!(latest.version_id(), 2);
    assert_eq!(latest.count_rows(None).await.unwrap(), 2);
}

#[tokio::test]
async fn lost_fence_response_is_reconciled_from_manifest_not_rpc_result() {
    let (_dir, _ds, _tx, intent) = fixture().await;
    let boundary = Boundary::new(true);
    boundary.release.add_permits(1);
    assert_eq!(
        fence_with_handler(&intent, Some(boundary)).await.unwrap(),
        WriteResolution::Fenced
    );
    assert_eq!(
        Dataset::open(&intent.uri)
            .await
            .unwrap()
            .count_rows(None)
            .await
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn failed_fence_does_not_claim_revocation_or_stop_a_later_worker() {
    let (_dir, ds, tx, intent) = fixture().await;
    let boundary = Arc::new(Boundary {
        arrived: Semaphore::new(0),
        release: Semaphore::new(1),
        lost_reply: false,
        never_publish: true,
        inner: Arc::new(RenameCommitHandler),
    });
    assert!(fence_with_handler(&intent, Some(boundary)).await.is_err());
    assert_eq!(
        crate::resolve_write(&intent).await.unwrap(),
        WriteResolution::Unresolved
    );
    assert_eq!(Dataset::open(&intent.uri).await.unwrap().version_id(), 1);
    worker(ds, tx, Arc::new(RenameCommitHandler)).await.unwrap();
    assert_eq!(
        crate::resolve_write(&intent).await.unwrap(),
        WriteResolution::Committed(1)
    );
}

#[tokio::test]
async fn unknown_identity_foreign_slot_and_index_intents_stay_unresolved() {
    let (_dir, ds, tx, intent) = fixture().await;
    let mut wrong = intent.clone();
    wrong.creation_transaction = "different-table".into();
    assert!(crate::fence_write(&wrong).await.is_err());
    let mut index = intent.clone();
    index.mutation_id.clear();
    assert!(crate::fence_write(&index).await.is_err());
    let mut foreign = intent.clone();
    foreign.mutation_id = uuid::Uuid::new_v4().to_string();
    worker(ds, tx, Arc::new(RenameCommitHandler)).await.unwrap();
    assert_eq!(
        crate::fence_write(&foreign).await.unwrap(),
        WriteResolution::Unresolved
    );
    assert_eq!(Dataset::open(&intent.uri).await.unwrap().version_id(), 2);
}
