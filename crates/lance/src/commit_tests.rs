//! Fault injection at the real Lance commit/readback boundary, through our guard.
use crate::mutation::FixedVersionCommit;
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
};
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
};

#[derive(Debug, Clone, Copy)]
enum Fault {
    LostError,
    LostConflict,
    Unreadable,
    NeverPublished,
}

#[derive(Debug)]
struct FaultHandler {
    fault: Fault,
    attempted: AtomicBool,
    publishes: AtomicUsize,
    preserve_error: bool,
}
#[async_trait]
impl CommitHandler for FaultHandler {
    fn is_version_not_found_definitive(&self) -> bool {
        true
    }
    fn propagate_commit_error_after_success(&self) -> bool {
        self.preserve_error
    }

    async fn resolve_version_location(
        &self,
        base: &object_store::path::Path,
        version: u64,
        store: &dyn object_store::ObjectStore,
    ) -> lance_sdk::Result<ManifestLocation> {
        if matches!(self.fault, Fault::Unreadable) && self.attempted.load(Ordering::SeqCst) {
            return Err(lance_sdk::Error::io("injected readback unavailable"));
        }
        RenameCommitHandler
            .resolve_version_location(base, version, store)
            .await
    }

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
        self.attempted.store(true, Ordering::SeqCst);
        if !matches!(self.fault, Fault::NeverPublished) {
            RenameCommitHandler
                .commit(manifest, indices, base, store, writer, naming, transaction)
                .await?;
            self.publishes.fetch_add(1, Ordering::SeqCst);
        }
        match self.fault {
            Fault::LostConflict => Err(CommitError::CommitConflict),
            _ => Err(CommitError::OtherError(lance_sdk::Error::io(
                "injected response lost",
            ))),
        }
    }
}

fn reader() -> RecordBatchIterator<std::vec::IntoIter<Result<RecordBatch, arrow_schema::ArrowError>>>
{
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch =
        RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![42]))]).unwrap();
    RecordBatchIterator::new(vec![Ok(batch)].into_iter(), schema)
}

async fn run_fault(fault: Fault, preserve_error: bool) {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("table.lance");
    let uri = uri.to_str().unwrap();
    let ds = Dataset::write(reader(), uri, None).await.unwrap();
    let params = WriteParams {
        mode: WriteMode::Append,
        ..Default::default()
    };
    let mut tx = InsertBuilder::new(Arc::new(ds.clone()))
        .with_params(&params)
        .execute_uncommitted(reader().collect::<Result<Vec<_>, _>>().unwrap())
        .await
        .unwrap();
    tx.transaction_properties = Some(Arc::new(
        [
            ("erica.mutation_id".to_owned(), "fault-operation".to_owned()),
            ("erica.rows".to_owned(), "1".to_owned()),
        ]
        .into(),
    ));
    let inner = Arc::new(FaultHandler {
        fault,
        attempted: AtomicBool::new(false),
        publishes: AtomicUsize::new(0),
        preserve_error,
    });
    let handler = Arc::new(FixedVersionCommit {
        expected: 2,
        inner: inner.clone(),
    });
    assert!(
        handler.is_version_not_found_definitive(),
        "delegate absence semantics"
    );
    assert_eq!(
        handler.propagate_commit_error_after_success(),
        preserve_error
    );
    let result = CommitBuilder::new(Arc::new(ds))
        .with_commit_handler(handler)
        .with_max_retries(0)
        .execute(tx)
        .await;
    let latest = Dataset::open(uri).await.unwrap();
    match fault {
        Fault::LostError | Fault::LostConflict if !preserve_error => {
            result.expect("readback-confirmed commit must be success");
        }
        Fault::Unreadable => {
            let err = result.unwrap_err();
            assert!(err.is_commit_status_unknown(), "{err}");
            let err = crate::outcome::write_error(err);
            assert_eq!(
                crate::WriteFailure::from_remote_error(&err.to_string()),
                crate::WriteFailure::OutcomeUnknown
            );
        }
        _ => {
            assert!(result.is_err());
        }
    }
    if matches!(fault, Fault::NeverPublished) {
        assert_eq!(latest.version_id(), 1);
        assert_eq!(latest.count_rows(None).await.unwrap(), 1);
        assert_eq!(inner.publishes.load(Ordering::SeqCst), 0);
    } else {
        assert_eq!(latest.version_id(), 2);
        assert_eq!(
            latest.count_rows(None).await.unwrap(),
            2,
            "exactly one append, no duplicate re-commit"
        );
        assert_eq!(inner.publishes.load(Ordering::SeqCst), 1);
        let tx = latest
            .read_transaction_by_version(2)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            tx.transaction_properties.unwrap()["erica.mutation_id"],
            "fault-operation",
            "replay evidence must survive uncertainty"
        );
    }
}

#[tokio::test]
async fn lost_commit_responses_are_verified_through_fixed_version_guard() {
    run_fault(Fault::LostError, false).await;
    run_fault(Fault::LostConflict, false).await;
}

#[tokio::test]
async fn unknown_and_unpublished_outcomes_do_not_fabricate_success() {
    run_fault(Fault::Unreadable, false).await;
    run_fault(Fault::NeverPublished, false).await;
    // A custom handler may deliberately require its error to survive readback.
    run_fault(Fault::LostError, true).await;
}

#[tokio::test]
async fn fixed_version_guard_still_rejects_rebase_before_publication() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("table.lance");
    let uri = uri.to_str().unwrap();
    let stale = Dataset::write(reader(), uri, None).await.unwrap();
    let params = WriteParams {
        mode: WriteMode::Append,
        ..Default::default()
    };
    let tx = InsertBuilder::new(Arc::new(stale.clone()))
        .with_params(&params)
        .execute_uncommitted(reader().collect::<Result<Vec<_>, _>>().unwrap())
        .await
        .unwrap();
    Dataset::write(reader(), uri, Some(params)).await.unwrap();
    let inner = Arc::new(FaultHandler {
        fault: Fault::LostError,
        attempted: AtomicBool::new(false),
        publishes: AtomicUsize::new(0),
        preserve_error: false,
    });
    let handler = Arc::new(FixedVersionCommit {
        expected: 2,
        inner: inner.clone(),
    });
    let err = CommitBuilder::new(Arc::new(stale))
        .with_commit_handler(handler)
        .with_max_retries(0)
        .execute(tx)
        .await
        .unwrap_err();
    assert_eq!(
        crate::WriteFailure::from_remote_error(&crate::outcome::write_error(err).to_string()),
        crate::WriteFailure::Conflict
    );
    assert!(!inner.attempted.load(Ordering::SeqCst));
    let latest = Dataset::open(uri).await.unwrap();
    assert_eq!(latest.version_id(), 2);
    assert_eq!(latest.count_rows(None).await.unwrap(), 2);
}
