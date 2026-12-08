//! Local destructive cleanup tests: no cloud or shared catalog.
use super::maintenance::*;
use crate::LanceTable;
use async_trait::async_trait;
use datafusion::arrow::{
    array::Int64Array,
    datatypes::{DataType, Field, Schema},
    record_batch::{RecordBatch, RecordBatchIterator},
};
use lance_sdk::{dataset::builder::DatasetBuilder, Dataset};
use lance_sdk::{
    dataset::{WriteMode, WriteParams},
    io::ObjectStore,
};
use lance_table::{
    format::{IndexMetadata, Manifest},
    io::commit::{
        CommitError, CommitHandler, ManifestLocation, ManifestNamingScheme, ManifestWriter,
        RenameCommitHandler,
    },
};
use std::sync::Arc;

#[derive(Debug)]
struct OldCommit;
#[async_trait]
impl CommitHandler for OldCommit {
    async fn commit(
        &self,
        manifest: &mut Manifest,
        indices: Option<Vec<IndexMetadata>>,
        base: &object_store::path::Path,
        store: &ObjectStore,
        writer: ManifestWriter,
        naming: ManifestNamingScheme,
        transaction: Option<lance_table::format::Transaction>,
    ) -> std::result::Result<ManifestLocation, CommitError> {
        manifest.set_timestamp(1);
        RenameCommitHandler
            .commit(manifest, indices, base, store, writer, naming, transaction)
            .await
    }
}
fn reader(
    n: i64,
) -> RecordBatchIterator<
    std::vec::IntoIter<std::result::Result<RecordBatch, datafusion::arrow::error::ArrowError>>,
> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    RecordBatchIterator::new(
        vec![Ok(RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![n]))],
        )
        .unwrap())]
        .into_iter(),
        schema,
    )
}
#[tokio::test]
async fn scoped_table_cannot_use_environment_cleanup_entrypoint() {
    let temp = tempfile::tempdir().unwrap();
    let uri = temp.path().join("data");
    Dataset::write(reader(1), uri.to_str().unwrap(), None)
        .await
        .unwrap();
    let table = LanceTable::open(uri.to_str().unwrap(), None)
        .await
        .unwrap()
        .with_scan_storage_scope("scope-a")
        .unwrap();
    assert!(prepare_cleanup(&table).await.is_err());
}

#[tokio::test]
async fn stock_write_preparation_only_accepts_unscoped_append_targets() {
    use datafusion::prelude::SessionContext;
    let temp = tempfile::tempdir().unwrap();
    let uri = temp.path().join("items");
    let dataset = Dataset::write(reader(1), uri.to_str().unwrap(), None)
        .await
        .unwrap();
    let table = LanceTable::from_open_dataset(&dataset).unwrap();
    for scoped in [false, true] {
        let target = if scoped {
            table
                .clone()
                .with_scan_storage_scope("warehouse-a")
                .unwrap()
        } else {
            table.clone()
        };
        let ctx = SessionContext::new();
        ctx.register_table("items", Arc::new(target)).unwrap();
        let plan = ctx
            .sql("INSERT INTO items VALUES (2)")
            .await
            .unwrap()
            .into_unoptimized_plan();
        let result = crate::prepare_write(plan).await;
        if scoped {
            assert!(result.unwrap_err().to_string().contains("ambient storage"));
        } else {
            assert!(result.unwrap().1.is_some());
        }
    }
    assert_eq!(dataset.count_rows(None).await.unwrap(), 1);
}

#[tokio::test]
async fn cleanup_preserves_generation_and_operation_proofs_but_expires_unprotected_version() {
    use lance_sdk::dataset::write::{CommitBuilder, InsertBuilder};
    let temp = tempfile::tempdir().unwrap();
    let uri = temp.path().join("data");
    let uri = uri.to_str().unwrap();
    let mut ds = Dataset::write(
        reader(1),
        uri,
        Some(WriteParams {
            commit_handler: Some(Arc::new(OldCommit)),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    ds.append(reader(2), None).await.unwrap();
    // Version 3 replaces rows, leaving version 2/data as an eligible old snapshot.
    let tx = InsertBuilder::new(Arc::new(ds.clone()))
        .with_params(&WriteParams {
            mode: WriteMode::Overwrite,
            ..Default::default()
        })
        .execute_uncommitted(reader(3).map(|b| b.unwrap()).collect())
        .await
        .unwrap();
    ds = CommitBuilder::new(Arc::new(ds)).execute(tx).await.unwrap();
    let mut tx = lance_table::transaction::Transaction::new(
        ds.version_id(),
        lance_table::transaction::Operation::Append { fragments: vec![] },
        None,
    );
    tx.transaction_properties = Some(Arc::new(std::collections::HashMap::from([(
        "erica.test_operation_id".into(),
        "proof".into(),
    )])));
    ds = CommitBuilder::new(Arc::new(ds)).execute(tx).await.unwrap();
    assert_eq!(ds.version_id(), 4);
    let table = LanceTable::open(uri, None).await.unwrap();
    let target = super::maintenance::prepare_cleanup(&table).await.unwrap();
    assert!(cleanup_table(&target, 0, false, false).await.is_err());
    let preview = cleanup_table(&target, 7, false, false).await.unwrap();
    assert_eq!(preview.eligible_versions, vec![2]);
    assert_eq!(preview.protected_versions, vec![1, 3, 4]);
    assert_eq!(ds.versions().await.unwrap().len(), 4); // preview is read-only
    assert_eq!(preview.estimated_versions, 1);
    let cleaned = cleanup_table(&target, 7, false, true).await.unwrap();
    assert_eq!(cleaned.failed_deletes, Some(0));
    let fresh = DatasetBuilder::from_uri(uri).load().await.unwrap();
    assert_eq!(
        fresh
            .versions()
            .await
            .unwrap()
            .iter()
            .map(|v| v.version)
            .collect::<Vec<_>>(),
        vec![1, 3, 4]
    );
    assert!(fresh
        .read_transaction_by_version(1)
        .await
        .unwrap()
        .is_some());
    assert!(fresh
        .read_transaction_by_version(4)
        .await
        .unwrap()
        .is_some());
    assert_eq!(fresh.count_rows(None).await.unwrap(), 1);
    let again = cleanup_table(&target, 7, false, true).await.unwrap();
    assert!(again.eligible_versions.is_empty());
    assert_eq!(again.estimated_versions, 0);
}
#[tokio::test]
async fn orphan_only_keeps_every_version_and_recent_unverified_files() {
    let temp = tempfile::tempdir().unwrap();
    let uri = temp.path().join("data");
    let uri = uri.to_str().unwrap();
    let mut ds = Dataset::write(reader(1), uri, None).await.unwrap();
    ds.append(reader(2), None).await.unwrap();
    let orphan = std::path::Path::new(uri).join("data/abandoned.lance");
    std::fs::write(&orphan, b"unpublished").unwrap();
    let table = LanceTable::open(uri, None).await.unwrap();
    let target = super::maintenance::prepare_cleanup(&table).await.unwrap();
    let report = cleanup_table(&target, 7, true, true).await.unwrap();
    assert!(report.eligible_versions.is_empty());
    assert_eq!(report.estimated_versions, 0);
    assert!(orphan.exists());
    assert_eq!(ds.versions().await.unwrap().len(), 2);
}

#[tokio::test]
async fn native_tags_survive_and_replaced_dataset_is_rejected() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("data");
    let uri = path.to_str().unwrap();
    let mut ds = Dataset::write(
        reader(1),
        uri,
        Some(WriteParams {
            commit_handler: Some(Arc::new(OldCommit)),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    ds.append(reader(2), None).await.unwrap();
    ds.tags().create("keep", 2).await.unwrap();
    ds.append(reader(3), None).await.unwrap();
    let table = LanceTable::open(uri, None).await.unwrap();
    let target = super::maintenance::prepare_cleanup(&table).await.unwrap();
    let report = cleanup_table(&target, 7, false, true).await.unwrap();
    assert!(report.protected_versions.contains(&2));
    assert!(!report.eligible_versions.contains(&2));
    assert!(ds.checkout_version(2).await.is_ok());
    // Same URI/version is NOT the same dataset identity.
    std::fs::rename(&path, temp.path().join("original")).unwrap();
    let mut replacement = Dataset::write(reader(9), uri, None).await.unwrap();
    replacement.append(reader(10), None).await.unwrap();
    replacement.append(reader(11), None).await.unwrap();
    assert_eq!(replacement.version_id(), table.version());
    assert!(cleanup_table(&target, 7, false, true)
        .await
        .unwrap_err()
        .to_string()
        .contains("changed"));
    assert_eq!(replacement.versions().await.unwrap().len(), 3);
}
#[tokio::test]
async fn orphan_cleanup_removes_only_aged_unreferenced_data() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("data");
    let uri = path.to_str().unwrap();
    Dataset::write(
        reader(1),
        uri,
        Some(WriteParams {
            commit_handler: Some(Arc::new(OldCommit)),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    let orphan = path.join("data/aged-orphan.lance");
    std::fs::write(&orphan, b"old orphan").unwrap();
    std::fs::File::open(&orphan)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(946684800))
        .unwrap();
    let table = LanceTable::open(uri, None).await.unwrap();
    let target = super::maintenance::prepare_cleanup(&table).await.unwrap();
    let preview = cleanup_table(&target, 7, true, false).await.unwrap();
    assert!(orphan.exists());
    assert!(preview
        .candidate_files
        .iter()
        .any(|p| p.ends_with("aged-orphan.lance")));
    let report = cleanup_table(&target, 7, true, true).await.unwrap();
    assert_eq!(report.failed_deletes, Some(0));
    assert!(!orphan.exists());
    assert_eq!(
        DatasetBuilder::from_uri(uri)
            .load()
            .await
            .unwrap()
            .count_rows(None)
            .await
            .unwrap(),
        1
    );
}
