//! Opt-in destructive test, limited to a caller-supplied disposable dataset URI.
//! Backdate v1/v2 manifest timestamps (fixture), never object LastModified or cleanup policy.
use crate::{cleanup_table, prepare_cleanup, storage_options, LanceTable};
use async_trait::async_trait;
use datafusion::arrow::{
    array::Int64Array,
    datatypes::{DataType, Field, Schema},
    record_batch::{RecordBatch, RecordBatchIterator},
};
use lance_sdk::{
    dataset::{
        builder::DatasetBuilder,
        write::{CommitBuilder, InsertBuilder},
        WriteMode, WriteParams,
    },
    io::ObjectStore,
};
use lance_table::{
    format::{IndexMetadata, Manifest},
    io::commit::{
        CommitError, CommitHandler, ConditionalPutCommitHandler, ManifestLocation,
        ManifestNamingScheme, ManifestWriter,
    },
    transaction::{Operation, Transaction},
};
use std::sync::Arc;

#[derive(Debug)]
struct AgedSecondVersion {
    through: u64,
}
#[async_trait]
impl CommitHandler for AgedSecondVersion {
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
        if manifest.version <= self.through {
            manifest.set_timestamp(946684800000000000 + manifest.version as u128 * 86400000000000);
        }
        ConditionalPutCommitHandler
            .commit(manifest, indices, base, store, writer, naming, transaction)
            .await
    }
}
fn batches(id: i64) -> Vec<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    vec![RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![id]))]).unwrap()]
}
async fn load(uri: &str) -> lance_sdk::Dataset {
    DatasetBuilder::from_uri(uri)
        .with_storage_options(storage_options())
        .load()
        .await
        .unwrap()
}
#[tokio::test]
#[ignore = "Destructive opt-in: disposable MinIO URI and phase required"]
async fn minio_retention_deletes_only_unprotected_history() {
    let phase = std::env::var("ERICA_MINIO_CLEANUP_PHASE").unwrap();
    let catalog_root = std::env::var("ERICA_CLEANUP_FIXTURE_CATALOG").ok();
    let uri = if let Some(root) = &catalog_root {
        assert!(root.starts_with("s3://rusty-lake-test/maintenance-fault-verification/run-"));
        let catalog = crate::LanceCatalog::open(root).await.unwrap();
        if phase == "prepare" {
            let data = batches(1);
            let schema = data[0].schema();
            catalog
                .create_from_reader(
                    "cleanup_fixture",
                    RecordBatchIterator::new(data.into_iter().map(Ok), schema),
                    crate::WriteOptions::default(),
                )
                .await
                .unwrap();
        }
        catalog
            .table("cleanup_fixture")
            .await
            .unwrap()
            .snapshot
            .uri
            .clone()
    } else {
        let uri = std::env::var("ERICA_MINIO_CLEANUP_URI").unwrap();
        assert!(
            uri.starts_with("s3://rusty-lake-test/cleanup-deletion-verification/run-")
                && uri.ends_with("/dataset"),
            "disposable URI required"
        );
        uri
    };
    if phase == "verify-protected" {
        let fresh = load(&uri).await;
        let protected = if catalog_root.is_some() && fresh.version_id() == 5 {
            vec![(1, 1), (4, 3), (5, 3)]
        } else {
            vec![(1, 1), (3, 3), (4, 3)]
        };
        for &(version, expected) in &protected {
            let pinned = fresh.checkout_version(version).await.unwrap();
            let data = pinned.scan().try_into_batch().await.unwrap();
            assert_eq!(data.num_rows(), 1);
            assert_eq!(
                data.column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(0),
                expected
            );
        }
        assert!(fresh
            .read_transaction_by_version(1)
            .await
            .unwrap()
            .is_some());
        assert!(fresh
            .read_transaction_by_version(fresh.version_id())
            .await
            .unwrap()
            .unwrap()
            .transaction_properties
            .unwrap()
            .contains_key("erica.test_operation_id"));
        assert_eq!(
            fresh
                .tags()
                .list()
                .await
                .unwrap()
                .get("protected-latest")
                .unwrap()
                .version,
            fresh.version_id()
        );
        println!(
            "PROTECTED {}",
            serde_json::json!({"uri":uri,"versions":protected.iter().map(|p|p.0).collect::<Vec<_>>(),"current_row":3,"identity_and_operation_evidence":true})
        );
        return;
    }
    if phase == "prepare" {
        let params = WriteParams {
            commit_handler: Some(Arc::new(AgedSecondVersion { through: 2 })),
            store_params: Some(lance_sdk::io::ObjectStoreParams {
                storage_options_accessor: Some(Arc::new(
                    lance_sdk::io::StorageOptionsAccessor::with_static_options(storage_options()),
                )),
                ..Default::default()
            }),
            ..Default::default()
        };
        let data = batches(1);
        let schema = data[0].schema();
        let mut ds = if catalog_root.is_some() {
            DatasetBuilder::from_uri(&uri)
                .with_storage_options(storage_options())
                .with_commit_handler(Arc::new(AgedSecondVersion { through: 3 }))
                .load()
                .await
                .unwrap()
        } else {
            lance_sdk::Dataset::write(
                RecordBatchIterator::new(data.into_iter().map(Ok), schema),
                &uri,
                Some(params),
            )
            .await
            .unwrap()
        };
        let data = batches(2);
        let schema = data[0].schema();
        ds.append(
            RecordBatchIterator::new(data.into_iter().map(Ok), schema),
            None,
        )
        .await
        .unwrap();
        if catalog_root.is_some() {
            let data = batches(22);
            let schema = data[0].schema();
            ds.append(
                RecordBatchIterator::new(data.into_iter().map(Ok), schema),
                None,
            )
            .await
            .unwrap();
        }
        let tx = InsertBuilder::new(Arc::new(ds.clone()))
            .with_params(&WriteParams {
                mode: WriteMode::Overwrite,
                ..Default::default()
            })
            .execute_uncommitted(batches(3))
            .await
            .unwrap();
        ds = CommitBuilder::new(Arc::new(ds)).execute(tx).await.unwrap();
        let mut tx = Transaction::new(
            ds.version_id(),
            Operation::Append { fragments: vec![] },
            None,
        );
        tx.transaction_properties = Some(Arc::new(std::collections::HashMap::from([(
            "erica.test_operation_id".into(),
            "protected-proof".into(),
        )])));
        ds = CommitBuilder::new(Arc::new(ds)).execute(tx).await.unwrap();
        ds.tags()
            .create("protected-latest", ds.version_id())
            .await
            .unwrap();
        assert_eq!(ds.version_id(), if catalog_root.is_some() { 5 } else { 4 });
        println!(
            "PREPARED {}",
            serde_json::json!({"uri":uri,"versions":(1..=ds.version_id()).collect::<Vec<_>>(),"backdated_manifests":if catalog_root.is_some(){vec![2,3]}else{vec![1,2]},"obsolete_file":ds.checkout_version(2).await.unwrap().manifest().fragments[1].files[0].path})
        );
    } else {
        assert_eq!(phase, "execute");
        let table = LanceTable::open(&uri, None).await.unwrap();
        let target = prepare_cleanup(&table).await.unwrap();
        let preview = cleanup_table(&target, 7, false, false).await.unwrap();
        assert_eq!(preview.eligible_versions, vec![2]);
        assert_eq!(preview.protected_versions, vec![1, 3, 4]);
        assert_eq!(preview.estimated_versions, 1);
        assert!(preview.estimated_bytes > 0);
        assert_eq!(
            load(&uri).await.versions().await.unwrap().len(),
            4,
            "preview mutated storage"
        );
        println!("PREVIEW {}", serde_json::to_string(&preview).unwrap());
        let report = cleanup_table(&target, 7, false, true).await.unwrap();
        assert_eq!(report.failed_deletes, Some(0));
        assert!(report.removed_bytes.unwrap() > 0);
        let fresh = load(&uri).await;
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
        assert!(fresh.checkout_version(2).await.is_err());
        for (version, expected) in [(1, 1), (3, 3), (4, 3)] {
            let pinned = fresh.checkout_version(version).await.unwrap();
            let data = pinned.scan().try_into_batch().await.unwrap();
            assert_eq!(data.num_rows(), 1);
            assert_eq!(
                data.column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(0),
                expected
            );
        }
        assert!(fresh
            .read_transaction_by_version(1)
            .await
            .unwrap()
            .is_some());
        assert_eq!(
            fresh
                .read_transaction_by_version(4)
                .await
                .unwrap()
                .unwrap()
                .transaction_properties
                .unwrap()
                .get("erica.test_operation_id")
                .unwrap(),
            "protected-proof"
        );
        assert_eq!(
            fresh
                .tags()
                .list()
                .await
                .unwrap()
                .get("protected-latest")
                .unwrap()
                .version,
            4
        );
        let again = cleanup_table(&target, 7, false, true).await.unwrap();
        assert_eq!(again.removed_bytes, Some(0));
        println!("DELETED {}", serde_json::to_string(&report).unwrap());
    }
}
