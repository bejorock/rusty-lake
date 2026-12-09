use super::{LanceCatalog, NamespaceIdentity, NamespaceOwner};
use crate::{CatalogChange, ScanStorage, ScopedObjectStore, WriteOptions};
use datafusion::arrow::{
    array::Int64Array,
    record_batch::{RecordBatch, RecordBatchIterator},
};
use futures::StreamExt;
use lance_sdk::dataset::builder::DatasetBuilder;
use object_store::{memory::InMemory, ObjectStore};
use std::sync::Arc;

#[tokio::test]
async fn bound_store_bootstraps_publishes_recovers_and_reads_without_ambient_storage() {
    let fake = Arc::new(InMemory::new());
    let store = ScopedObjectStore::new("gs://archive/catalog", fake.clone()).unwrap();
    let root = store.root();
    assert!(
        LanceCatalog::open_existing_scoped_with_store(root, "warehouse", store.clone())
            .await
            .is_err()
    );
    assert!(fake.list(None).next().await.is_none());
    let catalog = Arc::new(
        LanceCatalog::open_scoped_with_store(root, "warehouse", store.clone())
            .await
            .unwrap(),
    );
    catalog.create_database("sample", false).await.unwrap();
    let path = ["sample", "public", "items"].map(str::to_owned);
    let change = CatalogChange::CreateOwnedTable {
        path: path.to_vec(),
        if_not_exists: false,
        identity: NamespaceIdentity::new(NamespaceOwner::User(uuid::Uuid::new_v4())),
    };
    let snapshot = catalog.scoped_snapshot().await.unwrap();
    let generation = snapshot.generation().to_owned();
    let intent = snapshot.prepare_create_table(&change).await.unwrap();
    let batch =
        RecordBatch::try_from_iter([("value", Arc::new(Int64Array::from(vec![11])) as _)]).unwrap();
    let reader = RecordBatchIterator::new([Ok(batch.clone())], batch.schema());
    assert_eq!(
        snapshot
            .publish_create_from_reader(&intent, &change, Box::new(reader), WriteOptions::default())
            .await
            .unwrap(),
        1
    );
    let (_, reopened) =
        LanceCatalog::open_existing_scoped_with_store(root, "warehouse", store.clone())
            .await
            .unwrap();
    assert_eq!(reopened.generation(), generation);
    assert_eq!(
        reopened
            .committed_table_creation(&path, &intent)
            .await
            .unwrap(),
        Some(1)
    );
    let (table, _) = reopened.prepare_append(&path).await.unwrap();
    let uri = table.snapshot.uri.as_str();
    let worker = ScanStorage::Explicit(store.clone());
    let from_worker = worker
        .configure(DatasetBuilder::from_uri(uri), uri)
        .unwrap()
        .load()
        .await
        .unwrap();
    assert_eq!(from_worker.count_rows(None).await.unwrap(), 1);
    assert_eq!(
        crate::cleanup_table(
            &reopened.prepare_cleanup(&path).await.unwrap(),
            7,
            false,
            false
        )
        .await
        .unwrap()
        .read_version,
        1
    );
    assert!(
        fake.list(None)
            .all(|o| async { o.unwrap().location.as_ref().starts_with("catalog/") })
            .await
    );
}

#[tokio::test]
async fn rejects_unbound_locations_and_keeps_authority_local_to_each_store() {
    let fake = Arc::new(InMemory::new());
    let store = ScopedObjectStore::new("gs://archive/catalog", fake).unwrap();
    for uri in [
        "s3://archive/catalog/t",
        "gs://other/catalog/t",
        "gs://archive/catalogue/t",
        "gs://archive/catalog/../private",
        "gs://archive/catalog/%2e%2e/private",
        "gs://archive/catalog/t?secret=x",
        "file:///tmp/t",
    ] {
        assert!(ScanStorage::Explicit(store.clone())
            .configure(DatasetBuilder::from_uri(uri), uri)
            .is_none());
        assert!(
            LanceCatalog::open_scoped_with_store(uri, "warehouse", store.clone())
                .await
                .is_err()
        );
    }
    assert!(LanceCatalog::open("gs://archive/catalog").await.is_err());
    assert!(crate::LanceTable::open("gs://archive/catalog/t", None)
        .await
        .is_err());
    let second = ScopedObjectStore::new("gs://archive/catalog", Arc::new(InMemory::new())).unwrap();
    LanceCatalog::open_scoped_with_store(store.root(), "first", store.clone())
        .await
        .unwrap();
    assert!(
        LanceCatalog::open_existing_scoped_with_store(second.root(), "second", second.clone())
            .await
            .is_err()
    );
}
