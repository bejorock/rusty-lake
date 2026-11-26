use super::*;
use crate::{fence_write, fencing_tests::Boundary, resolve_write, LanceCatalog};
use lance_table::io::commit::RenameCommitHandler;
async fn fixture() -> (tempfile::TempDir, String, CatalogChange) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("catalog").to_str().unwrap().to_owned();
    LanceCatalog::open(&root).await.unwrap();
    (
        dir,
        root,
        CatalogChange::CreateNamespace {
            path: vec!["analytics".into()],
            if_not_exists: false,
            database: true,
        },
    )
}
#[tokio::test]
async fn catalog_refuses_unknown_feature_flags_without_publication() {
    let (_dir, root, change) = fixture().await;
    let mut ds = DatasetBuilder::from_uri(format!("{root}/__manifest"))
        .load()
        .await
        .unwrap();
    ds.update_metadata([("lance.namespace.manifest.writer_feature_flags", "1")])
        .await
        .unwrap();
    let intent = prepare_catalog_write(&root).await.unwrap();
    assert!(validate_catalog_change(&intent, &change).await.is_err());
    assert!(
        publish_catalog_change(&intent, &change, None, WriteOptions::default())
            .await
            .is_err()
    );
    assert_eq!(
        prepare_catalog_write(&root).await.unwrap().read_version,
        intent.read_version
    );
}
#[tokio::test]
async fn catalog_fence_beats_old_publisher_and_database_public_is_atomic() {
    let (_dir, root, change) = fixture().await;
    let intent = prepare_catalog_write(&root).await.unwrap();
    let boundary = Boundary::with_inner(false, Arc::new(RenameCommitHandler));
    let (i, c, b) = (intent.clone(), change.clone(), boundary.clone());
    let task = tokio::spawn(async move {
        publish_with_handler(&i, &c, None, WriteOptions::default(), Some(b)).await
    });
    boundary.arrived.acquire().await.unwrap().forget();
    assert_eq!(fence_write(&intent).await.unwrap(), WriteResolution::Fenced);
    boundary.release.add_permits(1);
    assert!(task.await.unwrap().is_err());
    let catalog = LanceCatalog::open(&root).await.unwrap();
    assert!(!catalog
        .database_names()
        .await
        .unwrap()
        .contains(&"analytics".into()));
    let next = prepare_catalog_write(&root).await.unwrap();
    assert_eq!(
        publish_catalog_change(&next, &change, None, WriteOptions::default())
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        catalog
            .for_database("analytics")
            .await
            .unwrap()
            .schema_names()
            .await
            .unwrap(),
        vec!["public"]
    );
    assert_eq!(
        publish_catalog_change(&next, &change, None, WriteOptions::default())
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        prepare_catalog_write(&root).await.unwrap().read_version,
        next.read_version + 1
    );
}
#[tokio::test]
async fn view_publication_is_fenced_or_reconciled_in_the_same_catalog_slot() {
    let (_dir, root, _) = fixture().await;
    let path = [String::from("answer")];
    let create = CatalogChange::CreateView {
        path: path.to_vec(),
        definition: crate::ViewDefinition {
            root_resolution: true,
            query: "SELECT 42 AS answer".into(),
            dependencies: Default::default(),
        },
    };
    let intent = prepare_catalog_write(&root).await.unwrap();
    let boundary = Boundary::with_inner(false, Arc::new(RenameCommitHandler));
    let (i, c, b) = (intent.clone(), create.clone(), boundary.clone());
    let task = tokio::spawn(async move {
        publish_with_handler(&i, &c, None, WriteOptions::default(), Some(b)).await
    });
    boundary.arrived.acquire().await.unwrap().forget();
    assert_eq!(fence_write(&intent).await.unwrap(), WriteResolution::Fenced);
    boundary.release.add_permits(1);
    assert!(task.await.unwrap().is_err());
    assert!(crate::view_definitions(&root).await.unwrap().is_empty());

    let intent = prepare_catalog_write(&root).await.unwrap();
    let boundary = Boundary::with_inner(true, Arc::new(RenameCommitHandler));
    boundary.release.add_permits(1);
    assert_eq!(
        publish_with_handler(
            &intent,
            &create,
            None,
            WriteOptions::default(),
            Some(boundary)
        )
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        resolve_write(&intent).await.unwrap(),
        WriteResolution::Committed(0)
    );
    assert!(crate::view_definitions(&root)
        .await
        .unwrap()
        .contains_key(path.as_slice()));
    assert_eq!(
        publish_catalog_change(&intent, &create, None, WriteOptions::default())
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        prepare_catalog_write(&root).await.unwrap().read_version,
        intent.read_version + 1
    );

    let drop = CatalogChange::DropView {
        path: path.to_vec(),
        if_exists: false,
    };
    let intent = prepare_catalog_write(&root).await.unwrap();
    let boundary = Boundary::with_inner(true, Arc::new(RenameCommitHandler));
    boundary.release.add_permits(1);
    assert_eq!(
        publish_with_handler(
            &intent,
            &drop,
            None,
            WriteOptions::default(),
            Some(boundary)
        )
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        resolve_write(&intent).await.unwrap(),
        WriteResolution::Committed(0)
    );
    assert!(crate::view_definitions(&root).await.unwrap().is_empty());
}

#[tokio::test]
async fn lost_catalog_reply_has_positive_evidence_and_drop_does_not_delete_data() {
    let (_dir, root, change) = fixture().await;
    let intent = prepare_catalog_write(&root).await.unwrap();
    let boundary = Boundary::with_inner(true, Arc::new(RenameCommitHandler));
    boundary.release.add_permits(1);
    assert_eq!(
        publish_with_handler(
            &intent,
            &change,
            None,
            WriteOptions::default(),
            Some(boundary)
        )
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        resolve_write(&intent).await.unwrap(),
        WriteResolution::Committed(0)
    );
    let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
        datafusion::arrow::datatypes::Field::new(
            "id",
            datafusion::arrow::datatypes::DataType::Int64,
            true,
        ),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(datafusion::arrow::array::Int64Array::from(vec![
            42,
        ]))],
    )
    .unwrap();
    let reader = Box::new(datafusion::arrow::record_batch::RecordBatchIterator::new(
        vec![Ok(batch)],
        schema,
    ));
    let create = CatalogChange::CreateTable {
        path: vec!["analytics".into(), "public".into(), "events".into()],
        if_not_exists: false,
    };
    let i = prepare_catalog_write(&root).await.unwrap();
    assert_eq!(
        publish_catalog_change(&i, &create, Some(reader), WriteOptions::default())
            .await
            .unwrap(),
        1
    );
    let catalog = LanceCatalog::open(&root)
        .await
        .unwrap()
        .for_database("analytics")
        .await
        .unwrap();
    let old = catalog.table("events").await.unwrap();
    let drop = CatalogChange::DropTable {
        path: vec!["analytics".into(), "public".into(), "events".into()],
        if_exists: false,
    };
    let i = prepare_catalog_write(&root).await.unwrap();
    publish_catalog_change(&i, &drop, None, WriteOptions::default())
        .await
        .unwrap();
    assert!(catalog.table_names().await.unwrap().is_empty());
    assert_eq!(old.version(), 1);
    // A reader holding the old immutable dataset can still read it.
    let ctx = datafusion::prelude::SessionContext::new();
    assert_eq!(
        ctx.read_table(Arc::new(old))
            .unwrap()
            .collect()
            .await
            .unwrap()[0]
            .num_rows(),
        1
    );
}
