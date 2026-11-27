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
            identity: None,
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
async fn namespace_owner_is_atomic_with_creation_and_transfer_recovery() {
    use crate::{namespace_ownership, NamespaceIdentity, NamespaceOwner};

    let (_dir, root, _) = fixture().await;
    let path = vec![String::from("owned")];
    let user = NamespaceIdentity::new(NamespaceOwner::User(uuid::Uuid::new_v4()));
    let create = CatalogChange::CreateOwnedNamespace {
        path: path.clone(),
        if_not_exists: false,
        identity: user,
    };
    let intent = prepare_catalog_write(&root).await.unwrap();
    let boundary = Boundary::with_inner(false, Arc::new(RenameCommitHandler));
    let (i, c, b) = (intent.clone(), create.clone(), boundary.clone());
    let late_publisher = tokio::spawn(async move {
        publish_with_handler(&i, &c, None, WriteOptions::default(), Some(b)).await
    });
    boundary.arrived.acquire().await.unwrap().forget();
    assert_eq!(fence_write(&intent).await.unwrap(), WriteResolution::Fenced);
    boundary.release.add_permits(1);
    assert!(late_publisher.await.unwrap().is_err());
    let intent = prepare_catalog_write(&root).await.unwrap();
    assert!(!namespace_ownership(&intent)
        .await
        .unwrap()
        .contains_key(&path));
    publish_catalog_change(&intent, &create, None, WriteOptions::default())
        .await
        .unwrap();
    let before = prepare_catalog_write(&root).await.unwrap();
    assert_eq!(
        namespace_ownership(&before).await.unwrap()[&path],
        Some(user)
    );

    let role = NamespaceIdentity {
        owner: NamespaceOwner::Role(uuid::Uuid::new_v4()),
        ..user
    };
    let transfer = CatalogChange::SetNamespaceOwner {
        path: path.clone(),
        expected: Some(user),
        identity: role,
    };
    let boundary = Boundary::with_inner(true, Arc::new(RenameCommitHandler));
    boundary.release.add_permits(1);
    publish_with_handler(
        &before,
        &transfer,
        None,
        WriteOptions::default(),
        Some(boundary),
    )
    .await
    .unwrap();
    assert_eq!(
        resolve_write(&before).await.unwrap(),
        WriteResolution::Committed(0)
    );
    let after = prepare_catalog_write(&root).await.unwrap();
    assert_eq!(after.read_version, before.read_version + 1);
    assert_eq!(
        namespace_ownership(&before).await.unwrap()[&path],
        Some(user)
    );
    assert_eq!(
        namespace_ownership(&after).await.unwrap()[&path],
        Some(role)
    );
    publish_catalog_change(&before, &transfer, None, WriteOptions::default())
        .await
        .unwrap();
    assert_eq!(
        prepare_catalog_write(&root).await.unwrap().read_version,
        after.read_version
    );
}

#[tokio::test]
async fn relation_owner_publication_is_atomic_and_preserves_identity_on_transfer() {
    use crate::{catalog_ownership, NamespaceIdentity, NamespaceOwner, RelationKind};
    use datafusion::arrow::{
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatchIterator,
    };

    let (_dir, root, _) = fixture().await;
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let reader = || Box::new(RecordBatchIterator::new(std::iter::empty(), schema.clone())) as _;
    let path = vec![String::from("owned_table")];
    let identity = NamespaceIdentity::new(NamespaceOwner::User(uuid::Uuid::new_v4()));
    let create = CatalogChange::CreateOwnedTable {
        path: path.clone(),
        if_not_exists: false,
        identity,
    };
    let intent = prepare_catalog_write(&root).await.unwrap();
    let boundary = Boundary::with_inner(false, Arc::new(RenameCommitHandler));
    let (i, c, b, r) = (intent.clone(), create.clone(), boundary.clone(), reader());
    let publisher = tokio::spawn(async move {
        publish_with_handler(&i, &c, Some(r), WriteOptions::default(), Some(b)).await
    });
    boundary.arrived.acquire().await.unwrap().forget();
    assert_eq!(fence_write(&intent).await.unwrap(), WriteResolution::Fenced);
    boundary.release.add_permits(1);
    assert!(publisher.await.unwrap().is_err());
    let intent = prepare_catalog_write(&root).await.unwrap();
    assert!(!catalog_ownership(&intent)
        .await
        .unwrap()
        .relations
        .contains_key(&path));
    publish_catalog_change(&intent, &create, Some(reader()), WriteOptions::default())
        .await
        .unwrap();
    let table = prepare_catalog_write(&root).await.unwrap();
    assert_eq!(
        catalog_ownership(&table).await.unwrap().relations[&path],
        (RelationKind::Table, Some(identity))
    );

    let view = vec![String::from("owned_view")];
    let original = NamespaceIdentity::new(identity.owner);
    publish_catalog_change(
        &table,
        &CatalogChange::CreateView {
            path: view.clone(),
            definition: crate::ViewDefinition {
                query: "SELECT id FROM owned_table".into(),
                root_resolution: true,
                dependencies: [path].into(),
                identity: Some(original),
            },
        },
        None,
        WriteOptions::default(),
    )
    .await
    .unwrap();
    let intent = prepare_catalog_write(&root).await.unwrap();
    let transferred = NamespaceIdentity {
        owner: NamespaceOwner::Role(uuid::Uuid::new_v4()),
        ..original
    };
    let transfer = CatalogChange::SetRelationOwner {
        path: view.clone(),
        kind: RelationKind::View,
        expected: Some(original),
        identity: transferred,
    };
    let boundary = Boundary::with_inner(true, Arc::new(RenameCommitHandler));
    boundary.release.add_permits(1);
    publish_with_handler(
        &intent,
        &transfer,
        None,
        WriteOptions::default(),
        Some(boundary),
    )
    .await
    .unwrap();
    assert_eq!(
        resolve_write(&intent).await.unwrap(),
        WriteResolution::Committed(0)
    );
    publish_catalog_change(&intent, &transfer, None, WriteOptions::default())
        .await
        .unwrap();
    let after = prepare_catalog_write(&root).await.unwrap();
    assert_eq!(after.read_version, intent.read_version + 1);
    assert_eq!(
        catalog_ownership(&after).await.unwrap().relations[&view],
        (RelationKind::View, Some(transferred))
    );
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
