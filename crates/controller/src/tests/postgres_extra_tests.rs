//! Additional opt-in PostgreSQL invariants, using only UUID-isolated roots.
use super::postgres_tests::{admin, cleanup, database, intent, key};
use crate::control::{Control, Postgres};
#[tokio::test]
#[ignore = "requires explicitly authorized PostgreSQL development server"]
async fn postgres_import_is_atomic_and_refuses_merge() {
    let root = format!("postgres-verification/{}", uuid::Uuid::new_v4());
    let dir = tempfile::tempdir().unwrap();
    let local = crate::control::Journal::open(dir.path(), &root).unwrap();
    let op = local.begin(key(), "existing intent", intent()).unwrap();
    let p = Postgres::open(&database(), &root).await.unwrap();
    // A duplicate inside an import must roll back the entire transaction.
    assert!(p.import(vec![op.clone(), op.clone()]).await.is_err());
    assert!(p.operations().await.unwrap().is_empty());
    p.import(local.operations().unwrap()).await.unwrap();
    assert_eq!(p.operations().await.unwrap()[0].id, op.id);
    assert!(p.import(vec![]).await.is_err());
    assert_eq!(local.operations().unwrap()[0].state, "pending");
    drop(p);
    cleanup(&root).await;
}
#[tokio::test]
#[ignore = "requires explicitly authorized PostgreSQL development server"]
async fn postgres_concurrent_admission_and_root_isolation() {
    let root = format!("postgres-verification/{}", uuid::Uuid::new_v4());
    let other = format!("postgres-verification/{}", uuid::Uuid::new_v4());
    let p = Postgres::open(&database(), &root).await.unwrap();
    let q = Postgres::open(&database(), &other).await.unwrap();
    let (first, second) = tokio::join!(
        p.begin(key(), "concurrent A", intent()),
        p.begin(key(), "concurrent B", intent())
    );
    assert_ne!(first.is_ok(), second.is_ok());
    assert!(q.operations().await.unwrap().is_empty());
    q.begin(key(), "independent root", intent()).await.unwrap();
    // The database constraint, not only application code, forbids duplicates.
    let admin = admin().await;
    let result=admin.execute("INSERT INTO erica_control.write_operations(root_id,id,payload) SELECT root_id,'duplicate',jsonb_set(payload,'{id}','\"duplicate\"') FROM erica_control.write_operations WHERE root_id=(SELECT id FROM erica_control.catalog_roots WHERE root=$1)",&[&root]).await;
    assert!(result.is_err());
    drop(p);
    drop(q);
    cleanup(&root).await;
    cleanup(&other).await;
}
#[tokio::test]
#[ignore = "requires explicitly authorized PostgreSQL development server"]
async fn postgres_index_commit_and_fence_survive_replacement() {
    use datafusion::{
        arrow::{
            array::{Int64Array, StringArray},
            datatypes::{DataType, Field, Schema},
            record_batch::{RecordBatch, RecordBatchIterator},
        },
        prelude::SessionContext,
    };
    use std::sync::Arc;
    let root = format!("postgres-verification/{}", uuid::Uuid::new_v4());
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(
        lance::LanceCatalog::open(dir.path().to_str().unwrap())
            .await
            .unwrap(),
    );
    catalog.create_database("erica", true).await.unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("body", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(StringArray::from(vec!["rust search"])),
        ],
    )
    .unwrap();
    catalog
        .create_in(
            "public",
            "test",
            RecordBatchIterator::new(vec![Ok(batch)], schema),
            Default::default(),
        )
        .await
        .unwrap();
    let ctx = SessionContext::new();
    catalog.register(&ctx).await.unwrap();
    let plan = crate::catalog::indexes::plan(
        &ctx,
        "CREATE INDEX body_fts ON erica.public.test USING INVERTED (body)",
    )
    .await
    .unwrap();
    let (plan, intent) = lance::prepare_write(plan).await.unwrap();
    let control = Control::Postgres(Postgres::open(&database(), &root).await.unwrap());
    let op = control
        .begin(key(), "CREATE INDEX", intent.unwrap())
        .await
        .unwrap();
    ctx.execute_logical_plan(plan)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    drop(control);
    let control = Control::Postgres(super::postgres_tests::reopen(&root).await);
    control.reconcile(None).await.unwrap();
    assert_eq!(control.operations().await.unwrap()[0].rows, Some(0));
    let ctx = SessionContext::new();
    catalog.register(&ctx).await.unwrap();
    let plan =
        crate::catalog::indexes::plan(&ctx, "CALL drop_fts_index('erica.public.test','body_fts')")
            .await
            .unwrap();
    let (plan, intent) = lance::prepare_write(plan).await.unwrap();
    let fenced = control
        .begin(key(), "DROP INDEX", intent.unwrap())
        .await
        .unwrap();
    drop(control);
    let control = Control::Postgres(super::postgres_tests::reopen(&root).await);
    assert_eq!(control.recover(&fenced.id).await.unwrap().state, "fenced");
    assert!(ctx
        .execute_logical_plan(plan)
        .await
        .unwrap()
        .collect()
        .await
        .is_err());
    assert_eq!(
        control
            .operations()
            .await
            .unwrap()
            .iter()
            .find(|o| o.id == op.id)
            .unwrap()
            .state,
        "committed"
    );
    drop(control);
    cleanup(&root).await;
}

#[tokio::test]
#[ignore = "requires explicitly authorized PostgreSQL development server"]
async fn postgres_request_identity_and_catalog_recovery() {
    let root = format!("postgres-verification/{}", uuid::Uuid::new_v4());
    let dir = tempfile::tempdir().unwrap();
    let catalog = lance::LanceCatalog::open(dir.path().join("catalog").to_str().unwrap())
        .await
        .unwrap();
    let change = lance::CatalogChange::CreateNamespace {
        path: vec!["recoverable".into()],
        if_not_exists: false,
        database: true,
    };
    let intent = lance::prepare_catalog_write(catalog.root()).await.unwrap();
    let request = uuid::Uuid::new_v4().to_string();
    let c = Control::Postgres(Postgres::open(&database(), &root).await.unwrap());
    let op = c
        .begin_request(
            key(),
            "CREATE DATABASE recoverable",
            intent.clone(),
            Some(request.clone()),
            None,
        )
        .await
        .unwrap();
    assert!(c
        .admit(&["erica".into(), "public".into(), "independent".into()])
        .await
        .is_err());
    lance::publish_catalog_change(&intent, &change, None, Default::default())
        .await
        .unwrap();
    drop(c);
    let c = Control::Postgres(super::postgres_tests::reopen(&root).await);
    assert_eq!(
        c.request_result(&request, "CREATE DATABASE recoverable", None, None)
            .await
            .unwrap(),
        Some(0)
    );
    assert!(c
        .request_result(&request, "DROP DATABASE recoverable", None, None)
        .await
        .is_err());
    // Independent SQL, same client identity: PG's unique index enforces it too.
    assert!(c
        .begin_request(key(), "other", intent.clone(), Some(request.clone()), None)
        .await
        .is_err());
    assert_eq!(
        c.operations()
            .await
            .unwrap()
            .iter()
            .find(|o| o.id == op.id)
            .unwrap()
            .state,
        "committed"
    );
    let next = lance::prepare_catalog_write(catalog.root()).await.unwrap();
    let pending = c
        .begin_request(
            key(),
            "DROP DATABASE recoverable",
            next.clone(),
            Some(uuid::Uuid::new_v4().to_string()),
            None,
        )
        .await
        .unwrap();
    drop(c);
    let c = Control::Postgres(super::postgres_tests::reopen(&root).await);
    assert_eq!(c.recover(&pending.id).await.unwrap().state, "fenced");
    assert!(lance::publish_catalog_change(
        &next,
        &lance::CatalogChange::DropNamespace {
            path: vec!["recoverable".into()],
            if_exists: false,
            database: true
        },
        None,
        Default::default()
    )
    .await
    .is_err());
    drop(c);
    cleanup(&root).await;
}
