//! Explicitly opt-in real PostgreSQL tests. Each case uses an isolated catalog
//! root and removes only its own control rows. Never touches lakehouse objects.
use crate::control::{journal::Key, Control, Postgres};
use tokio_postgres::{Config, NoTls};
pub(super) fn database() -> String {
    crate::configuration::environment::load().expect("load frontend environment");
    std::env::var("ERICA_TEST_CONTROL_DATABASE").expect("set ERICA_TEST_CONTROL_DATABASE")
}
pub(super) fn key() -> Key {
    ["erica".into(), "public".into(), "test".into()]
}
pub(super) fn intent() -> lance::WriteIntent {
    lance::WriteIntent {
        kind: lance::WriteKind::Dml,
        uri: "file:///not-a-dataset".into(),
        read_version: 1,
        mutation_id: uuid::Uuid::new_v4().to_string(),
        creation_transaction: uuid::Uuid::new_v4().to_string(),
    }
}
pub(super) async fn admin() -> tokio_postgres::Client {
    crate::configuration::environment::load().expect("load frontend environment");
    let mut c = Config::new();
    c.host(std::env::var("PG_HOST").unwrap())
        .port(std::env::var("PG_PORT").unwrap().parse().unwrap())
        .user(std::env::var("PG_USER").unwrap())
        .password(std::env::var("PG_PASSWORD").unwrap())
        .dbname(database());
    let (client, connection) = c.connect(NoTls).await.unwrap();
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}
pub(super) async fn reopen(root: &str) -> Postgres {
    for _ in 0..100 {
        if let Ok(p) = Postgres::open(&database(), root).await {
            return p;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("owner session did not release");
}
pub(super) async fn cleanup(root: &str) {
    let client = admin().await;
    client.execute("DELETE FROM erica_control.write_operations WHERE root_id=(SELECT id FROM erica_control.catalog_roots WHERE root=$1)",&[&root]).await.unwrap();
    client
        .execute(
            "DELETE FROM erica_control.catalog_roots WHERE root=$1",
            &[&root],
        )
        .await
        .unwrap();
}
#[tokio::test]
#[ignore = "requires explicitly authorized PostgreSQL development server"]
async fn postgres_ownership_pending_restart_and_immutable_outcomes() {
    let root = format!("postgres-verification/{}", uuid::Uuid::new_v4());
    let p = Postgres::open(&database(), &root).await.unwrap();
    assert!(
        Postgres::open(&database(), &root).await.is_err(),
        "second frontend rejected"
    );
    let op = p.begin(key(), "INSERT test", intent()).await.unwrap();
    assert!(p.begin(key(), "duplicate", intent()).await.is_err());
    drop(p);
    let p = reopen(&root).await;
    assert_eq!(p.operations().await.unwrap()[0].id, op.id);
    assert!(p
        .begin(key(), "not safe to resubmit", intent())
        .await
        .is_err());
    p.terminal(&op.id, "committed", Some(2)).await.unwrap();
    p.terminal(&op.id, "committed", Some(2)).await.unwrap();
    assert!(p.terminal(&op.id, "fenced", None).await.is_err());
    let next = p.begin(key(), "new operation", intent()).await.unwrap();
    assert_ne!(next.id, op.id);
    drop(p);
    cleanup(&root).await;
}
#[tokio::test]
#[ignore = "requires explicitly authorized PostgreSQL development server"]
async fn postgres_session_loss_does_not_reconnect_or_erase_barriers() {
    let root = format!("postgres-verification/{}", uuid::Uuid::new_v4());
    let p = Postgres::open(&database(), &root).await.unwrap();
    let op = p.begin(key(), "submitted", intent()).await.unwrap();
    let admin = admin().await;
    // Identify only this root's dedicated advisory-lock owner, never other sessions.
    let pid:i32=admin.query_one("SELECT pid FROM pg_locks WHERE locktype='advisory' AND classid=$1::int::oid AND objid=(SELECT id::oid FROM erica_control.catalog_roots WHERE root=$2) AND objsubid=2 AND granted",&[&0x45524943i32,&root]).await.unwrap().get(0);
    admin
        .query_one("SELECT pg_terminate_backend($1)", &[&pid])
        .await
        .unwrap();
    assert!(p.begin(key(), "stale owner", intent()).await.is_err());
    assert!(p.terminal(&op.id, "committed", Some(1)).await.is_err());
    let successor = reopen(&root).await;
    assert_eq!(successor.operations().await.unwrap()[0].state, "pending");
    assert!(successor
        .begin(key(), "unsafe takeover", intent())
        .await
        .is_err());
    drop(p);
    drop(successor);
    cleanup(&root).await;
}
#[tokio::test]
#[ignore = "requires explicitly authorized PostgreSQL development server"]
async fn postgres_destination_isolation_and_opaque_global_barrier() {
    let root = format!("postgres-verification/{}", uuid::Uuid::new_v4());
    let p = Postgres::open(&database(), &root).await.unwrap();
    let op = p.begin(key(), "pending", intent()).await.unwrap();
    let mut other = key();
    other[2] = "other".into();
    let second = p.begin(other, "independent", intent()).await.unwrap();
    let control = Control::Postgres(p);
    assert!(control.begin_opaque(key(), "DDL").await.is_err());
    control.committed(&op.id, 1).await.unwrap();
    control.committed(&second.id, 1).await.unwrap();
    let ddl = control.begin_opaque(key(), "DDL").await.unwrap().unwrap();
    assert!(control
        .admit(&["other".into(), "public".into(), "table".into()])
        .await
        .is_err());
    assert!(control.admit_namespace_change().await.is_err());
    assert!(control.recover(&ddl.id).await.is_err());
    assert_eq!(
        control
            .operations()
            .await
            .unwrap()
            .iter()
            .find(|o| o.id == ddl.id)
            .unwrap()
            .state,
        "pending"
    );
    drop(control);
    cleanup(&root).await;
}
#[tokio::test]
#[ignore = "requires explicitly authorized PostgreSQL development server"]
async fn postgres_positive_commit_and_fence_reconcile_across_owner_replacement() {
    use datafusion::{
        arrow::{
            array::Int64Array,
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
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let batch =
        RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1]))]).unwrap();
    catalog
        .create_in(
            "public",
            "test",
            Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema)),
            Default::default(),
        )
        .await
        .unwrap();
    let ctx = SessionContext::new();
    catalog.register(&ctx).await.unwrap();
    let plan = ctx
        .sql("INSERT INTO erica.public.test VALUES (2)")
        .await
        .unwrap()
        .into_unoptimized_plan();
    let (plan, intent) = lance::prepare_write(plan).await.unwrap();
    let control = Control::Postgres(Postgres::open(&database(), &root).await.unwrap());
    let op = control
        .begin(key(), "INSERT INTO test VALUES (2)", intent.unwrap())
        .await
        .unwrap();
    ctx.execute_logical_plan(plan)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    drop(control);
    let control = Control::Postgres(reopen(&root).await);
    control.reconcile(None).await.unwrap();
    assert_eq!(control.operations().await.unwrap()[0].rows, Some(1));
    let ctx = SessionContext::new();
    catalog.register(&ctx).await.unwrap();
    let plan = ctx
        .sql("INSERT INTO erica.public.test VALUES (3)")
        .await
        .unwrap()
        .into_unoptimized_plan();
    let (plan, intent) = lance::prepare_write(plan).await.unwrap();
    let fenced = control
        .begin(key(), "INSERT INTO test VALUES (3)", intent.unwrap())
        .await
        .unwrap();
    drop(control);
    let control = Control::Postgres(reopen(&root).await);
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
