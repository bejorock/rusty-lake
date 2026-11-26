use crate::{
    catalog::{
        management::{mutation_plan, update},
        views,
    },
    configuration::read_query,
};
use datafusion::arrow::array::Int64Array;
use lance::{LanceCatalog, WriteOptions};
use std::sync::Arc;

async fn catalog(dir: &tempfile::TempDir) -> Arc<LanceCatalog> {
    Arc::new(
        LanceCatalog::open(dir.path().to_str().unwrap())
            .await
            .unwrap(),
    )
}

async fn rows(catalog: &Arc<LanceCatalog>, sql: &str) -> Vec<i64> {
    let ctx = views::metadata_context(catalog).await.unwrap();
    read_query(&ctx, sql)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap()
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect()
}

async fn mutate(catalog: &Arc<LanceCatalog>, sql: &str) {
    let ctx = views::metadata_context(catalog).await.unwrap();
    let plan = mutation_plan(&ctx, sql).await.unwrap();
    ctx.execute_logical_plan(plan)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
}

#[tokio::test]
async fn root_is_empty_then_tables_and_views_coexist_with_explicit_nested_paths() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = catalog(&dir).await;
    assert_eq!(
        warehouse.namespace_paths().await.unwrap(),
        [Vec::<String>::new()]
    );
    assert!(warehouse.table_names_at(&[]).await.unwrap().is_empty());
    assert!(update(&warehouse, "CREATE NAMESPACE erica.public")
        .await
        .is_err());
    for sql in [
        "CREATE NAMESPACE erica",
        "CREATE NAMESPACE erica.public",
        "CREATE NAMESPACE erica.public.archive",
        "CREATE TABLE erica.orders (id BIGINT)",
        "CREATE TABLE erica.public.archive.orders (id BIGINT)",
    ] {
        update(&warehouse, sql).await.unwrap();
    }
    mutate(&warehouse, "INSERT INTO erica.orders VALUES (2)").await;
    mutate(
        &warehouse,
        "INSERT INTO erica.public.archive.orders VALUES (3),(4)",
    )
    .await;
    assert_eq!(
        rows(
            &warehouse,
            "SELECT orders.id FROM erica.public.archive.orders WHERE id=3"
        )
        .await,
        [3]
    );
    let ctx = views::metadata_context(&warehouse).await.unwrap();
    assert!(read_query(&ctx, "SELECT * FROM orders").await.is_err());
    mutate(
        &warehouse,
        "DELETE FROM erica.public.archive.orders WHERE id=4",
    )
    .await;
    update(&warehouse, "CREATE TABLE orders (id BIGINT)")
        .await
        .unwrap();
    mutate(&warehouse, "INSERT INTO orders VALUES (1)").await;
    for sql in [
        "CREATE VIEW totals AS SELECT id FROM orders",
        "CREATE VIEW erica.public.archive.root_orders AS SELECT id FROM orders",
        "CREATE VIEW archive_orders AS SELECT o.id FROM erica.public.archive.orders o",
        // A later manifest rewrite must preserve root metadata.
        "CREATE NAMESPACE another",
    ] {
        update(&warehouse, sql).await.unwrap();
    }
    assert!(update(&warehouse, "DROP TABLE orders").await.is_err());
    assert!(update(&warehouse, "DROP NAMESPACE erica").await.is_err());
    drop(warehouse);
    let reopened = catalog(&dir).await;
    for (name, expected) in [
        ("orders", 1),
        ("erica.orders", 2),
        ("erica.public.archive.orders", 3),
        ("totals", 1),
        ("erica.public.archive.root_orders", 1),
        ("archive_orders", 3),
    ] {
        assert_eq!(
            rows(&reopened, &format!("SELECT id FROM {name}")).await,
            [expected]
        );
    }
    assert_eq!(
        rows(
            &reopened,
            "SELECT erica.public.archive.orders.* FROM erica.public.archive.orders"
        )
        .await,
        [3]
    );
    assert_eq!(
        rows(
            &reopened,
            "SELECT erica.public.archive.orders.id FROM erica.public.archive.orders"
        )
        .await,
        [3]
    );
    update(&reopened, "DROP VIEW totals").await.unwrap();
    assert!(!lance::view_definitions(reopened.root())
        .await
        .unwrap()
        .contains_key(&vec!["totals".into()]));
}

#[tokio::test]
async fn namespace_reservations_do_not_apply_to_relation_names() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = catalog(&dir).await;
    for sql in [
        "CREATE NAMESPACE system",
        "CREATE NAMESPACE north.system",
        "CREATE NAMESPACE north.information_schema",
        "CREATE NAMESPACE north.\"__erica_ns_73616c65732e61726368697665\"",
    ] {
        assert!(update(&warehouse, sql).await.is_err(), "{sql}");
    }
    for sql in [
        "CREATE NAMESPACE north",
        "CREATE NAMESPACE north.sales",
        "CREATE NAMESPACE north.sales.archive",
        "CREATE TABLE system (id BIGINT)",
        "CREATE TABLE north.sales.archive.system (id BIGINT)",
        "CREATE VIEW information_schema AS SELECT id FROM system",
    ] {
        update(&warehouse, sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    mutate(&warehouse, "INSERT INTO system VALUES (1)").await;
    mutate(
        &warehouse,
        "INSERT INTO north.\"sales.archive\".system VALUES (2)",
    )
    .await;
    drop(warehouse);
    let reopened = catalog(&dir).await;
    assert_eq!(
        rows(&reopened, "SELECT id FROM information_schema").await,
        [1]
    );
    assert_eq!(
        rows(&reopened, "SELECT id FROM north.sales.archive.system").await,
        [2]
    );
    assert_eq!(rows(&reopened, "SELECT 42::BIGINT").await, [42]);
}

#[tokio::test]
async fn legacy_view_retains_home_binding_without_rebinding_to_root() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = catalog(&dir).await;
    for sql in [
        "CREATE DATABASE erica",
        "CREATE TABLE erica.public.orders (id BIGINT)",
        "CREATE TABLE orders (id BIGINT)",
    ] {
        update(&warehouse, sql).await.unwrap();
    }
    mutate(&warehouse, "INSERT INTO erica.public.orders VALUES (11)").await;
    mutate(&warehouse, "INSERT INTO orders VALUES (22)").await;
    let definition = serde_json::from_value(serde_json::json!({ "query": "SELECT id FROM orders", "dependencies": [["erica", "public", "orders"]] })).unwrap();
    let intent = lance::prepare_catalog_write(warehouse.root())
        .await
        .unwrap();
    lance::publish_catalog_change(
        &intent,
        &lance::CatalogChange::CreateView {
            path: vec!["erica".into(), "public".into(), "old".into()],
            definition,
        },
        None,
        WriteOptions::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        rows(&warehouse, "SELECT id FROM erica.public.old").await,
        [11]
    );
    assert_eq!(rows(&warehouse, "SELECT id FROM orders").await, [22]);
    assert!(update(&warehouse, "DROP TABLE erica.public.orders")
        .await
        .is_err());
}
