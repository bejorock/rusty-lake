use crate::catalog::{management::update, views};
use datafusion::{
    arrow::{
        array::{Array, Int64Array},
        record_batch::RecordBatch,
    },
    prelude::SessionContext,
};
use lance::LanceCatalog;
use std::sync::Arc;

async fn catalog(dir: &tempfile::TempDir) -> Arc<LanceCatalog> {
    Arc::new(
        LanceCatalog::open(dir.path().to_str().unwrap())
            .await
            .unwrap(),
    )
}

async fn context(catalog: &Arc<LanceCatalog>) -> SessionContext {
    views::metadata_context(catalog).await.unwrap()
}

async fn query(ctx: &SessionContext, sql: &str) -> Vec<RecordBatch> {
    ctx.sql(sql).await.unwrap().collect().await.unwrap()
}

async fn value(ctx: &SessionContext, sql: &str) -> i64 {
    let batches = query(ctx, sql).await;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    let array = batches
        .iter()
        .find(|b| b.num_rows() == 1)
        .unwrap()
        .column(0);
    assert!(!array.is_null(0));
    array
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
}

#[tokio::test]
async fn persisted_view_binds_home_schema_and_replans_current_snapshots() {
    let dir = tempfile::tempdir().unwrap();
    let first = catalog(&dir).await;
    for sql in [
        "CREATE DATABASE erica",
        "CREATE DATABASE sales",
        "CREATE SCHEMA sales.analytics",
        "CREATE TABLE erica.public.orders (id BIGINT, amount BIGINT)",
        "CREATE TABLE sales.analytics.orders (id BIGINT, amount BIGINT)",
        "CREATE TABLE sales.analytics.customers (id BIGINT)",
    ] {
        update(&first, sql).await.unwrap();
    }
    let ctx = context(&first).await;
    for sql in [
        "INSERT INTO erica.public.orders VALUES (1, 999)",
        "INSERT INTO sales.analytics.orders VALUES (1, 20), (2, 30)",
        "INSERT INTO sales.analytics.customers VALUES (1), (2)",
    ] {
        query(&ctx, sql).await;
    }
    update(&first, "CREATE VIEW sales.analytics.revenue AS SELECT SUM(o.amount) AS total FROM sales.analytics.orders o JOIN sales.analytics.customers c ON o.id = c.id").await.unwrap();
    let result = "SELECT total FROM sales.analytics.revenue";
    let old = context(&first).await;
    assert_eq!(value(&old, result).await, 50);
    update(&first, "CREATE VIEW sales.analytics.top_order AS SELECT amount FROM sales.analytics.orders WHERE amount > 10 ORDER BY amount DESC LIMIT 1").await.unwrap();
    let limited = context(&first).await;
    assert_eq!(
        value(&limited, "SELECT amount FROM sales.analytics.top_order").await,
        30
    );
    assert_eq!(
        value(
            &limited,
            "SELECT COUNT(*) FROM sales.analytics.top_order WHERE amount < 30"
        )
        .await,
        0
    );
    update(&first, "DROP VIEW sales.analytics.top_order")
        .await
        .unwrap();
    let defs = lance::view_definitions(first.root()).await.unwrap();
    assert_eq!(defs.values().next().unwrap().dependencies.len(), 2);
    for rejected in [
        "DROP TABLE sales.analytics.orders",
        "DROP TABLE sales.analytics.revenue",
        "DROP VIEW sales.analytics.orders",
        "CREATE TABLE sales.analytics.revenue (id BIGINT)",
        "CREATE VIEW sales.analytics.revenue AS SELECT 0",
        "CREATE VIEW sales.analytics.nested AS SELECT * FROM revenue",
        "CREATE VIEW sales.analytics.v AS SELECT * FROM absent",
        "CREATE VIEW sales.analytics.v AS SELECT $1",
        "CREATE OR REPLACE VIEW sales.analytics.revenue AS SELECT 0",
        "DROP VIEW sales.analytics.revenue CASCADE",
    ] {
        assert!(update(&first, rejected).await.is_err(), "{rejected}");
    }
    assert!(old
        .sql("INSERT INTO sales.analytics.revenue VALUES (0)")
        .await
        .unwrap()
        .collect()
        .await
        .is_err());
    query(&old, "INSERT INTO sales.analytics.orders VALUES (1, 7)").await;
    assert_eq!(value(&old, result).await, 50);
    drop(first);
    let reopened = catalog(&dir).await;
    let fresh = context(&reopened).await;
    assert_eq!(value(&fresh, result).await, 57);
    query(
        &fresh,
        "DELETE FROM sales.analytics.orders WHERE amount = 30",
    )
    .await;
    assert_eq!(value(&context(&reopened).await, result).await, 27);
    update(&reopened, "DROP VIEW sales.analytics.revenue")
        .await
        .unwrap();
    update(&reopened, "DROP VIEW IF EXISTS sales.analytics.revenue")
        .await
        .unwrap();
    update(&reopened, "DROP TABLE sales.analytics.orders")
        .await
        .unwrap();
    assert!(lance::view_definitions(reopened.root())
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn invalid_definition_does_not_block_other_queries_or_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = catalog(&dir).await;
    update(&catalog, "CREATE TABLE base (id BIGINT)")
        .await
        .unwrap();
    update(&catalog, "CREATE VIEW valid AS SELECT 42 AS answer")
        .await
        .unwrap();
    catalog.create_database("erica", true).await.unwrap();
    // Simulate an out-of-band catalog writer. SQL CREATE VIEW rejects this.
    let intent = lance::prepare_catalog_write(catalog.root()).await.unwrap();
    lance::publish_catalog_change(
        &intent,
        &lance::CatalogChange::CreateView {
            path: vec!["erica".into(), "public".into(), "broken".into()],
            definition: lance::ViewDefinition {
                root_resolution: false,
                identity: None,
                query: "SELECT * FROM missing".into(),
                dependencies: Default::default(),
            },
        },
        None,
        lance::WriteOptions::default(),
    )
    .await
    .unwrap();

    let ctx = SessionContext::new_with_config(
        datafusion::prelude::SessionConfig::new()
            .with_default_catalog_and_schema(lance::ROOT_CATALOG, lance::ROOT_SCHEMA),
    );
    catalog.register(&ctx).await.unwrap();
    for (sql, expected) in [
        ("SELECT COUNT(*) FROM base", 0),
        ("SELECT answer FROM valid", 42),
    ] {
        views::register_referenced(&ctx, catalog.root(), sql)
            .await
            .unwrap();
        assert_eq!(value(&ctx, sql).await, expected);
    }
    let error =
        views::register_referenced(&ctx, catalog.root(), "SELECT * FROM erica.public.broken")
            .await
            .unwrap_err();
    assert!(error
        .to_string()
        .contains("Cannot plan view erica.public.broken"));
    let metadata = views::metadata_context(&catalog).await.unwrap();
    assert!(!metadata.table_exist("broken").unwrap());
    assert!(metadata.table_exist("valid").unwrap());
    update(&catalog, "DROP VIEW erica.public.broken")
        .await
        .unwrap();
}

#[tokio::test]
async fn view_only_namespace_cannot_be_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = catalog(&dir).await;
    for sql in [
        "CREATE DATABASE demo",
        "CREATE NAMESPACE analytics",
        "CREATE VIEW demo.public.v AS SELECT 42 AS answer",
        "CREATE VIEW analytics.v AS SELECT 43 AS answer",
    ] {
        update(&catalog, sql).await.unwrap();
    }
    assert!(update(&catalog, "DROP DATABASE demo").await.is_err());
    assert!(update(&catalog, "DROP NAMESPACE analytics").await.is_err());
    update(&catalog, "DROP VIEW demo.public.v").await.unwrap();
    update(&catalog, "DROP VIEW analytics.v").await.unwrap();
    update(&catalog, "DROP DATABASE demo").await.unwrap();
    update(&catalog, "DROP NAMESPACE analytics").await.unwrap();
}
