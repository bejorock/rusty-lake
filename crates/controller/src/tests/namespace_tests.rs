use crate::catalog::management::update;
use datafusion::prelude::{SessionConfig, SessionContext};
use lance::LanceCatalog;
use std::sync::Arc;

#[tokio::test]
async fn persisted_schemas_isolate_tables_and_resolve_qualified_mutations() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(
        LanceCatalog::open(dir.path().to_str().unwrap())
            .await
            .unwrap(),
    );
    assert!(catalog.schema_names().await.unwrap().is_empty());
    update(&catalog, "CREATE DATABASE erica").await.unwrap();
    update(&catalog, "CREATE SCHEMA analytics").await.unwrap();
    update(&catalog, "CREATE SCHEMA IF NOT EXISTS erica.analytics")
        .await
        .unwrap();
    assert!(update(&catalog, "CREATE SCHEMA analytics").await.is_err());
    for sql in [
        "CREATE SCHEMA system",
        "CREATE SCHEMA information_schema",
        "CREATE SCHEMA other.bad",
        "CREATE SCHEMA bad AUTHORIZATION somebody",
        "DROP SCHEMA analytics CASCADE",
    ] {
        assert!(update(&catalog, sql).await.is_err(), "{sql}");
    }
    assert!(update(&catalog, "CREATE TABLE absent.events (id BIGINT)")
        .await
        .is_err());
    assert_eq!(
        catalog.schema_names().await.unwrap(),
        ["analytics", "public"]
    );
    update(&catalog, "CREATE TABLE erica.public.events (id BIGINT)")
        .await
        .unwrap();
    update(&catalog, "CREATE TABLE erica.analytics.events (id BIGINT)")
        .await
        .unwrap();
    assert!(update(&catalog, "DROP SCHEMA analytics").await.is_err());
    let reopened = Arc::new(
        LanceCatalog::open(dir.path().to_str().unwrap())
            .await
            .unwrap(),
    );
    assert_eq!(
        reopened.schema_names().await.unwrap(),
        ["analytics", "public"]
    );
    let ctx = SessionContext::new_with_config(
        SessionConfig::new().with_default_catalog_and_schema("erica", "public"),
    );
    reopened.register(&ctx).await.unwrap();
    for (sql, rows) in [
        ("INSERT INTO events VALUES (1)", 1),
        ("INSERT INTO erica.analytics.events VALUES (2),(3)", 2),
        ("DELETE FROM analytics.events WHERE id=2", 1),
    ] {
        let result = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let count = result[0]
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::UInt64Array>()
            .unwrap()
            .value(0);
        assert_eq!(count, rows);
        // Refresh pinned providers between independent statements.
        reopened.register(&ctx).await.unwrap();
    }
    let rows = ctx
        .sql("SELECT p.id AS a, q.id AS b FROM events p CROSS JOIN erica.analytics.events q")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(rows.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
    update(&reopened, "DROP TABLE erica.analytics.events")
        .await
        .unwrap();
    update(&reopened, "DROP SCHEMA erica.analytics")
        .await
        .unwrap();
    update(&reopened, "DROP SCHEMA IF EXISTS analytics")
        .await
        .unwrap();
    assert_eq!(reopened.table_names().await.unwrap(), ["events"]);
    assert_eq!(reopened.schema_names().await.unwrap(), ["public"]);
    assert!(ctx.catalog("lance").is_none());
}
