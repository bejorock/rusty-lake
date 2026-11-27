use crate::catalog::management::update;
use datafusion::prelude::{SessionConfig, SessionContext};
use lance::LanceCatalog;
use std::sync::Arc;

#[tokio::test]
async fn databases_persist_and_keep_qualified_tables_isolated() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_str().unwrap();
    let catalog = Arc::new(LanceCatalog::open(root).await.unwrap());
    assert!(catalog.database_names().await.unwrap().is_empty());
    update(&catalog, "CREATE DATABASE erica").await.unwrap();
    update(&catalog, "CREATE DATABASE sales").await.unwrap();
    update(&catalog, "CREATE DATABASE IF NOT EXISTS sales")
        .await
        .unwrap();
    assert!(update(&catalog, "CREATE DATABASE sales").await.is_err());
    assert_eq!(
        catalog
            .for_database("sales")
            .await
            .unwrap()
            .schema_names()
            .await
            .unwrap(),
        ["public"]
    );
    for sql in [
        "CREATE DATABASE bad LOCATION 'somewhere'",
        "CREATE DATABASE erica.bad",
        "DROP DATABASE sales CASCADE",
        "CREATE DATABASE system",
    ] {
        assert!(update(&catalog, sql).await.is_err(), "{sql}");
    }
    update(&catalog, "CREATE SCHEMA sales.analytics")
        .await
        .unwrap();
    update(&catalog, "CREATE TABLE sales.analytics.events (id BIGINT)")
        .await
        .unwrap();
    update(&catalog, "CREATE TABLE sales.public.events (id BIGINT)")
        .await
        .unwrap();
    update(&catalog, "CREATE TABLE erica.public.events (id BIGINT)")
        .await
        .unwrap();
    assert!(update(&catalog, "DROP DATABASE sales").await.is_err());
    let reopened = Arc::new(LanceCatalog::open(root).await.unwrap());
    assert_eq!(reopened.database_names().await.unwrap(), ["erica", "sales"]);
    let ctx = SessionContext::new_with_config(
        SessionConfig::new().with_default_catalog_and_schema("erica", "public"),
    );
    reopened.register(&ctx).await.unwrap();
    for sql in [
        "INSERT INTO events VALUES (1)",
        "INSERT INTO sales.public.events VALUES (2)",
        "INSERT INTO sales.analytics.events VALUES (3),(4)",
        "DELETE FROM sales.analytics.events WHERE id=4",
    ] {
        ctx.sql(sql).await.unwrap().collect().await.unwrap();
        reopened.register(&ctx).await.unwrap();
    }
    let batches = ctx.sql("SELECT a.id, b.id, c.id FROM events a CROSS JOIN sales.public.events b CROSS JOIN sales.analytics.events c").await.unwrap().collect().await.unwrap();
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
    update(&reopened, "DROP TABLE sales.analytics.events")
        .await
        .unwrap();
    assert!(update(&reopened, "DROP DATABASE sales").await.is_err());
    update(&reopened, "DROP SCHEMA sales.analytics")
        .await
        .unwrap();
    update(&reopened, "DROP TABLE sales.public.events")
        .await
        .unwrap();
    update(&reopened, "DROP DATABASE sales").await.unwrap();
    update(&reopened, "DROP DATABASE IF EXISTS sales")
        .await
        .unwrap();
    assert!(update(&reopened, "DROP DATABASE sales").await.is_err());
    assert_eq!(reopened.database_names().await.unwrap(), ["erica"]);
    assert_eq!(reopened.table_names().await.unwrap(), ["events"]);
}
