use datafusion::{
    arrow::{
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatchIterator,
    },
    prelude::{SessionConfig, SessionContext},
};
use std::sync::Arc;
#[tokio::test]
async fn index_sql_validation_and_execution() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(
        lance::LanceCatalog::open(dir.path().to_str().unwrap())
            .await
            .unwrap(),
    );
    let schema = Arc::new(Schema::new(vec![Field::new("body", DataType::Utf8, true)]));
    catalog
        .create_from_reader(
            "docs",
            RecordBatchIterator::new(std::iter::empty(), schema),
            Default::default(),
        )
        .await
        .unwrap();
    let ctx = SessionContext::new_with_config(
        SessionConfig::new().with_default_catalog_and_schema("erica", "public"),
    );
    catalog.register(&ctx).await.unwrap();
    ctx.sql("INSERT INTO docs VALUES ('rust engine')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    // New session pins the inserted snapshot.
    catalog.register(&ctx).await.unwrap();
    for sql in [
        "CREATE UNIQUE INDEX fts ON docs USING INVERTED (body)",
        "CREATE INDEX IF NOT EXISTS fts ON docs USING INVERTED (body)",
        "CREATE INDEX fts ON docs USING BTREE (body)",
        "CREATE INDEX fts ON docs USING INVERTED (lower(body))",
        "CREATE INDEX fts ON docs USING INVERTED (body) WHERE body IS NOT NULL",
        "CALL drop_fts_index('docs','fts') FILTER (WHERE true)",
        "CALL optimize_fts_index('docs')",
        "CREATE INDEX fts ON docs USING INVERTED (body); SELECT 1",
    ] {
        assert!(crate::fts::plan(&ctx, sql).await.is_err(), "{sql}");
    }
    for sql in [
        "CREATE INDEX body_fts ON erica.public.docs USING INVERTED (body)",
        "CALL optimize_fts_index('docs','body_fts')",
        "CALL drop_fts_index('docs','body_fts')",
    ] {
        catalog.register(&ctx).await.unwrap();
        let plan = crate::fts::plan(&ctx, sql).await.unwrap();
        ctx.execute_logical_plan(plan)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
    }
}
