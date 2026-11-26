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
    catalog.create_database("erica", true).await.unwrap();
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
        assert!(
            crate::catalog::indexes::plan(&ctx, sql).await.is_err(),
            "{sql}"
        );
    }
    for sql in [
        "CREATE INDEX body_fts ON erica.public.docs USING INVERTED (body)",
        "CALL optimize_fts_index('docs','body_fts')",
        "CALL drop_fts_index('docs','body_fts')",
    ] {
        catalog.register(&ctx).await.unwrap();
        let plan = crate::catalog::indexes::plan(&ctx, sql).await.unwrap();
        ctx.execute_logical_plan(plan)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn vector_index_sql_lifecycle() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(
        lance::LanceCatalog::open(dir.path().to_str().unwrap())
            .await
            .unwrap(),
    );
    catalog.create_database("erica", true).await.unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "v",
        DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 2),
        true,
    )]));
    catalog
        .create_from_reader(
            "vectors",
            RecordBatchIterator::new(std::iter::empty(), schema),
            Default::default(),
        )
        .await
        .unwrap();
    let ctx = SessionContext::new_with_config(
        SessionConfig::new().with_default_catalog_and_schema("erica", "public"),
    );
    catalog.register(&ctx).await.unwrap();
    ctx.sql("INSERT INTO vectors VALUES ([1,0]),([0,1]),([-1,0])")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    catalog.register(&ctx).await.unwrap();
    for sql in [
        "CREATE INDEX idx ON vectors USING IVF_FLAT (v)",
        "CREATE INDEX idx ON vectors USING IVF_FLAT (v) WITH (num_partitions=0)",
        "CREATE INDEX idx ON vectors USING IVF_FLAT (v) WITH (num_partitions=1, num_partitions=2)",
        "CREATE INDEX idx ON vectors USING IVF_FLAT (v) WITH (num_partitions=1, metric='bad')",
        "CREATE UNIQUE INDEX idx ON vectors USING IVF_FLAT (v) WITH (num_partitions=1)",
        "CREATE INDEX idx ON vectors USING IVF_FLAT (v) WITH (num_partitions=1) WHERE v IS NOT NULL",
    ] { assert!(crate::catalog::indexes::plan(&ctx,sql).await.is_err(),"{sql}"); }
    for sql in [
        "CREATE INDEX idx ON vectors USING IVF_FLAT (v) WITH (num_partitions=1, metric='l2')",
        "CALL optimize_vector_index('vectors','idx')",
        "CALL drop_vector_index('vectors','idx')",
    ] {
        catalog.register(&ctx).await.unwrap();
        let plan = crate::catalog::indexes::plan(&ctx, sql).await.unwrap();
        let (plan, intent) = lance::prepare_write(plan).await.unwrap();
        ctx.execute_logical_plan(plan)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            lance::resolve_write(&intent.unwrap()).await.unwrap(),
            lance::WriteResolution::Committed(0)
        );
    }
}

#[tokio::test]
async fn manual_compaction_sql() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(
        lance::LanceCatalog::open(dir.path().to_str().unwrap())
            .await
            .unwrap(),
    );
    catalog.create_database("erica", true).await.unwrap();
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
    for sql in [
        "INSERT INTO docs VALUES ('keep')",
        "INSERT INTO docs VALUES ('remove'), ('also keep')",
        "DELETE FROM docs WHERE body = 'remove'",
    ] {
        catalog.register(&ctx).await.unwrap();
        ctx.sql(sql).await.unwrap().collect().await.unwrap();
    }
    catalog.register(&ctx).await.unwrap();
    for sql in [
        "CALL compact_table()",
        "CALL compact_table(1)",
        "CALL compact_table('docs', 0)",
        "CALL compact_table('docs', -1)",
        "CALL compact_table('docs', 100000001)",
        "CALL compact_table('docs', 1.5)",
        "CALL compact_table('docs', '1')",
        "CALL compact_table('docs', 1, 2)",
        "CALL compact_table('docs') FILTER (WHERE true)",
        "CALL compact_table('docs'); SELECT 1",
    ] {
        assert!(
            crate::catalog::indexes::plan(&ctx, sql).await.is_err(),
            "{sql}"
        );
    }
    for sql in [
        "CALL compact_table('erica.public.docs', 1000000)",
        "CALL compact_table('docs')",
    ] {
        catalog.register(&ctx).await.unwrap();
        let before = catalog.table("docs").await.unwrap().version();
        let plan = crate::catalog::indexes::plan(&ctx, sql).await.unwrap();
        let (plan, intent) = lance::prepare_write(plan).await.unwrap();
        let intent = intent.unwrap();
        assert_eq!(intent.kind, lance::WriteKind::Compaction);
        ctx.execute_logical_plan(plan.clone())
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            lance::resolve_write(&intent).await.unwrap(),
            lance::WriteResolution::Committed(0)
        );
        ctx.execute_logical_plan(plan)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let table = catalog.table("docs").await.unwrap();
        assert_eq!(table.version(), before + 1);
        assert_eq!(table.fragment_count(), 1);
        catalog.register(&ctx).await.unwrap();
        let rows = ctx
            .sql("SELECT body FROM docs ORDER BY body")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let values = rows[0]
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringArray>()
            .unwrap();
        assert_eq!(
            values.iter().collect::<Vec<_>>(),
            vec![Some("also keep"), Some("keep")]
        );
    }
    let plan =
        crate::catalog::indexes::plan(&ctx, "CREATE INDEX idx ON docs USING INVERTED (body)")
            .await
            .unwrap();
    ctx.execute_logical_plan(plan)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    catalog.register(&ctx).await.unwrap();
    let before = catalog.table("docs").await.unwrap().version();
    assert!(
        crate::catalog::indexes::plan(&ctx, "CALL compact_table('docs')")
            .await
            .unwrap_err()
            .message()
            .contains("without indexes")
    );
    assert_eq!(catalog.table("docs").await.unwrap().version(), before);
}

#[tokio::test]
async fn manual_sorted_rewrite_sql() {
    use datafusion::arrow::array::StringArray;
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(
        lance::LanceCatalog::open(dir.path().to_str().unwrap())
            .await
            .unwrap(),
    );
    catalog.create_database("erica", true).await.unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("body", DataType::Utf8, true)]));
    catalog
        .create_from_reader(
            "docs",
            RecordBatchIterator::new(std::iter::empty(), schema.clone()),
            Default::default(),
        )
        .await
        .unwrap();
    let ctx = SessionContext::new_with_config(
        SessionConfig::new().with_default_catalog_and_schema("erica", "public"),
    );
    for sql in [
        "INSERT INTO docs VALUES ('z'), (NULL)",
        "INSERT INTO docs VALUES ('b'), ('a'), ('remove')",
        "DELETE FROM docs WHERE body='remove'",
    ] {
        catalog.register(&ctx).await.unwrap();
        ctx.sql(sql).await.unwrap().collect().await.unwrap();
    }
    catalog.register(&ctx).await.unwrap();
    for sql in [
        "CALL rewrite_table('docs')",
        "CALL rewrite_table('docs','missing')",
        "CALL rewrite_table('docs','body',0)",
        "CALL rewrite_table('docs','body',1.5)",
        "CALL rewrite_table('docs','body',2,3)",
    ] {
        assert!(
            crate::catalog::indexes::plan(&ctx, sql).await.is_err(),
            "{sql}"
        );
    }
    let before = catalog.table("docs").await.unwrap().version();
    let plan = crate::catalog::indexes::plan(&ctx, "CALL rewrite_table('docs','body',2)")
        .await
        .unwrap();
    let (plan, intent) = lance::prepare_write(plan).await.unwrap();
    let intent = intent.unwrap();
    assert_eq!(intent.kind, lance::WriteKind::Compaction);
    ctx.execute_logical_plan(plan.clone())
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        lance::resolve_write(&intent).await.unwrap(),
        lance::WriteResolution::Committed(0)
    );
    ctx.execute_logical_plan(plan)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(catalog.table("docs").await.unwrap().version(), before + 1);
    let ds = lance::LanceTable::open(&intent.uri, None).await.unwrap();
    assert_eq!(datafusion::catalog::TableProvider::schema(&ds), schema);
    // Native scanner in storage order verifies actual sorted output, not SQL sorting.
    let physical = datafusion::catalog::TableProvider::scan(&ds, &ctx.state(), None, &[], None)
        .await
        .unwrap();
    let mut values = Vec::new();
    // SQL target one partition preserves the fragment order exposed by LanceScan.
    use futures::TryStreamExt;
    for partition in 0..physical.properties().partitioning.partition_count() {
        let batches: Vec<_> = physical
            .execute(partition, ctx.task_ctx())
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        for batch in batches {
            values.extend(
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .iter()
                    .map(|v| v.map(str::to_owned)),
            );
        }
    }
    assert_eq!(
        values,
        vec![Some("a".into()), Some("b".into()), Some("z".into()), None]
    );
    catalog.register(&ctx).await.unwrap();
    let empty = ctx.sql("DELETE FROM docs").await.unwrap();
    empty.collect().await.unwrap();
    catalog.register(&ctx).await.unwrap();
    let plan = crate::catalog::indexes::plan(&ctx, "CALL rewrite_table('docs','body')")
        .await
        .unwrap();
    ctx.execute_logical_plan(plan)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    catalog.register(&ctx).await.unwrap();
    assert_eq!(
        ctx.sql("SELECT COUNT(*) FROM docs")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap()[0]
            .num_rows(),
        1
    );
}
