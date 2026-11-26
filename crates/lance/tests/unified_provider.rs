use std::sync::Arc;

use datafusion::{
    arrow::{
        datatypes::{DataType, Field, Schema},
        record_batch::{RecordBatch, RecordBatchIterator},
    },
    catalog::TableProvider,
    datasource::source_as_provider,
    logical_expr::LogicalPlan,
    physical_plan::collect,
    prelude::{SessionConfig, SessionContext},
};
use lance::{
    logical_codec, physical_codec, register_fts, register_vector, LanceCatalog, LanceProvider,
};

async fn fixture() -> (tempfile::TempDir, Arc<LanceCatalog>, SessionContext) {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(
        LanceCatalog::open(dir.path().to_str().unwrap())
            .await
            .unwrap(),
    );
    catalog.create_database("erica", true).await.unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("body", DataType::Utf8, true),
        Field::new(
            "v",
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 2),
            true,
        ),
    ]));
    catalog
        .create_from_reader(
            "points",
            RecordBatchIterator::new(std::iter::empty(), schema),
            Default::default(),
        )
        .await
        .unwrap();
    let ctx = SessionContext::new_with_config(
        SessionConfig::new().with_default_catalog_and_schema("erica", "public"),
    );
    catalog.register(&ctx).await.unwrap();
    ctx.sql("INSERT INTO points VALUES (1,'rust',[1.0,0.0]),(2,'rust database',[0.0,1.0]),(3,NULL,NULL)").await.unwrap().collect().await.unwrap();
    // Register fresh query snapshots after the INSERT.
    let ctx = SessionContext::new_with_config(
        SessionConfig::new().with_default_catalog_and_schema("erica", "public"),
    );
    catalog.register(&ctx).await.unwrap();
    let tables = vec![(
        "erica.public.points".into(),
        Arc::new(catalog.table("points").await.unwrap()),
    )];
    register_fts(&ctx, tables.clone());
    register_vector(&ctx, tables);
    (dir, catalog, ctx)
}

async fn wire(ctx: &SessionContext, sql: &str) -> Vec<RecordBatch> {
    let df = ctx.sql(sql).await.unwrap();
    let logical = logical_codec();
    let bytes = datafusion_proto::bytes::logical_plan_to_bytes_with_extension_codec(
        df.logical_plan(),
        logical.as_ref(),
    )
    .unwrap();
    let plan = datafusion_proto::bytes::logical_plan_from_bytes_with_extension_codec(
        &bytes,
        &ctx.task_ctx(),
        logical.as_ref(),
    )
    .unwrap();
    let physical = ctx
        .execute_logical_plan(plan)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let codec = physical_codec();
    let bytes = datafusion_proto::bytes::physical_plan_to_bytes_with_extension_codec(
        physical,
        codec.as_ref(),
    )
    .unwrap();
    let plan = datafusion_proto::bytes::physical_plan_from_bytes_with_extension_codec(
        &bytes,
        &ctx.task_ctx(),
        codec.as_ref(),
    )
    .unwrap();
    collect(plan, ctx.task_ctx()).await.unwrap()
}

#[tokio::test]
async fn sql_sources_use_one_provider_and_normal_writes_retain_recovery() {
    let (_dir, catalog, ctx) = fixture().await;
    let table = ctx.table_provider("points").await.unwrap();
    assert!(table
        .downcast_ref::<LanceProvider>()
        .unwrap()
        .as_table()
        .is_some());
    for (sql, vector) in [
        ("SELECT * FROM fts_search('points','body','rust')", false),
        ("SELECT * FROM vector_search('points','v',[1,0],2)", true),
    ] {
        let df = ctx.sql(sql).await.unwrap();
        // SELECT * is a projection over the table-function source.
        let source = match df.logical_plan() {
            LogicalPlan::Projection(p) => p.input.as_ref(),
            other => other,
        };
        let LogicalPlan::TableScan(scan) = source else {
            panic!("expected table scan: {source}")
        };
        let provider = source_as_provider(&scan.source).unwrap();
        let unified = provider.downcast_ref::<LanceProvider>().unwrap();
        assert_eq!(unified.as_vector().is_some(), vector);
        assert_eq!(unified.as_fts().is_some(), !vector);
        assert!(unified.delete_from(&ctx.state(), vec![]).await.is_err());
        let input = provider.scan(&ctx.state(), None, &[], None).await.unwrap();
        assert!(unified
            .insert_into(
                &ctx.state(),
                input,
                datafusion::logical_expr::dml::InsertOp::Append
            )
            .await
            .is_err());
        let batches = wire(&ctx, sql).await;
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    }
    for sql in [
        "INSERT INTO points VALUES (4,'new',[2.0,0.0])",
        "DELETE FROM points WHERE id=2",
    ] {
        let ctx = SessionContext::new_with_config(
            SessionConfig::new().with_default_catalog_and_schema("erica", "public"),
        );
        catalog.register(&ctx).await.unwrap();
        let df = ctx.sql(sql).await.unwrap();
        let (plan, intent) = lance::prepare_write(df.logical_plan().clone())
            .await
            .unwrap();
        let intent = intent.unwrap();
        let LogicalPlan::Dml(dml) = &plan else {
            panic!("expected mutation")
        };
        let target = source_as_provider(&dml.target).unwrap();
        assert!(target
            .downcast_ref::<LanceProvider>()
            .unwrap()
            .as_table()
            .is_some());
        let codec = logical_codec();
        let bytes = datafusion_proto::bytes::logical_plan_to_bytes_with_extension_codec(
            &plan,
            codec.as_ref(),
        )
        .unwrap();
        let plan = datafusion_proto::bytes::logical_plan_from_bytes_with_extension_codec(
            &bytes,
            &ctx.task_ctx(),
            codec.as_ref(),
        )
        .unwrap();
        ctx.execute_logical_plan(plan)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            lance::resolve_write(&intent).await.unwrap(),
            lance::WriteResolution::Committed(1)
        );
    }
}

#[tokio::test]
async fn ordinary_sql_results_match_sdk_provider() {
    let (_dir, _catalog, ctx) = fixture().await;
    let table = ctx.table_provider("points").await.unwrap();
    let provider = table.downcast_ref::<LanceProvider>().unwrap();
    let snapshot = serde_json::to_value(
        lance::VectorTable::exact(
            provider.as_table().unwrap(),
            "v".into(),
            vec![1.0, 0.0],
            2,
            "l2".into(),
        )
        .unwrap(),
    )
    .unwrap();
    let dataset = lance_sdk::Dataset::open(snapshot["snapshot"]["uri"].as_str().unwrap())
        .await
        .unwrap();
    let sdk = SessionContext::new();
    sdk.register_table(
        "points",
        Arc::new(lance_sdk::datafusion::LanceTableProvider::new(
            Arc::new(dataset),
            false,
            false,
        )),
    )
    .unwrap();
    for sql in [
        "SELECT id FROM points WHERE body IS NOT NULL AND id >= 2 ORDER BY id LIMIT 1",
        "SELECT COUNT(*) FROM points WHERE body IS NULL",
        "SELECT body,id FROM points ORDER BY id LIMIT 2 OFFSET 1",
        "SELECT id FROM points LIMIT 0",
    ] {
        let ours = wire(&ctx, sql).await;
        let native = sdk.sql(sql).await.unwrap().collect().await.unwrap();
        let render = |batches: &[RecordBatch]| {
            datafusion::arrow::util::pretty::pretty_format_batches(batches)
                .unwrap()
                .to_string()
        };
        assert_eq!(render(&ours), render(&native), "{sql}");
    }
}
