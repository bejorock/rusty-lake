//! Offline execution seam: the real scanner and both codecs, deterministic inference.
use super::*;
use crate::{logical_codec, physical_codec, LanceCatalog};
use datafusion::{
    arrow::{array::Int64Array, record_batch::RecordBatchIterator},
    common::tree_node::{TreeNode, TreeNodeRecursion},
    datasource::source_as_provider,
    logical_expr::LogicalPlan,
    physical_plan::collect,
};
use std::sync::atomic::{AtomicUsize, Ordering};

fn profile() -> rusty_lake_embedding::provider::EmbeddingProfile {
    rusty_lake_embedding::provider::EmbeddingProfile {
        provider: "openai".into(),
        model: "text-embedding-3-small".into(),
        dimensions: 2,
        version: "inline-offline-test".into(),
        mode: "document".into(),
        scope: "test".into(),
    }
}
async fn fixture() -> (tempfile::TempDir, Arc<LanceCatalog>) {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(
        LanceCatalog::open(dir.path().to_str().unwrap())
            .await
            .unwrap(),
    );
    catalog.create_database("erica", true).await.unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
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
    let ctx = SessionContext::new();
    catalog.register(&ctx).await.unwrap();
    ctx.sql("INSERT INTO erica.public.points VALUES (1,[1,0]),(2,[0,1]),(3,[-1,0])")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    (dir, catalog)
}
async fn context(catalog: &Arc<LanceCatalog>) -> SessionContext {
    let ctx = SessionContext::new();
    catalog.register(&ctx).await.unwrap();
    register_vector(
        &ctx,
        vec![(
            "erica.public.points".into(),
            Arc::new(catalog.table("points").await.unwrap()),
        )],
    );
    // The same profile transport used in production; never reads environment or calls APIs.
    let mut bytes = b"erica-embedding-v1\0".to_vec();
    bytes.extend(serde_json::to_vec(&profile()).unwrap());
    ctx.register_udf(
        rusty_lake_embedding::decode_udf("embed", &bytes)
            .unwrap()
            .unwrap()
            .as_ref()
            .clone(),
    );
    ctx
}
async fn table_over_wire(ctx: &SessionContext, sql: &str) -> VectorTable {
    let plan = ctx.sql(sql).await.unwrap().into_optimized_plan().unwrap();
    let bytes = datafusion_proto::bytes::logical_plan_to_bytes_with_extension_codec(
        &plan,
        logical_codec().as_ref(),
    )
    .unwrap();
    let logical = datafusion_proto::bytes::logical_plan_from_bytes_with_extension_codec(
        &bytes,
        &ctx.task_ctx(),
        logical_codec().as_ref(),
    )
    .unwrap();
    let mut table = None;
    logical
        .apply(|node| {
            if let LogicalPlan::TableScan(scan) = node {
                let provider = source_as_provider(&scan.source)?;
                if let Some(p) = provider
                    .downcast_ref::<crate::LanceProvider>()
                    .and_then(crate::LanceProvider::as_vector)
                    .or_else(|| provider.downcast_ref::<VectorTable>())
                {
                    table = Some(p.clone());
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
    let table = table.unwrap();
    // Full optimizer + physical serialization must work, not just our leaf payload.
    let full = ctx
        .execute_logical_plan(logical)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let bytes = datafusion_proto::bytes::physical_plan_to_bytes_with_extension_codec(
        full,
        physical_codec().as_ref(),
    )
    .unwrap();
    let _ = datafusion_proto::bytes::physical_plan_from_bytes_with_extension_codec(
        &bytes,
        &ctx.task_ctx(),
        physical_codec().as_ref(),
    )
    .unwrap();
    let exec: Arc<dyn ExecutionPlan> = Arc::new(VectorExec::new(table, None).unwrap());
    let bytes = datafusion_proto::bytes::physical_plan_to_bytes_with_extension_codec(
        exec,
        physical_codec().as_ref(),
    )
    .unwrap();
    let decoded = datafusion_proto::bytes::physical_plan_from_bytes_with_extension_codec(
        &bytes,
        &ctx.task_ctx(),
        physical_codec().as_ref(),
    )
    .unwrap();
    decoded.downcast_ref::<VectorExec>().unwrap().table.clone()
}
async fn run(
    ctx: &SessionContext,
    table: VectorTable,
    vector: Vec<f32>,
    count: Arc<AtomicUsize>,
) -> Result<Vec<RecordBatch>> {
    let exec = VectorExec::new(table, Some(vec![0, 2]))?;
    let stream = exec.execute_with_embedding(ctx.task_ctx(), move |p, text| async move {
        count.fetch_add(1, Ordering::SeqCst);
        assert_eq!(p, profile());
        assert_eq!(text, "private query text");
        Ok(vector)
    })?;
    use futures::TryStreamExt;
    stream.try_collect().await
}
#[tokio::test]
async fn inline_embedding_is_lazy_once_and_survives_both_codecs() {
    let (_dir, catalog) = fixture().await;
    let ctx = context(&catalog).await;
    let count = Arc::new(AtomicUsize::new(0));
    let sql = "SELECT * FROM vector_search('points','v',embed('default','private query text'),2,'cosine')";
    let table = table_over_wire(&ctx, sql).await;
    assert!(!format!("{table:?}").contains("private query text"));
    assert_eq!(table.embedding.as_ref().unwrap().profile, profile());
    assert_eq!(count.load(Ordering::SeqCst), 0);
    let exec = VectorExec::new(table.clone(), None).unwrap();
    let c = count.clone();
    let stream = exec
        .execute_with_embedding(ctx.task_ctx(), move |_, _| async move {
            c.fetch_add(1, Ordering::SeqCst);
            Ok(vec![1., 0.])
        })
        .unwrap();
    assert_eq!(
        count.load(Ordering::SeqCst),
        0,
        "constructing a stream must not run inference"
    );
    drop(stream);
    let rows = run(&ctx, table.clone(), vec![1., 0.], count.clone())
        .await
        .unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 1);
    let ids = rows[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(ids.values().as_ref(), &[1, 2]);
    let exact = VectorTable::exact(
        &catalog.table("points").await.unwrap(),
        "v".into(),
        vec![1., 0.],
        2,
        "cosine".into(),
    )
    .unwrap();
    let expected = collect(
        Arc::new(VectorExec::new(exact, Some(vec![0, 2])).unwrap()),
        ctx.task_ctx(),
    )
    .await
    .unwrap();
    assert_eq!(rows, expected);
    // Runtime response validation happens before native search, even at this test seam.
    for bad in [vec![0., 0.], vec![1.], vec![f32::NAN, 0.]] {
        assert!(run(&ctx, table.clone(), bad, count.clone()).await.is_err());
    }
    let schema = table.schema();
    let version = catalog.table("points").await.unwrap().snapshot.version;
    assert_eq!(version, table.snapshot.version);
    let mut malformed = table.clone();
    malformed.query = vec![1., 0.];
    assert!(malformed.validate().is_err());
    malformed = table.clone();
    malformed.embedding.as_mut().unwrap().profile.dimensions = 3;
    assert!(malformed.validate().is_err());
    assert_eq!(schema, table.schema());
}
#[tokio::test]
async fn inline_full_relation_is_lazy_once_and_limit_zero_never_initializes_provider() {
    let (_dir, catalog) = fixture().await;
    let ctx = context(&catalog).await;
    let source = "vector_search('points','v',embed('default','private query text'),'cosine')";
    let table = table_over_wire(&ctx, &format!("SELECT * FROM {source}")).await;
    assert!(table.is_scored_relation());
    let count = Arc::new(AtomicUsize::new(0));
    let exec = VectorExec::new(table.clone(), None).unwrap();
    let c = count.clone();
    let unconsumed = exec
        .execute_with_embedding(ctx.task_ctx(), move |_, _| async move {
            c.fetch_add(1, Ordering::SeqCst);
            Ok(vec![1., 0.])
        })
        .unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 0);
    drop(unconsumed);
    let batches = run(&ctx, table.clone(), vec![1., 0.], count.clone())
        .await
        .unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
    assert_eq!(count.load(Ordering::SeqCst), 1);
    for bad in [vec![0., 0.], vec![1.], vec![f32::NAN, 0.]] {
        assert!(run(&ctx, table.clone(), bad, count.clone()).await.is_err());
    }
    let optimized = table_over_wire(
        &ctx,
        &format!("SELECT id, _distance FROM {source} WHERE id > 1 ORDER BY _distance LIMIT 1"),
    )
    .await;
    assert!(optimized.has_native_top_k());
    let before = count.load(Ordering::SeqCst);
    let rows = run(&ctx, optimized, vec![1., 0.], count.clone())
        .await
        .unwrap();
    assert_eq!(count.load(Ordering::SeqCst), before + 1);
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    assert_eq!(
        rows[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        2
    );
    // Full SQL and physical codecs: LIMIT 0 must never enter the production
    // embedding path (this nonconfigured offline profile cannot call a provider).
    let df = ctx
        .sql(&format!(
            "SELECT id FROM {source} WHERE id > 1 ORDER BY _distance LIMIT 0"
        ))
        .await
        .unwrap();
    let logical = df.into_optimized_plan().unwrap();
    let bytes = datafusion_proto::bytes::logical_plan_to_bytes_with_extension_codec(
        &logical,
        logical_codec().as_ref(),
    )
    .unwrap();
    let logical = datafusion_proto::bytes::logical_plan_from_bytes_with_extension_codec(
        &bytes,
        &ctx.task_ctx(),
        logical_codec().as_ref(),
    )
    .unwrap();
    let physical = ctx
        .execute_logical_plan(logical)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let bytes = datafusion_proto::bytes::physical_plan_to_bytes_with_extension_codec(
        physical,
        physical_codec().as_ref(),
    )
    .unwrap();
    let physical = datafusion_proto::bytes::physical_plan_from_bytes_with_extension_codec(
        &bytes,
        &ctx.task_ctx(),
        physical_codec().as_ref(),
    )
    .unwrap();
    assert_eq!(
        collect(physical, ctx.task_ctx())
            .await
            .unwrap()
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        0
    );
}

#[tokio::test]
async fn inline_ann_uses_native_index_and_rejects_invalid_inputs_without_inference() {
    let (_dir, catalog) = fixture().await;
    let ctx = context(&catalog).await;
    let provider = crate::FtsTable::create_vector(
        &catalog.table("points").await.unwrap(),
        "v".into(),
        "v_idx".into(),
        1,
        "l2".into(),
    )
    .unwrap();
    ctx.read_table(Arc::new(provider))
        .unwrap()
        .collect()
        .await
        .unwrap();
    let ctx = context(&catalog).await;
    let table = table_over_wire(&ctx, "SELECT * FROM vector_search_ann('points','v',embed('default','private query text'),2,'l2',1)").await;
    let count = Arc::new(AtomicUsize::new(0));
    assert_eq!(
        run(&ctx, table, vec![1., 0.], count.clone())
            .await
            .unwrap()
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        2
    );
    assert_eq!(count.load(Ordering::SeqCst), 1);
    let table = table_over_wire(&ctx, "SELECT * FROM vector_search_ann('points','v',embed('default','private query text'),2,'l2',1,'id = 2')").await;
    let batches = run(&ctx, table, vec![1., 0.], count.clone()).await.unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    assert_eq!(
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        2
    );
    assert_eq!(count.load(Ordering::SeqCst), 2);
    let table = table_over_wire(&ctx, "SELECT * FROM vector_search_ann('points','v',embed('default','private query text'),'l2',1) WHERE id=2 ORDER BY _distance LIMIT 2").await;
    assert!(table.is_sql_bounded_ann());
    assert_eq!(
        count.load(Ordering::SeqCst),
        2,
        "SQL binding must not infer"
    );
    let batches = run(&ctx, table, vec![1., 0.], count.clone()).await.unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    assert_eq!(
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        2
    );
    assert_eq!(count.load(Ordering::SeqCst), 3);
    for query in [
        "embed('other','x')",
        "embed('default',NULL)",
        "embed('default','')",
        "embed('default',id)",
    ] {
        let sql = format!("SELECT * FROM vector_search('points','v',{query},2)");
        assert!(ctx.sql(&sql).await.is_err(), "{sql}");
    }
    assert_eq!(count.load(Ordering::SeqCst), 3);
    // Legacy literal-vector payloads still decode without the new optional field.
    let literal = VectorTable::exact(
        &catalog.table("points").await.unwrap(),
        "v".into(),
        vec![1., 0.],
        1,
        "l2".into(),
    )
    .unwrap();
    let mut json = serde_json::to_value(literal).unwrap();
    json.as_object_mut().unwrap().remove("embedding");
    let old: VectorTable = serde_json::from_value(json).unwrap();
    old.validate().unwrap();
}
