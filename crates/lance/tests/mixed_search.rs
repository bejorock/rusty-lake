//! Coordinated planning across independent bounded ANN branches, FTS and an
//! ordinary relation: each local bound keeps its own k/filter, outer
//! aggregate/postfilters stay outside it, and reanalysis rejects unbounded or
//! tampered candidate sources.
use datafusion::{
    arrow::{
        array::{Float32Array, Int64Array, StringArray},
        datatypes::{DataType, Field, Schema},
        record_batch::{RecordBatch, RecordBatchIterator},
    },
    common::tree_node::{Transformed, TreeNode, TreeNodeRecursion},
    datasource::source_as_provider,
    logical_expr::{Expr, LogicalPlan},
    physical_plan::collect,
    prelude::{SessionConfig, SessionContext},
};
use lance::{
    logical_codec, physical_codec, register_fts, register_vector, FtsTable, LanceCatalog,
    LanceProvider,
};
use std::sync::Arc;

async fn ctx(c: &Arc<LanceCatalog>) -> SessionContext {
    let ctx = SessionContext::new_with_config(
        SessionConfig::new().with_default_catalog_and_schema("erica", "public"),
    );
    c.register(&ctx).await.unwrap();
    register_vector(
        &ctx,
        vec![(
            "erica.public.points".into(),
            Arc::new(c.table("points").await.unwrap()),
        )],
    );
    register_fts(
        &ctx,
        vec![(
            "erica.public.docs".into(),
            Arc::new(c.table("docs").await.unwrap()),
        )],
    );
    ctx
}

// Optimized logical plan -> logical codec -> scheduler reanalysis -> physical
// codec, matching the frontend/scheduler boundary.
async fn wire(ctx: &SessionContext, sql: &str) -> Vec<RecordBatch> {
    let plan = ctx.sql(sql).await.unwrap().into_optimized_plan().unwrap();
    let codec = logical_codec();
    let bytes =
        datafusion_proto::bytes::logical_plan_to_bytes_with_extension_codec(&plan, codec.as_ref())
            .unwrap();
    let plan = datafusion_proto::bytes::logical_plan_from_bytes_with_extension_codec(
        &bytes,
        &ctx.task_ctx(),
        codec.as_ref(),
    )
    .unwrap();
    let scheduler = SessionContext::new_with_state(
        lance::scheduler_session_state(SessionConfig::new()).unwrap(),
    );
    let physical = scheduler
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

fn ids(b: &[RecordBatch]) -> Vec<i64> {
    b.iter()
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

// Each fused provider's (native k, decoded prefilter) in tree order.
fn native_bounds(plan: &LogicalPlan) -> Vec<(usize, String)> {
    let mut found = Vec::new();
    let task = SessionContext::new();
    plan.apply(|node| {
        if let LogicalPlan::TableScan(scan) = node {
            if let Ok(provider) = source_as_provider(&scan.source) {
                if let Some(table) = provider
                    .downcast_ref::<LanceProvider>()
                    .and_then(LanceProvider::as_vector)
                {
                    let value = serde_json::to_value(table).unwrap();
                    if let Some(k) = value["native_top_k"].as_u64() {
                        use datafusion_proto::bytes::Serializeable;
                        let bytes: Vec<u8> =
                            serde_json::from_value(value["prefilter"].clone()).unwrap();
                        let filter = Expr::from_bytes_with_ctx(&bytes, &task.task_ctx()).unwrap();
                        found.push((k as usize, filter.to_string()));
                    }
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    found
}

async fn fixture() -> (tempfile::TempDir, Arc<LanceCatalog>) {
    let dir = tempfile::tempdir().unwrap();
    let c = Arc::new(
        LanceCatalog::open(dir.path().to_str().unwrap())
            .await
            .unwrap(),
    );
    c.create_database("erica", true).await.unwrap();
    let vector_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "v",
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 2),
            true,
        ),
    ]));
    let text_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("body", DataType::Utf8, true),
    ]));
    let label_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("label", DataType::Utf8, true),
    ]));
    for (name, schema) in [
        ("points", vector_schema),
        ("docs", text_schema),
        ("labels", label_schema),
    ] {
        c.create_from_reader(
            name,
            RecordBatchIterator::new(std::iter::empty(), schema),
            Default::default(),
        )
        .await
        .unwrap();
    }
    for sql in [
        "INSERT INTO points VALUES (1,[1,0]),(2,[2,0])",
        "INSERT INTO points VALUES (3,[3,0]),(4,NULL),(5,[4,0])",
        "INSERT INTO docs VALUES (1,'rust database database'),(2,'rust engine')",
        "INSERT INTO docs VALUES (3,'rust'),(4,'cooking ramen'),(5,NULL)",
        "INSERT INTO labels VALUES (1,'one'),(2,'two')",
        "INSERT INTO labels VALUES (3,'three'),(4,'four'),(5,'five')",
    ] {
        ctx(&c)
            .await
            .sql(sql)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
    }
    let table = c.table("points").await.unwrap();
    ctx(&c)
        .await
        .read_table(Arc::new(
            FtsTable::create_vector(&table, "v".into(), "vectors".into(), 2, "l2".into()).unwrap(),
        ))
        .unwrap()
        .collect()
        .await
        .unwrap();
    let table = c.table("docs").await.unwrap();
    ctx(&c)
        .await
        .read_table(Arc::new(
            FtsTable::create(&table, "body".into(), "body_fts".into()).unwrap(),
        ))
        .unwrap()
        .collect()
        .await
        .unwrap();
    (dir, c)
}

#[tokio::test]
async fn two_bounded_ann_branches_keep_independent_k_and_filters() {
    let (_dir, c) = fixture().await;
    let context = ctx(&c).await;
    let sql = "SELECT a.id AS aid, b.id AS bid FROM \
        (SELECT id FROM vector_search_ann('points','v',[1,0],'l2',4) WHERE id>=2 ORDER BY _distance LIMIT 2) a JOIN \
        (SELECT id FROM vector_search_ann('points','v',[4,0],'l2',4) WHERE id<=4 ORDER BY _distance LIMIT 3) b \
        ON a.id=b.id ORDER BY a.id";
    let plan = context
        .sql(sql)
        .await
        .unwrap()
        .into_optimized_plan()
        .unwrap();
    let bounds = native_bounds(&plan);
    assert_eq!(bounds.len(), 2, "{}", plan.display_indent());
    assert_eq!(bounds.iter().map(|b| b.0).collect::<Vec<_>>(), [2, 3]);
    assert!(bounds[0].1.contains("id >= Int64(2)"), "{:?}", bounds);
    assert!(bounds[1].1.contains("id <= Int64(4)"), "{:?}", bounds);
    // Join identity proves each branch kept its own k and prefilter.
    assert_eq!(ids(&wire(&context, sql).await), [2, 3]);
}

#[tokio::test]
async fn bounded_ann_join_fts_and_ordinary_table_preserves_fts_scores() {
    let (_dir, c) = fixture().await;
    let context = ctx(&c).await;
    let baseline = wire(
        &context,
        "SELECT id,_score FROM fts_search('docs','body','rust') ORDER BY id",
    )
    .await;
    let fts_scores: Vec<(i64, u32)> = baseline
        .iter()
        .flat_map(|b| {
            let ids = b
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let scores = b
                .column_by_name("_score")
                .unwrap()
                .as_any()
                .downcast_ref::<Float32Array>()
                .unwrap();
            (0..b.num_rows())
                .map(|i| (ids.value(i), scores.value(i).to_bits()))
                .collect::<Vec<_>>()
        })
        .collect();
    let sql = "SELECT a.id, f._score, l.label FROM \
        (SELECT id FROM vector_search_ann('points','v',[1,0],'l2',4) WHERE id>=2 ORDER BY _distance LIMIT 2) a \
        JOIN fts_search('docs','body','rust') f ON a.id=f.id \
        JOIN labels l ON l.id=f.id ORDER BY a.id";
    let batches = wire(&context, sql).await;
    let joined: Vec<(i64, u32, String)> = batches
        .iter()
        .flat_map(|b| {
            let ids = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let scores = b.column(1).as_any().downcast_ref::<Float32Array>().unwrap();
            let labels = b.column(2).as_any().downcast_ref::<StringArray>().unwrap();
            (0..b.num_rows())
                .map(|i| {
                    (
                        ids.value(i),
                        scores.value(i).to_bits(),
                        labels.value(i).to_string(),
                    )
                })
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(
        joined,
        [
            (2, fts_scores[1].1, "two".to_string()),
            (3, fts_scores[2].1, "three".to_string())
        ]
    );
}

#[tokio::test]
async fn aggregate_and_postfilter_outside_a_bound_stay_outside() {
    let (_dir, c) = fixture().await;
    let context = ctx(&c).await;
    let source = "vector_search_ann('points','v',[1,0],'l2',4)";
    assert_eq!(
        ids(&wire(
            &context,
            &format!("SELECT count(*) FROM (SELECT id FROM {source} WHERE id>=2 ORDER BY _distance LIMIT 2) t")
        )
        .await),
        [2]
    );
    assert_eq!(
        ids(&wire(
            &context,
            &format!(
                "SELECT id FROM (SELECT id FROM {source} ORDER BY _distance LIMIT 2) t WHERE id=2"
            )
        )
        .await),
        [2]
    );
}

#[tokio::test]
async fn unbounded_ann_side_rejects_outer_limit_above_join() {
    let (_dir, c) = fixture().await;
    let context = ctx(&c).await;
    let sql = "SELECT a.id FROM vector_search_ann('points','v',[1,0],'l2',4) a JOIN \
        (SELECT id FROM vector_search_ann('points','v',[4,0],'l2',4) WHERE id<=4 ORDER BY _distance LIMIT 3) b \
        ON a.id=b.id ORDER BY a.id LIMIT 2";
    assert!(context
        .sql(sql)
        .await
        .and_then(|df| df.into_optimized_plan())
        .is_err());
}

#[tokio::test]
async fn scan_fetch_tamper_is_rejected_on_reanalysis() {
    let (_dir, c) = fixture().await;
    let context = ctx(&c).await;
    let plan = context
        .sql("SELECT id FROM vector_search_ann('points','v',[1,0],'l2',4) ORDER BY _distance LIMIT 2")
        .await
        .unwrap()
        .into_optimized_plan()
        .unwrap();
    let codec = logical_codec();
    let bytes =
        datafusion_proto::bytes::logical_plan_to_bytes_with_extension_codec(&plan, codec.as_ref())
            .unwrap();
    let plan = datafusion_proto::bytes::logical_plan_from_bytes_with_extension_codec(
        &bytes,
        &context.task_ctx(),
        codec.as_ref(),
    )
    .unwrap();
    let tampered = plan
        .transform_up(|p| {
            if let LogicalPlan::TableScan(mut scan) = p {
                scan.fetch = Some(1);
                return Ok(Transformed::yes(LogicalPlan::TableScan(scan)));
            }
            Ok(Transformed::no(p))
        })
        .unwrap()
        .data;
    let scheduler = SessionContext::new_with_state(
        lance::scheduler_session_state(SessionConfig::new()).unwrap(),
    );
    let error = scheduler.state().optimize(&tampered).unwrap_err();
    assert!(error.to_string().contains("SQL-bounded ANN"), "{error}");
}
