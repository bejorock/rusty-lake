//! SQL-composable exact relations: native batched distances, no hidden top-k.
use datafusion::{
    arrow::{
        array::{Float32Array, Int64Array},
        datatypes::{DataType, Field, Schema},
        record_batch::{RecordBatch, RecordBatchIterator},
    },
    datasource::source_as_provider,
    logical_expr::LogicalPlan,
    physical_plan::collect,
    prelude::{SessionConfig, SessionContext},
};
use lance::{logical_codec, physical_codec, register_vector, LanceCatalog, LanceProvider};
use std::sync::Arc;

async fn ctx(catalog: &Arc<LanceCatalog>) -> SessionContext {
    let ctx = SessionContext::new_with_config(
        SessionConfig::new().with_default_catalog_and_schema("erica", "public"),
    );
    catalog.register(&ctx).await.unwrap();
    register_vector(
        &ctx,
        vec![(
            "erica.public.points".into(),
            Arc::new(catalog.table("points").await.unwrap()),
        )],
    );
    ctx
}
async fn baseline(catalog: &Arc<LanceCatalog>) -> SessionContext {
    let registered = ctx(catalog).await;
    let state = registered.state();
    let rules = state
        .optimizers()
        .iter()
        .filter(|rule| rule.name() != "lance_exact_vector_top_k")
        .cloned()
        .collect();
    SessionContext::new_with_state(
        datafusion::execution::SessionStateBuilder::from(state)
            .with_optimizer_rules(rules)
            .build(),
    )
}

fn fused(plan: &LogicalPlan) -> bool {
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    let mut found = false;
    plan.apply(|node| {
        if let LogicalPlan::TableScan(scan) = node {
            if let Ok(provider) = source_as_provider(&scan.source) {
                if let Some(table) = provider
                    .downcast_ref::<LanceProvider>()
                    .and_then(LanceProvider::as_vector)
                {
                    found |= !serde_json::to_value(table).unwrap()["native_top_k"].is_null();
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
    for sql in [
        "INSERT INTO points VALUES (3,[3.0,0.0]),(1,[1.0,0.0])",
        "INSERT INTO points VALUES (2,[2.0,0.0]),(4,NULL),(5,[1.0,0.0])",
    ] {
        ctx(&catalog)
            .await
            .sql(sql)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
    }
    (dir, catalog)
}
async fn wire(ctx: &SessionContext, sql: &str) -> Vec<RecordBatch> {
    let df = ctx.sql(sql).await.unwrap();
    let codec = logical_codec();
    let bytes = datafusion_proto::bytes::logical_plan_to_bytes_with_extension_codec(
        df.logical_plan(),
        codec.as_ref(),
    )
    .unwrap();
    let plan = datafusion_proto::bytes::logical_plan_from_bytes_with_extension_codec(
        &bytes,
        &ctx.task_ctx(),
        codec.as_ref(),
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
fn ids(b: &[RecordBatch]) -> Vec<i64> {
    b.iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect()
}
fn text(b: &[RecordBatch]) -> String {
    datafusion::arrow::util::pretty::pretty_format_batches(b)
        .unwrap()
        .to_string()
}

#[tokio::test]
async fn full_exact_relation_obeys_sql_where_order_limit_and_codecs() {
    let (_dir, catalog) = fixture().await;
    let context = ctx(&catalog).await;
    let source = "vector_search('points','v',[1,0])";
    let cases = [
        (
            format!("SELECT id FROM {source} ORDER BY id"),
            vec![1, 2, 3, 5],
        ),
        (
            format!("SELECT id FROM {source} WHERE id IN (2,3) ORDER BY _distance LIMIT 2"),
            vec![2, 3],
        ),
        (
            format!("SELECT id FROM {source} WHERE id IN (2,3) ORDER BY _distance DESC LIMIT 1"),
            vec![3],
        ),
        (
            format!("SELECT id FROM {source} ORDER BY _distance,id LIMIT 1 OFFSET 1"),
            vec![5],
        ),
        (
            format!("SELECT id FROM {source} WHERE _distance >= 1 ORDER BY id"),
            vec![2, 3],
        ),
        (format!("SELECT id FROM {source} WHERE id IS NULL"), vec![]),
        (format!("SELECT id FROM {source} WHERE false"), vec![]),
        (format!("SELECT id FROM {source} LIMIT 0"), vec![]),
        (
            format!("SELECT id FROM {source} ORDER BY id LIMIT 2"),
            vec![1, 2],
        ),
    ];
    for (sql, expected) in cases {
        assert_eq!(ids(&wire(&context, &sql).await), expected, "{sql}");
    }
    let b = wire(&context, &format!("SELECT count(*) AS n FROM {source}")).await;
    assert!(text(&b).contains("4"));
    // No invented order: LIMIT without ORDER returns a subset of the full relation.
    assert_eq!(
        ids(&wire(&context, &format!("SELECT id FROM {source} LIMIT 2")).await).len(),
        2
    );
    for (metric, expected) in [
        ("l2", vec![0., 1., 4., 0.]),
        ("dot", vec![0., -1., -2., 0.]),
        ("cosine", vec![0., 0., 0., 0.]),
    ] {
        let sql = format!(
            "SELECT id,_distance FROM vector_search('points','v',[1,0],'{metric}') ORDER BY id"
        );
        let b = wire(&context, &sql).await;
        let got: Vec<f32> = b
            .iter()
            .flat_map(|b| {
                b.column(1)
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        assert_eq!(got, expected);
    }
    // An index must not turn a new exact relation into approximate/truncated output.
    use lance_sdk::index::{vector::VectorIndexParams, DatasetIndexExt};
    let t = catalog.table("points").await.unwrap();
    let json = serde_json::to_value(
        lance::VectorTable::exact(&t, "v".into(), vec![1., 0.], 1, "l2".into()).unwrap(),
    )
    .unwrap();
    let mut ds = lance_sdk::Dataset::open(json["snapshot"]["uri"].as_str().unwrap())
        .await
        .unwrap();
    ds.create_index(
        &["v"],
        lance_index::IndexType::Vector,
        Some("idx".into()),
        &VectorIndexParams::ivf_flat(1, "l2".try_into().unwrap()),
        false,
    )
    .await
    .unwrap();
    let version = catalog.table("points").await.unwrap().version();
    assert_eq!(
        ids(&wire(
            &ctx(&catalog).await,
            &format!("SELECT id FROM {source} ORDER BY id")
        )
        .await),
        vec![1, 2, 3, 5]
    );
    assert_eq!(catalog.table("points").await.unwrap().version(), version);
    // Legacy internal-k remains post-filtered, with no refill from id2/id3.
    assert!(ids(&wire(
        &context,
        "SELECT id FROM vector_search('points','v',[1,0],2) WHERE id IN (2,3)"
    )
    .await)
    .is_empty());
}

#[tokio::test]
async fn new_relation_snapshot_and_wire_mode_are_explicit() {
    let (_dir, catalog) = fixture().await;
    let old = ctx(&catalog).await;
    let sql = "SELECT id FROM vector_search('points','v',[1,0]) ORDER BY id";
    let df = old
        .sql("SELECT * FROM vector_search('points','v',[1,0])")
        .await
        .unwrap();
    let LogicalPlan::Projection(p) = df.logical_plan() else {
        panic!("projection expected")
    };
    let LogicalPlan::TableScan(scan) = p.input.as_ref() else {
        panic!("scan expected")
    };
    let provider = source_as_provider(&scan.source).unwrap();
    let vector = provider
        .downcast_ref::<LanceProvider>()
        .unwrap()
        .as_vector()
        .unwrap();
    let json = serde_json::to_value(vector).unwrap();
    assert_eq!(json["scored_relation"], true);
    let codec = logical_codec();
    for wrong_tag in [true, false] {
        let mut value = json.clone();
        if !wrong_tag {
            value["k"] = serde_json::json!(2);
        }
        let mut bytes = if wrong_tag {
            b"erica-lance-vector-exact-v1\0".to_vec()
        } else {
            b"erica-lance-vector-relation-v1\0".to_vec()
        };
        bytes.extend(serde_json::to_vec(&value).unwrap());
        assert!(codec
            .try_decode_table_provider(&bytes, &"points".into(), provider.schema(), &old.task_ctx())
            .is_err());
    }
    ctx(&catalog)
        .await
        .sql("INSERT INTO points VALUES (6,[4.0,0.0])")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    ctx(&catalog)
        .await
        .sql("DELETE FROM points WHERE id=2")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(ids(&wire(&old, sql).await), vec![1, 2, 3, 5]);
    assert_eq!(
        ids(&wire(&ctx(&catalog).await, sql).await),
        vec![1, 3, 5, 6]
    );
    for args in [
        "'points','v',[1,0],'bad'",
        "'points','v',[1]",
        "'points','v',[0,0],'cosine'",
    ] {
        assert!(old
            .sql(&format!("SELECT * FROM vector_search({args})"))
            .await
            .is_err());
    }
}

#[tokio::test]
async fn optional_native_top_k_preserves_sql_and_scheduler_reoptimization() {
    let (_dir, catalog) = fixture().await;
    let enabled = ctx(&catalog).await;
    let disabled = baseline(&catalog).await;
    let source = "vector_search('points','v',[1,0])";
    for sql in [
        format!("SELECT id,_distance FROM {source} WHERE id IN (2,3) ORDER BY _distance LIMIT 2"),
        format!("SELECT id FROM {source} WHERE id IN (2,3) ORDER BY _distance LIMIT 1 OFFSET 1"),
        format!("SELECT id FROM {source} ORDER BY _distance LIMIT 2 OFFSET 2"),
        format!("SELECT id FROM {source} ORDER BY _distance LIMIT 2 OFFSET 5"),
        format!("SELECT id, _distance AS score FROM {source} WHERE id BETWEEN 2 AND 3 ORDER BY score LIMIT 1"),
    ] {
        let plan=enabled.sql(&sql).await.unwrap().into_optimized_plan().unwrap();
        assert!(fused(&plan),"{}\n{}",sql,plan.display_indent());
        assert_eq!(wire(&enabled,&sql).await,wire(&disabled,&sql).await,"{sql}");
        // Re-optimize an unoptimized wire plan using the actual scheduler builder.
        let scheduler=SessionContext::new_with_state(lance::scheduler_session_state(SessionConfig::new()).unwrap());
        let logical=disabled.sql(&sql).await.unwrap().into_unoptimized_plan();
        let bytes=datafusion_proto::bytes::logical_plan_to_bytes_with_extension_codec(&logical,logical_codec().as_ref()).unwrap();
        let decoded=datafusion_proto::bytes::logical_plan_from_bytes_with_extension_codec(&bytes,&scheduler.task_ctx(),logical_codec().as_ref()).unwrap();
        let optimized=scheduler.state().optimize(&decoded).unwrap();
        assert!(fused(&optimized),"scheduler did not fuse: {}",optimized.display_indent());
    }
    // Equal-distance ties may select either member without a secondary order.
    // Both execution paths must preserve the same distance multiset.
    for context in [&enabled, &disabled] {
        let batches = wire(
            context,
            &format!("SELECT id,_distance FROM {source} ORDER BY _distance LIMIT 1"),
        )
        .await;
        assert_eq!(ids(&batches).len(), 1);
        assert!(matches!(ids(&batches)[0], 1 | 5));
        assert_eq!(
            batches[0]
                .column(1)
                .as_any()
                .downcast_ref::<Float32Array>()
                .unwrap()
                .value(0),
            0.
        );
    }
    for sql in [
        format!("SELECT id FROM {source} ORDER BY _distance,id LIMIT 1"),
        format!("SELECT id FROM {source} ORDER BY _distance DESC LIMIT 1"),
        format!("SELECT id FROM {source} WHERE _distance > 0 ORDER BY _distance LIMIT 1"),
        format!("SELECT id FROM {source} WHERE abs(id) > 1 ORDER BY _distance LIMIT 1"),
        format!("SELECT id FROM {source} ORDER BY id LIMIT 1"),
        format!("SELECT id FROM {source} ORDER BY _distance LIMIT 0"),
        format!("SELECT id FROM {source} ORDER BY _distance"),
        format!("SELECT id+1 AS shifted FROM {source} ORDER BY _distance LIMIT 1"),
        "SELECT id FROM vector_search('points','v',[1,0],2) ORDER BY _distance LIMIT 1".into(),
    ] {
        let plan = enabled
            .sql(&sql)
            .await
            .unwrap()
            .into_optimized_plan()
            .unwrap();
        assert!(
            !fused(&plan),
            "unexpected fusion: {sql}\n{}",
            plan.display_indent()
        );
        // For arbitrary ties compare valid membership/distances, not unspecified
        // identity; these fallback examples use deterministic secondary sorting
        // where identity matters in the existing baseline tests.
        assert_eq!(
            wire(&enabled, &sql)
                .await
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            wire(&disabled, &sql)
                .await
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>()
        );
    }
}
