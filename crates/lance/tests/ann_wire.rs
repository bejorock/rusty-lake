//! A bound descriptor does not waive scheduler-side query-shape validation.
use datafusion::{
    arrow::{
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatchIterator,
    },
    common::tree_node::{Transformed, TreeNode},
    logical_expr::{Filter, LogicalPlan},
    prelude::{col, SessionConfig, SessionContext},
};
use lance::{logical_codec, register_vector, LanceCatalog};
use std::sync::Arc;
#[tokio::test]
async fn bound_wire_plans_cannot_discard_sort_or_expand_limit() {
    let dir = tempfile::tempdir().unwrap();
    let c = Arc::new(
        LanceCatalog::open(dir.path().to_str().unwrap())
            .await
            .unwrap(),
    );
    c.create_database("erica", true).await.unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "v",
        DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 2),
        true,
    )]));
    c.create_from_reader(
        "points",
        RecordBatchIterator::new(std::iter::empty(), schema),
        Default::default(),
    )
    .await
    .unwrap();
    let ctx = SessionContext::new();
    register_vector(
        &ctx,
        vec![(
            "erica.public.points".into(),
            Arc::new(c.table("points").await.unwrap()),
        )],
    );
    let plan = ctx
        .sql(
            "SELECT * FROM vector_search_ann('points','v',[1,0],'l2',1) ORDER BY _distance LIMIT 2",
        )
        .await
        .unwrap()
        .into_optimized_plan()
        .unwrap();
    let codec = logical_codec();
    let bytes =
        datafusion_proto::bytes::logical_plan_to_bytes_with_extension_codec(&plan, codec.as_ref())
            .unwrap();
    let decoded = datafusion_proto::bytes::logical_plan_from_bytes_with_extension_codec(
        &bytes,
        &ctx.task_ctx(),
        codec.as_ref(),
    )
    .unwrap();
    let mut scan = None;
    decoded
        .apply(|p| {
            if matches!(p, LogicalPlan::TableScan(_)) {
                scan = Some(p.clone());
            }
            Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
        })
        .unwrap();
    let scheduler = SessionContext::new_with_state(
        lance::scheduler_session_state(SessionConfig::new()).unwrap(),
    );
    assert!(scheduler.state().optimize(&decoded).is_ok());
    assert!(
        scheduler.state().optimize(&scan.unwrap()).is_err(),
        "truncated bare provider must not pass as an enumerable relation"
    );
    for descending in [true, false] {
        let changed = decoded
            .clone()
            .transform_up(|p| {
                if let LogicalPlan::Sort(mut s) = p {
                    if descending {
                        s.expr[0].asc = false;
                    } else {
                        s.fetch = Some(3);
                    }
                    Ok(Transformed::yes(LogicalPlan::Sort(s)))
                } else {
                    Ok(Transformed::no(p))
                }
            })
            .unwrap()
            .data;
        assert!(scheduler.state().optimize(&changed).is_err());
    }
    // Mode/tag disagreement is rejected even when JSON itself is valid.
    let mut bytes = Vec::new();
    let mut provider = None;
    decoded
        .apply(|p| {
            if let LogicalPlan::TableScan(s) = p {
                provider = Some(datafusion::datasource::source_as_provider(&s.source)?);
            }
            Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
        })
        .unwrap();
    let provider = provider.unwrap();
    codec
        .try_encode_table_provider(&"search".into(), provider.clone(), &mut bytes)
        .unwrap();
    let payload = bytes.split(|b| *b == 0).nth(1).unwrap();
    let mut wrong = b"erica-lance-vector-exact-v1\0".to_vec();
    wrong.extend_from_slice(payload);
    assert!(codec
        .try_decode_table_provider(&wrong, &"search".into(), provider.schema(), &ctx.task_ctx())
        .is_err());
}

fn roundtrip(ctx: &SessionContext, plan: &LogicalPlan) -> LogicalPlan {
    let codec = logical_codec();
    let bytes =
        datafusion_proto::bytes::logical_plan_to_bytes_with_extension_codec(plan, codec.as_ref())
            .unwrap();
    datafusion_proto::bytes::logical_plan_from_bytes_with_extension_codec(
        &bytes,
        &ctx.task_ctx(),
        codec.as_ref(),
    )
    .unwrap()
}

/// Scheduler re-analysis must validate every bound against the candidate source
/// that was actually fused: the local boundary cannot be dropped, widened, or
/// bypassed by injecting a prefilter, and the fused provider cannot be swapped
/// for one that filtered different rows.
#[tokio::test]
async fn reanalysis_rejects_unfused_prefilters_and_swapped_candidate_sources() {
    let dir = tempfile::tempdir().unwrap();
    let c = Arc::new(
        LanceCatalog::open(dir.path().to_str().unwrap())
            .await
            .unwrap(),
    );
    c.create_database("erica", true).await.unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "v",
        DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 2),
        true,
    )]));
    c.create_from_reader(
        "points",
        RecordBatchIterator::new(std::iter::empty(), schema),
        Default::default(),
    )
    .await
    .unwrap();
    let ctx = SessionContext::new();
    register_vector(
        &ctx,
        vec![(
            "erica.public.points".into(),
            Arc::new(c.table("points").await.unwrap()),
        )],
    );
    let source = "vector_search_ann('points','v',[1,0],'l2',2)";
    let bounded = roundtrip(
        &ctx,
        &ctx.sql(&format!(
            "SELECT * FROM {source} ORDER BY _distance LIMIT 2"
        ))
        .await
        .unwrap()
        .into_optimized_plan()
        .unwrap(),
    );
    let scheduler = SessionContext::new_with_state(
        lance::scheduler_session_state(SessionConfig::new()).unwrap(),
    );
    assert!(scheduler.state().optimize(&bounded).is_ok());

    // A prefilter injected below the boundary was never fused into the candidate
    // source, so honoring it would silently truncate the top-k result.
    let injected = bounded
        .clone()
        .transform_up(|p| {
            if let LogicalPlan::Sort(mut sort) = p.clone() {
                if matches!(sort.input.as_ref(), LogicalPlan::TableScan(_)) {
                    let predicate = col("v").is_not_null();
                    sort.input = Arc::new(LogicalPlan::Filter(Filter::try_new(
                        predicate,
                        sort.input.clone(),
                    )?));
                    return Ok(Transformed::yes(LogicalPlan::Sort(sort)));
                }
            }
            Ok(Transformed::no(p))
        })
        .unwrap()
        .data;
    assert!(scheduler.state().optimize(&injected).is_err());

    // Swapping in a provider fused with a different predicate breaks the proof
    // that the candidate set already covers the plan's own filter.
    let filtered = ctx
        .sql(&format!(
            "SELECT * FROM {source} WHERE v IS NOT NULL ORDER BY _distance LIMIT 2"
        ))
        .await
        .unwrap()
        .into_optimized_plan()
        .unwrap();
    let filtered = roundtrip(&ctx, &filtered);
    let mut replacement = None;
    filtered
        .apply(|p| {
            if let LogicalPlan::TableScan(s) = p {
                replacement = Some(s.source.clone());
            }
            Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
        })
        .unwrap();
    let replacement = replacement.unwrap();
    let swapped = bounded
        .clone()
        .transform_up(|p| {
            if let LogicalPlan::TableScan(mut s) = p {
                s.source = replacement.clone();
                return Ok(Transformed::yes(LogicalPlan::TableScan(s)));
            }
            Ok(Transformed::no(p))
        })
        .unwrap()
        .data;
    assert!(scheduler.state().optimize(&swapped).is_err());

    // Dropping or unbounding the local sort removes the only legal boundary.
    for no_bound in [false, true] {
        let changed = bounded
            .clone()
            .transform_up(|p| {
                if let LogicalPlan::Sort(mut s) = p {
                    if no_bound {
                        s.fetch = None;
                        return Ok(Transformed::yes(LogicalPlan::Sort(s)));
                    }
                    return Ok(Transformed::yes(s.input.as_ref().clone()));
                }
                Ok(Transformed::no(p))
            })
            .unwrap()
            .data;
        assert!(scheduler.state().optimize(&changed).is_err());
    }

    // Narrowing the outer limit stays safe: the candidate source is untouched
    // and the extra fetch only truncates the already bounded result.
    let narrowed = bounded
        .clone()
        .transform_up(|p| {
            if let LogicalPlan::Sort(mut s) = p {
                s.fetch = Some(1);
                return Ok(Transformed::yes(LogicalPlan::Sort(s)));
            }
            Ok(Transformed::no(p))
        })
        .unwrap()
        .data;
    assert!(scheduler.state().optimize(&narrowed).is_ok());
}

#[tokio::test]
async fn simplified_predicates_survive_scheduler_reanalysis() {
    let dir = tempfile::tempdir().unwrap();
    let c = Arc::new(
        LanceCatalog::open(dir.path().to_str().unwrap())
            .await
            .unwrap(),
    );
    c.create_database("erica", true).await.unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "v",
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 2),
            true,
        ),
    ]));
    c.create_from_reader(
        "points",
        RecordBatchIterator::new(std::iter::empty(), schema),
        Default::default(),
    )
    .await
    .unwrap();
    let ctx = SessionContext::new();
    register_vector(
        &ctx,
        vec![(
            "erica.public.points".into(),
            Arc::new(c.table("points").await.unwrap()),
        )],
    );
    let source = "vector_search_ann('points','v',[1,0],'l2',2)";
    let plan = ctx
        .sql(&format!(
            "SELECT * FROM {source} WHERE id>=1+1 ORDER BY _distance LIMIT 2"
        ))
        .await
        .unwrap()
        .into_optimized_plan()
        .unwrap();
    let decoded = roundtrip(&ctx, &plan);
    let scheduler = SessionContext::new_with_state(
        lance::scheduler_session_state(SessionConfig::new()).unwrap(),
    );
    assert!(scheduler.state().optimize(&decoded).is_ok());
    // The source and sort swapped around a LIMIT do not form a nearest-k boundary.
    let reversed = decoded
        .clone()
        .transform_up(|node| {
            if let LogicalPlan::Sort(mut sort) = node.clone() {
                sort.fetch = None;
                sort.input = Arc::new(LogicalPlan::Limit(datafusion::logical_expr::Limit {
                    skip: None,
                    fetch: Some(Box::new(datafusion::logical_expr::lit(2i64))),
                    input: sort.input.clone(),
                }));
                return Ok(Transformed::yes(LogicalPlan::Sort(sort)));
            }
            Ok(Transformed::no(node))
        })
        .unwrap()
        .data;
    assert!(scheduler.state().optimize(&reversed).is_err());
}
