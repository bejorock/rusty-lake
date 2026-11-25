//! Source-free SQL isolates planning from Lance storage. Full wire roundtrips
//! reproduce the scheduler's configuration, including preferred sort-merge joins.
use datafusion::{
    arrow::{array::Int64Array, record_batch::RecordBatch},
    execution::{SessionState, SessionStateBuilder},
    prelude::{SessionConfig, SessionContext},
};
use datafusion_proto::{logical_plan::AsLogicalPlan, physical_plan::AsExecutionPlan};
use lance::{logical_codec, physical_codec, scheduler_session_state};

const LHS: &str = "(VALUES (1),(2),(2),(CAST(NULL AS BIGINT))) t(x)";

fn state(fixed: bool) -> SessionState {
    let mut config = SessionConfig::new().with_target_partitions(4);
    config.options_mut().optimizer.prefer_hash_join = false;
    let state = scheduler_session_state(config).unwrap();
    if fixed {
        return state;
    }
    let rules = state
        .optimizers()
        .iter()
        .filter(|r| r.name() != "distributable_null_aware_anti_join")
        .cloned()
        .collect();
    SessionStateBuilder::from(state)
        .with_optimizer_rules(rules)
        .build()
}

async fn query(sql: &str, fixed: bool) -> (Vec<Option<i64>>, String) {
    let ctx = SessionContext::new_with_state(state(fixed));
    let df = ctx.sql(sql).await.unwrap();
    let logical = ctx.state().optimize(df.logical_plan()).unwrap();
    let encoded = datafusion_proto::protobuf::LogicalPlanNode::try_from_logical_plan(
        &logical,
        logical_codec().as_ref(),
    )
    .unwrap();
    let decoded = encoded
        .try_into_logical_plan(&ctx.task_ctx(), logical_codec().as_ref())
        .unwrap();
    let physical = ctx.state().create_physical_plan(&decoded).await.unwrap();
    let display = datafusion::physical_plan::displayable(physical.as_ref())
        .indent(true)
        .to_string();
    let wire = datafusion_proto::protobuf::PhysicalPlanNode::try_from_physical_plan(
        physical,
        physical_codec().as_ref(),
    )
    .unwrap();
    let physical = wire
        .try_into_physical_plan(&ctx.task_ctx(), physical_codec().as_ref())
        .unwrap();
    let batches: Vec<RecordBatch> = datafusion::physical_plan::collect(physical, ctx.task_ctx())
        .await
        .unwrap();
    let rows = batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
        })
        .collect();
    (rows, display)
}

#[tokio::test]
async fn not_in_nulls_empty_duplicates_and_nested_scopes_over_wire() {
    let cases = [
        (
            "SELECT y FROM (VALUES (1),(CAST(NULL AS BIGINT))) s(y)",
            vec![],
        ),
        (
            "SELECT y FROM (VALUES (1),(1)) s(y)",
            vec![Some(2), Some(2)],
        ),
        ("SELECT y FROM (VALUES (CAST(NULL AS BIGINT))) s(y)", vec![]),
        (
            "SELECT y FROM (VALUES (1)) s(y) WHERE y<0",
            vec![Some(1), Some(2), Some(2), None],
        ),
    ];
    for (rhs, expected) in cases {
        let sql = format!("SELECT x FROM {LHS} WHERE x NOT IN ({rhs}) ORDER BY x NULLS LAST");
        let (actual, plan) = query(&sql, true).await;
        assert_eq!(actual, expected, "{sql}\n{plan}");
        assert!(!plan.contains("null_aware=true"), "{plan}");
    }
    let sql = format!("SELECT x FROM {LHS} WHERE x NOT IN (SELECT y FROM (VALUES (1),(CAST(NULL AS BIGINT))) s(y)) ORDER BY x NULLS LAST");
    assert_eq!(
        query(&sql, false).await.0,
        vec![Some(2), Some(2), None],
        "RED pinned planner counterexample changed"
    );
    for (left, right, expected) in [
        (
            "(VALUES ('1'),('2'),(CAST(NULL AS VARCHAR))) t(x)",
            "SELECT CAST(y AS BIGINT) FROM (VALUES(1)) s(y)",
            vec![Some(2)],
        ),
        (
            "(VALUES (1),(2),(CAST(NULL AS BIGINT))) t(x)",
            "SELECT TRY_CAST(y AS BIGINT) FROM (VALUES('bad'),('1')) s(y)",
            vec![],
        ),
    ] {
        let sql = format!(
            "SELECT CAST(x AS BIGINT) FROM {left} WHERE x NOT IN ({right}) ORDER BY 1 NULLS LAST"
        );
        assert_eq!(query(&sql, true).await.0, expected);
    }
    let nested = format!("SELECT x FROM (SELECT x FROM {LHS} WHERE x NOT IN (SELECT y FROM (VALUES(1)) s(y))) q ORDER BY x");
    assert_eq!(query(&nested, true).await.0, vec![Some(2), Some(2)]);
    let multiple = format!("SELECT x FROM {LHS} WHERE x NOT IN (SELECT y FROM (VALUES(1)) s(y)) AND x NOT IN (SELECT z FROM (VALUES(3)) u(z)) ORDER BY x");
    assert_eq!(query(&multiple, true).await.0, vec![Some(2), Some(2)]);
}

#[tokio::test]
async fn runtime_empty_rhs_and_unsafe_bounded_rhs() {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use std::sync::Arc;
    let ctx = SessionContext::new_with_state(state(true));
    let schema = Arc::new(Schema::new(vec![Field::new("y", DataType::Int64, true)]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(Int64Array::from(vec![Some(1), None]))],
    )
    .unwrap();
    ctx.register_batch("rhs", batch).unwrap();
    let df = ctx.sql(&format!("SELECT x FROM {LHS} WHERE x NOT IN (SELECT y FROM rhs WHERE y<0) ORDER BY x NULLS LAST")).await.unwrap();
    let batches = df.collect().await.unwrap();
    let values: Vec<_> = batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
        })
        .collect();
    assert_eq!(values, vec![Some(1), Some(2), Some(2), None]);
    let df = ctx
        .sql(&format!(
            "SELECT x FROM {LHS} WHERE x NOT IN (SELECT y FROM rhs LIMIT 1)"
        ))
        .await
        .unwrap();
    let error = ctx
        .state()
        .optimize(df.logical_plan())
        .unwrap_err()
        .to_string();
    assert!(error.contains("bounded NOT IN"), "{error}");
}
