use datafusion::{
    arrow::{
        array::Int64Array,
        datatypes::{DataType, Field, Schema},
        record_batch::{RecordBatch, RecordBatchIterator},
    },
    physical_plan::collect,
    prelude::{SessionConfig, SessionContext},
};
use lance::{logical_codec, physical_codec, register_vector, FtsTable, LanceCatalog};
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
    ctx
}
async fn wire(ctx: &SessionContext, sql: &str) -> datafusion::common::Result<Vec<RecordBatch>> {
    let df = ctx.sql(sql).await?;
    // Frontend may ship already optimized plans; scheduler re-analysis must
    // preserve the bound candidate source, not truncate it a second time.
    let plan = df.into_optimized_plan()?;
    let codec = logical_codec();
    let bytes =
        datafusion_proto::bytes::logical_plan_to_bytes_with_extension_codec(&plan, codec.as_ref())?;
    let plan = datafusion_proto::bytes::logical_plan_from_bytes_with_extension_codec(
        &bytes,
        &ctx.task_ctx(),
        codec.as_ref(),
    )?;
    let state = lance::scheduler_session_state(SessionConfig::new()).unwrap();
    let scheduler = SessionContext::new_with_state(state);
    let physical = scheduler
        .execute_logical_plan(plan)
        .await?
        .create_physical_plan()
        .await?;
    let codec = physical_codec();
    let bytes = datafusion_proto::bytes::physical_plan_to_bytes_with_extension_codec(
        physical,
        codec.as_ref(),
    )?;
    let plan = datafusion_proto::bytes::physical_plan_from_bytes_with_extension_codec(
        &bytes,
        &ctx.task_ctx(),
        codec.as_ref(),
    )?;
    collect(plan, ctx.task_ctx()).await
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
async fn fixture() -> (tempfile::TempDir, Arc<LanceCatalog>) {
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
    for sql in [
        "INSERT INTO points VALUES (1,[1,0]),(2,[2,0])",
        "INSERT INTO points VALUES (3,[3,0]),(4,NULL),(5,[4,0])",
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
    (dir, c)
}
#[tokio::test]
async fn sql_bounded_ann_filters_before_candidates_and_survives_both_codecs() {
    let (_dir, c) = fixture().await;
    let context = ctx(&c).await;
    let source = "vector_search_ann('points','v',[1,0],'l2',2)";
    assert_eq!(
        ids(&wire(
            &context,
            &format!("SELECT id FROM {source} WHERE id>=2 ORDER BY _distance LIMIT 2")
        )
        .await
        .unwrap()),
        [2, 3]
    );
    assert_eq!(
        ids(&wire(
            &context,
            &format!("SELECT id FROM {source} WHERE id>=2 ORDER BY _distance LIMIT 1 OFFSET 1")
        )
        .await
        .unwrap()),
        [3]
    );
    assert_eq!(
        ids(&wire(
            &context,
            &format!("SELECT id,_distance AS d FROM {source} WHERE id>=2 ORDER BY d LIMIT 1")
        )
        .await
        .unwrap()),
        [2]
    );
    assert!(wire(
        &context,
        &format!("SELECT id FROM {source} ORDER BY _distance LIMIT 0")
    )
    .await
    .unwrap()
    .iter()
    .all(|b| b.num_rows() == 0));
    assert_eq!(ids(&wire(&context,"SELECT id FROM vector_search_ann('points','v',[1,0],2,'l2',2) WHERE id>=2 ORDER BY _distance").await.unwrap()),[2]);
    assert_eq!(
        ids(&wire(
            &context,
            &format!("SELECT id FROM {source} WHERE id>=2 AND id<=5 ORDER BY _distance LIMIT 2")
        )
        .await
        .unwrap()),
        [2, 3]
    );
    let pinned = context
        .sql(&format!(
            "SELECT id FROM {source} ORDER BY _distance LIMIT 4"
        ))
        .await
        .unwrap();
    for sql in [
        "INSERT INTO points VALUES (6,[1.5,0])",
        "DELETE FROM points WHERE id=2",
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
    let fresh = ctx(&c).await;
    assert!(wire(
        &fresh,
        &format!("SELECT id FROM {source} ORDER BY _distance LIMIT 1 OFFSET 9999")
    )
    .await
    .unwrap()
    .is_empty());
    assert_eq!(
        ids(&wire(
            &fresh,
            &format!("SELECT id FROM {source} WHERE id>=2 ORDER BY _distance LIMIT 2")
        )
        .await
        .unwrap()),
        [6, 3]
    );
    assert_eq!(ids(&pinned.collect().await.unwrap()), [1, 2, 3, 5]);
    let version = c.table("points").await.unwrap().version();
    assert_eq!(
        ids(&wire(
            &fresh,
            &format!("SELECT id FROM {source} WHERE false ORDER BY _distance LIMIT 2")
        )
        .await
        .unwrap()),
        Vec::<i64>::new()
    );
    assert_eq!(c.table("points").await.unwrap().version(), version);
}
#[tokio::test]
async fn undefined_ann_queries_reject_before_execution_and_missing_index_never_falls_back() {
    let (_dir, c) = fixture().await;
    let context = ctx(&c).await;
    let source = "vector_search_ann('points','v',[1,0],'l2',2)";
    for sql in [
        format!("SELECT * FROM {source}"),
        format!("SELECT count(*) FROM {source}"),
        format!("SELECT id FROM {source} ORDER BY id LIMIT 2"),
        format!("SELECT id FROM {source} ORDER BY _distance DESC LIMIT 2"),
        format!("SELECT id FROM {source} ORDER BY _distance,id LIMIT 2"),
        format!("SELECT id FROM {source} WHERE _distance<2 ORDER BY _distance LIMIT 2"),
        format!("SELECT id FROM {source} WHERE abs(id)>1 ORDER BY _distance LIMIT 2"),
        format!("SELECT id+1 FROM {source} ORDER BY _distance LIMIT 2"),
        format!("SELECT id FROM {source} ORDER BY _distance LIMIT 10000 OFFSET 1"),
        format!(
            "SELECT a.id FROM {source} a JOIN points p ON a.id=p.id ORDER BY a._distance LIMIT 2"
        ),
    ] {
        assert!(
            context
                .sql(&sql)
                .await
                .and_then(|df| df.into_optimized_plan())
                .is_err(),
            "{sql}"
        );
    }
    let mismatch=wire(&context,"SELECT id FROM vector_search_ann('points','v',[1,0],'cosine',2) ORDER BY _distance LIMIT 2").await;
    assert!(mismatch
        .unwrap_err()
        .to_string()
        .contains("usable vector index"));
    context
        .read_table(Arc::new(
            FtsTable::drop_vector_index(&c.table("points").await.unwrap(), "vectors".into())
                .unwrap(),
        ))
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert!(wire(
        &ctx(&c).await,
        &format!("SELECT id FROM {source} ORDER BY _distance LIMIT 2")
    )
    .await
    .unwrap_err()
    .to_string()
    .contains("usable vector index"));
}
#[tokio::test]
async fn local_bounds_compose_through_subqueries_aggregates_and_joins() {
    let (_dir, c) = fixture().await;
    let context = ctx(&c).await;
    let source = "vector_search_ann('points','v',[1,0],'l2',2)";

    // A boundary inside a subquery is honored locally; the outer filter is a
    // genuine post-filter and must not be fused into the candidate source.
    assert_eq!(
        ids(&wire(
            &context,
            &format!(
                "SELECT id FROM (SELECT id FROM {source} ORDER BY _distance LIMIT 2) t WHERE id>=2"
            )
        )
        .await
        .unwrap()),
        [2]
    );
    // Aggregates above a bounded subquery only aggregate the bounded rows.
    assert_eq!(
        ids(&wire(
            &context,
            &format!("SELECT count(*) FROM (SELECT id FROM {source} ORDER BY _distance LIMIT 2) t")
        )
        .await
        .unwrap()),
        [2]
    );
    // A bounded ANN subquery keeps its own limit when joined; the join fan-out
    // and its outer sort do not widen or move the candidate bound.
    assert_eq!(
        ids(&wire(
            &context,
            &format!(
                "SELECT t.id FROM (SELECT id FROM {source} ORDER BY _distance LIMIT 2) t JOIN points p ON t.id=p.id ORDER BY t.id"
            )
        )
        .await
        .unwrap()),
        [1, 2]
    );
    // Nested boundaries are validated and fused independently: the inner bound
    // is 3, the outer bound is 2, and the outer filter only post-filters.
    assert_eq!(
        ids(&wire(
            &context,
            &format!(
                "SELECT id FROM (SELECT id,_distance FROM (SELECT id,_distance FROM {source} ORDER BY _distance LIMIT 3) x WHERE id>=2 ORDER BY _distance LIMIT 2) y"
            )
        )
        .await
        .unwrap()),
        [2, 3]
    );
}

#[tokio::test]
async fn union_branches_are_bounded_independently_and_bare_branches_fail_closed() {
    let (_dir, c) = fixture().await;
    let context = ctx(&c).await;
    let source = "vector_search_ann('points','v',[1,0],'l2',2)";
    assert_eq!(
        ids(&wire(
            &context,
            &format!(
                "SELECT id FROM (SELECT id FROM {source} ORDER BY _distance LIMIT 2) a UNION ALL SELECT id FROM (SELECT id FROM {source} WHERE id>=3 ORDER BY _distance LIMIT 1) b"
            )
        )
        .await
        .unwrap())
        .into_iter()
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>(),
        [1, 2, 3]
    );
    for sql in [
        // One unbounded branch poisons the union even though the other branch
        // and the explicit outer ORDER BY/LIMIT look valid.
        format!("SELECT id FROM (SELECT id FROM {source} ORDER BY _distance LIMIT 2) a UNION ALL SELECT id FROM (SELECT id FROM {source} ORDER BY _distance) b"),
        // An outer LIMIT above a union is never borrowed by a branch scan.
        format!("SELECT id FROM (SELECT id FROM {source} ORDER BY _distance) a UNION ALL SELECT id FROM points b ORDER BY id LIMIT 2"),
    ] {
        assert!(
            context
                .sql(&sql)
                .await
                .and_then(|df| df.into_optimized_plan())
                .is_err(),
            "{sql}"
        );
    }
}

#[tokio::test]
async fn outer_boundaries_never_bind_through_aliases_or_joins() {
    let (_dir, c) = fixture().await;
    let context = ctx(&c).await;
    let source = "vector_search_ann('points','v',[1,0],'l2',2)";
    for sql in [
        // The ORDER BY/LIMIT sits above the subquery alias, not in the ANN scope.
        format!("SELECT t.id FROM (SELECT id,_distance FROM {source}) t ORDER BY t._distance LIMIT 2"),
        // The ORDER BY/LIMIT sits above a join whose ANN input is bare.
        format!("SELECT a.id FROM (SELECT id,_distance FROM {source}) a JOIN points p ON a.id=p.id ORDER BY a._distance LIMIT 2"),
        // A cross-join to another relation cannot supply a candidate bound.
        format!("SELECT a.id FROM {source} a, points p WHERE a.id=p.id ORDER BY a._distance LIMIT 2"),
    ] {
        assert!(
            context
                .sql(&sql)
                .await
                .and_then(|df| df.into_optimized_plan())
                .is_err(),
            "{sql}"
        );
    }
}
