use datafusion::{
    arrow::{
        array::UInt64Array,
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatchIterator,
    },
    execution::TaskContext,
    physical_plan::{collect, ExecutionPlan},
    prelude::{SessionConfig, SessionContext},
};
use lance::{physical_codec, LanceCatalog};
use std::sync::Arc;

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
        Field::new("label", DataType::Utf8, true),
    ]));
    catalog
        .create_from_reader(
            "numbers",
            RecordBatchIterator::new(std::iter::empty(), schema),
            Default::default(),
        )
        .await
        .unwrap();
    (dir, catalog)
}
async fn session(catalog: &Arc<LanceCatalog>) -> SessionContext {
    let ctx = SessionContext::new_with_config(
        SessionConfig::new().with_default_catalog_and_schema("erica", "public"),
    );
    catalog.register(&ctx).await.unwrap();
    ctx
}
async fn plan(catalog: &Arc<LanceCatalog>, sql: &str) -> Arc<dyn ExecutionPlan> {
    session(catalog)
        .await
        .sql(sql)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap()
}
async fn execute(plan: Arc<dyn ExecutionPlan>) -> datafusion::common::Result<u64> {
    let batches = collect(plan, Arc::new(TaskContext::default())).await?;
    Ok(batches
        .iter()
        .map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .values()
                .iter()
                .sum::<u64>()
        })
        .sum())
}
fn roundtrip(plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    if plan.name() != "LanceMutation" {
        let children = plan
            .children()
            .into_iter()
            .map(|child| roundtrip(child.clone()))
            .collect();
        return plan.with_new_children(children).unwrap();
    }
    let codec = physical_codec();
    let children = plan.children().into_iter().cloned().collect::<Vec<_>>();
    let mut bytes = vec![];
    codec.try_encode(plan, &mut bytes).unwrap();
    codec
        .try_decode(&bytes, &children, &TaskContext::default())
        .unwrap()
}

#[tokio::test]
async fn append_values_select_delete_nulls_and_replay() {
    let (_dir, catalog) = fixture().await;
    let insert = roundtrip(
        plan(
            &catalog,
            "INSERT INTO numbers VALUES (1,'a'),(2,NULL),(3,'b')",
        )
        .await,
    );
    assert_eq!(execute(insert.clone()).await.unwrap(), 3);
    let retry = insert.clone();
    assert_eq!(
        execute(insert).await.unwrap(),
        3,
        "retry returns stored count, not a second append"
    );
    assert_eq!(catalog.table("numbers").await.unwrap().version(), 2);
    let insert = plan(
        &catalog,
        "INSERT INTO numbers (label,id) SELECT label,id+10 FROM numbers WHERE id < 3",
    )
    .await;
    assert_eq!(execute(insert).await.unwrap(), 2);
    assert_eq!(
        execute(retry).await.unwrap(),
        3,
        "replay also works after subsequent commits"
    );
    let delete = roundtrip(
        plan(
            &catalog,
            "DELETE FROM numbers WHERE label IS NULL OR id = 3",
        )
        .await,
    );
    assert_eq!(execute(delete.clone()).await.unwrap(), 3);
    assert_eq!(execute(delete).await.unwrap(), 3);
    assert_eq!(
        execute(plan(&catalog, "DELETE FROM numbers WHERE id < 0").await)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        execute(
            plan(
                &catalog,
                "INSERT INTO numbers SELECT * FROM numbers WHERE id < 0"
            )
            .await
        )
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        execute(plan(&catalog, "DELETE FROM numbers").await)
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        execute(plan(&catalog, "INSERT INTO numbers (id) VALUES (42)").await)
            .await
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn lost_worker_result_replays_the_same_serialized_operation_not_new_sql() {
    let (_dir, catalog) = fixture().await;
    for (sql, expected, remaining) in [
        ("INSERT INTO numbers VALUES (1,'a'),(2,'b')", 2, 2),
        ("DELETE FROM numbers WHERE id = 1", 1, 1),
    ] {
        let operation = plan(&catalog, sql).await;
        // The worker finished, but pretend its result was lost in transport.
        execute(roundtrip(operation.clone())).await.unwrap();
        let committed_version = catalog.table("numbers").await.unwrap().version();
        // Reconstruct the *same* serialized operation, retaining its identity.
        // Submitting SQL anew is deliberately not covered by this guarantee.
        assert_eq!(execute(roundtrip(operation)).await.unwrap(), expected);
        assert_eq!(
            catalog.table("numbers").await.unwrap().version(),
            committed_version
        );
        let batches = session(&catalog)
            .await
            .sql("SELECT * FROM numbers")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            batches.iter().map(|b| b.num_rows()).sum::<usize>(),
            remaining
        );
    }
}

#[tokio::test]
async fn concurrent_plans_fail_without_overwrite_and_old_snapshots_survive() {
    let (_dir, catalog) = fixture().await;
    // Same provider reused for different commands must not reuse mutation IDs.
    let ctx = session(&catalog).await;
    let a = ctx
        .sql("INSERT INTO numbers VALUES (1,'a')")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let b = ctx
        .sql("INSERT INTO numbers VALUES (2,'b')")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let results = tokio::join!(execute(a), execute(b));
    assert_ne!(
        results.0.is_ok(),
        results.1.is_ok(),
        "only one mutation owns the next version"
    );
    let pinned = session(&catalog)
        .await
        .sql("SELECT * FROM numbers")
        .await
        .unwrap();
    assert_eq!(
        execute(plan(&catalog, "DELETE FROM numbers").await)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        pinned
            .collect()
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum::<usize>(),
        1
    );
    assert_eq!(
        session(&catalog)
            .await
            .sql("SELECT * FROM numbers")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum::<usize>(),
        0
    );
    let bad = session(&catalog)
        .await
        .sql("INSERT INTO numbers VALUES (NULL,'x')")
        .await
        .unwrap();
    assert!(
        bad.collect().await.is_err(),
        "NULL in a non-nullable column must fail before commit"
    );
}
