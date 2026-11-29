use datafusion::{physical_plan::collect, prelude::SessionContext};

#[tokio::test]
#[ignore = "requires explicitly started isolated matching scheduler/executor; no paid calls"]
async fn ballista_async_embedding_null_batch() {
    use ballista::extension::{SessionConfigExt, SessionContextExt};
    use datafusion::{execution::SessionStateBuilder, prelude::SessionConfig};
    let scheduler =
        std::env::var("ERICA_EMBEDDING_TEST_SCHEDULER").expect("isolated scheduler URL required");
    let config = SessionConfig::new_with_ballista()
        .with_ballista_logical_extension_codec(lance::logical_codec())
        .with_ballista_physical_extension_codec(lance::physical_codec());
    let state = SessionStateBuilder::new()
        .with_config(config)
        .with_default_features()
        .build();
    let ctx = SessionContext::remote_with_state(&scheduler, state)
        .await
        .unwrap();
    rusty_lake_embedding::register(&ctx).unwrap();
    for (sql, vector_column, rows) in [
        ("SELECT id, embed('default', CAST(NULL AS VARCHAR)) AS vector FROM (VALUES (1),(2),(3)) t(id)", 1, 3),
        ("SELECT embed('default', CAST(NULL AS VARCHAR)) AS vector FROM (VALUES (1),(2),(3)) t(id)", 0, 3),
        ("SELECT embed('default', CAST(NULL AS VARCHAR)) AS vector FROM (VALUES (1),(2),(3)) t(id) LIMIT 2", 0, 2),
    ] {
        let result = tokio::time::timeout(std::time::Duration::from_secs(45), async {
            ctx.sql(sql).await.unwrap().collect().await.unwrap()
        }).await.unwrap();
        assert_eq!(result.iter().map(|b| b.num_rows()).sum::<usize>(), rows);
        assert_eq!(result.iter().map(|b| b.column(vector_column).null_count()).sum::<usize>(), rows);
    }
}

/// Explicit opt-in only: first phase can charge for one two-text batch. The
/// second phase is run on a fresh worker with an intentionally invalid API key,
/// proving warm results do not depend on another successful provider request.
#[tokio::test]
#[ignore = "requires paid-call approval, isolated Ballista and PostgreSQL"]
async fn ballista_paid_embedding_and_cache() {
    use ballista::extension::{SessionConfigExt, SessionContextExt};
    use datafusion::arrow::array::{Array, FixedSizeListArray, Float32Array};
    use datafusion::{execution::SessionStateBuilder, prelude::SessionConfig};
    let scheduler = std::env::var("ERICA_EMBEDDING_TEST_SCHEDULER").unwrap();
    let evidence = std::env::var("ERICA_EMBEDDING_LIVE_EVIDENCE").unwrap();
    let phase = std::env::var("ERICA_EMBEDDING_LIVE_PHASE").unwrap();
    assert!(matches!(phase.as_str(), "first" | "cached"));
    let profile = rusty_lake_embedding::configured_profile().unwrap();
    assert_eq!(profile.model, "text-embedding-3-small");
    assert_eq!(profile.dimensions, 32);
    assert!(profile.scope.starts_with("test-paid-"));
    let config = SessionConfig::new_with_ballista()
        .with_ballista_logical_extension_codec(lance::logical_codec())
        .with_ballista_physical_extension_codec(lance::physical_codec());
    let state = SessionStateBuilder::new()
        .with_config(config)
        .with_default_features()
        .build();
    let ctx = SessionContext::remote_with_state(&scheduler, state)
        .await
        .unwrap();
    rusty_lake_embedding::register(&ctx).unwrap();
    let sql = "SELECT embed('default', body) AS vector FROM (VALUES ('A lake stores analytical data.'), ('A vector represents semantic meaning.'), ('A lake stores analytical data.'), (CAST(NULL AS VARCHAR))) t(body)";
    let batches = tokio::time::timeout(std::time::Duration::from_secs(90), async {
        ctx.sql(sql).await.unwrap().collect().await.unwrap()
    })
    .await
    .expect("do not automatically retry an ambiguous paid query");
    let mut vectors: Vec<Option<Vec<f32>>> = vec![];
    for batch in batches {
        let lists = batch
            .column(0)
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .unwrap();
        for row in 0..lists.len() {
            if lists.is_null(row) {
                vectors.push(None);
                continue;
            }
            let value = lists.value(row);
            let floats = value.as_any().downcast_ref::<Float32Array>().unwrap();
            assert_eq!(floats.len(), 32);
            assert_eq!(floats.null_count(), 0);
            assert!(floats.values().iter().all(|v| v.is_finite()));
            vectors.push(Some(floats.values().to_vec()));
        }
    }
    assert_eq!(vectors.len(), 4);
    assert_eq!(vectors[0], vectors[2]);
    assert_ne!(vectors[0], vectors[1]);
    assert_eq!(vectors[3], None);
    let encoded = serde_json::to_vec(&vectors).unwrap();
    if phase == "first" {
        assert!(
            !std::path::Path::new(&evidence).exists(),
            "refuse to overwrite paid-call evidence"
        );
        std::fs::write(evidence, encoded).unwrap();
    } else {
        let expected: Vec<Option<Vec<f32>>> =
            serde_json::from_slice(&std::fs::read(evidence).unwrap()).unwrap();
        assert_eq!(vectors, expected);
    }
}

#[tokio::test]
async fn embedding_logical_and_async_physical_codecs_roundtrip() {
    let ctx = SessionContext::new();
    rusty_lake_embedding::register(&ctx).unwrap();
    let df = ctx
        .sql("SELECT id, embed('default', CAST(NULL AS VARCHAR)) AS vector FROM (VALUES (1),(2)) t(id)")
        .await
        .unwrap();
    let bytes = datafusion_proto::bytes::logical_plan_to_bytes_with_extension_codec(
        df.logical_plan(),
        lance::logical_codec().as_ref(),
    )
    .unwrap();
    let logical = datafusion_proto::bytes::logical_plan_from_bytes_with_extension_codec(
        &bytes,
        &ctx.task_ctx(),
        lance::logical_codec().as_ref(),
    )
    .unwrap();
    let physical = ctx
        .execute_logical_plan(logical)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let encoded = datafusion_proto::bytes::physical_plan_to_bytes_with_extension_codec(
        physical,
        lance::physical_codec().as_ref(),
    )
    .unwrap();
    let decoded = datafusion_proto::bytes::physical_plan_from_bytes_with_extension_codec(
        &encoded,
        &ctx.task_ctx(),
        lance::physical_codec().as_ref(),
    )
    .unwrap();
    let result = collect(decoded, ctx.task_ctx()).await.unwrap();
    assert_eq!(result.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
    assert_eq!(
        result
            .iter()
            .map(|b| b.column(1).null_count())
            .sum::<usize>(),
        2
    );
    assert!(ctx.sql("SELECT embed('unknown', 'hi')").await.is_err());
}

#[tokio::test]
async fn embedding_subquery_aggregate_preserves_profile_and_schema() {
    let ctx =
        SessionContext::new_with_state(lance::scheduler_session_state(Default::default()).unwrap());
    rusty_lake_embedding::register(&ctx).unwrap();
    for (sql, expected_rows) in [
        ("SELECT COUNT(*) AS rows_returned, COUNT(vector) AS non_null_vectors FROM (SELECT embed('default', CAST(NULL AS VARCHAR)) AS vector FROM (VALUES (1),(2),(3)) t(id)) q", 3),
        ("SELECT COUNT(*) AS rows_returned, COUNT(vector) AS non_null_vectors FROM (SELECT embed('default', CAST(NULL AS VARCHAR)) AS vector FROM (VALUES (1),(2),(3)) t(id) LIMIT 2) q", 2),
        ("SELECT COUNT(*) AS rows_returned, COUNT(vector) AS non_null_vectors FROM (SELECT embed('default', CAST(NULL AS VARCHAR)) AS vector FROM (VALUES (1),(2),(3)) t(id)) q WHERE vector IS NOT NULL", 0),
        ("SELECT COUNT(*) AS rows_returned, COUNT(vector) AS non_null_vectors FROM (SELECT embed('default', CAST(NULL AS VARCHAR)) AS vector FROM (VALUES (1),(2),(3)) t(id)) q WHERE vector IS NULL", 3),
    ] {
    let df = ctx.sql(sql).await.unwrap();
    let bytes = datafusion_proto::bytes::logical_plan_to_bytes_with_extension_codec(
        df.logical_plan(),
        lance::logical_codec().as_ref(),
    )
    .unwrap();
    let logical = datafusion_proto::bytes::logical_plan_from_bytes_with_extension_codec(
        &bytes,
        &ctx.task_ctx(),
        lance::logical_codec().as_ref(),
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
        lance::physical_codec().as_ref(),
    )
    .unwrap();
    let decoded = datafusion_proto::bytes::physical_plan_from_bytes_with_extension_codec(
        &bytes,
        &ctx.task_ctx(),
        lance::physical_codec().as_ref(),
    )
    .unwrap();
    let batches = collect(decoded, ctx.task_ctx()).await.unwrap();
    use datafusion::arrow::array::Int64Array;
    assert_eq!(batches.len(), 1);
    assert_eq!(
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        expected_rows
    );
    assert_eq!(
        batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        0
    );
    }
}

#[tokio::test]
async fn embedding_only_query_preserves_memory_row_count_over_physical_wire() {
    let ctx =
        SessionContext::new_with_state(lance::scheduler_session_state(Default::default()).unwrap());
    rusty_lake_embedding::register(&ctx).unwrap();
    for (sql, rows) in [
        ("SELECT embed('default', CAST(NULL AS VARCHAR)) AS vector FROM (VALUES (1),(2),(3)) t(id)", 3),
        ("SELECT embed('default', CAST(NULL AS VARCHAR)) AS vector FROM (VALUES (1),(2),(3)) t(id) LIMIT 2", 2),
        ("SELECT embed('default', CAST(NULL AS VARCHAR)) AS vector FROM (VALUES (1),(2),(3)) t(id) LIMIT 0", 0),
        ("SELECT embed('default', CAST(NULL AS VARCHAR)) AS vector", 1),
    ] {
        let df = ctx.sql(sql).await.unwrap();
        let logical_bytes = datafusion_proto::bytes::logical_plan_to_bytes_with_extension_codec(
            df.logical_plan(), lance::logical_codec().as_ref(),
        ).unwrap();
        let logical = datafusion_proto::bytes::logical_plan_from_bytes_with_extension_codec(
            &logical_bytes, &ctx.task_ctx(), lance::logical_codec().as_ref(),
        ).unwrap();
        let physical = ctx.execute_logical_plan(logical).await.unwrap().create_physical_plan().await.unwrap();
        let encoded = datafusion_proto::bytes::physical_plan_to_bytes_with_extension_codec(
            physical, lance::physical_codec().as_ref(),
        ).unwrap();
        let decoded = datafusion_proto::bytes::physical_plan_from_bytes_with_extension_codec(
            &encoded, &ctx.task_ctx(), lance::physical_codec().as_ref(),
        ).unwrap();
        let result = collect(decoded, ctx.task_ctx()).await.unwrap();
        assert_eq!(result.iter().map(|b| b.num_rows()).sum::<usize>(), rows);
        assert!(result.iter().all(|b| b.num_columns() == 1 && b.column(0).null_count() == b.num_rows()));
    }
}
