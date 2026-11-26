use datafusion::{
    arrow::{
        array::{Float32Array, Int64Array, UInt64Array},
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatchIterator,
    },
    execution::TaskContext,
    physical_plan::{collect, ExecutionPlan},
    prelude::{SessionConfig, SessionContext},
};
use lance::{logical_codec, physical_codec, register_fts, FtsTable, LanceCatalog};
use std::sync::Arc;
async fn context(catalog: &Arc<LanceCatalog>) -> SessionContext {
    let ctx = SessionContext::new_with_config(
        SessionConfig::new().with_default_catalog_and_schema("erica", "public"),
    );
    catalog.register(&ctx).await.unwrap();
    register_fts(
        &ctx,
        vec![(
            "erica.public.docs".into(),
            Arc::new(catalog.table("docs").await.unwrap()),
        )],
    );
    ctx
}
async fn run(catalog: &Arc<LanceCatalog>, sql: &str) {
    context(catalog)
        .await
        .sql(sql)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
}
async fn operation(ctx: &SessionContext, provider: FtsTable) -> datafusion::common::Result<()> {
    let mut bytes = vec![];
    let provider: Arc<dyn datafusion::catalog::TableProvider> = Arc::new(provider);
    let codec = logical_codec();
    let reference = datafusion::common::TableReference::bare("operation");
    codec.try_encode_table_provider(&reference, provider.clone(), &mut bytes)?;
    let provider = codec.try_decode_table_provider(
        &bytes,
        &reference,
        provider.schema(),
        &TaskContext::default(),
    )?;
    let plan = ctx.read_table(provider)?.create_physical_plan().await?;
    collect(roundtrip(plan), ctx.task_ctx()).await?;
    Ok(())
}
fn roundtrip(plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    if plan.name() != "LanceFts" {
        let children = plan
            .children()
            .iter()
            .map(|c| roundtrip((*c).clone()))
            .collect();
        return plan.with_new_children(children).unwrap();
    }
    let mut bytes = vec![];
    physical_codec().try_encode(plan, &mut bytes).unwrap();
    physical_codec()
        .try_decode(&bytes, &[], &TaskContext::default())
        .unwrap()
}
async fn coverage(catalog: &Arc<LanceCatalog>, expected: [u64; 4]) {
    let table_version = catalog.table("docs").await.unwrap().version();
    let ctx = context(catalog).await;
    let plan = ctx.sql("SELECT table_version,indexed_rows,unindexed_rows,indexed_fragments,unindexed_fragments FROM fts_indexes('docs')")
        .await.unwrap().into_unoptimized_plan();
    let bytes = datafusion_proto::bytes::logical_plan_to_bytes_with_extension_codec(
        &plan,
        logical_codec().as_ref(),
    )
    .unwrap();
    let plan = datafusion_proto::bytes::logical_plan_from_bytes_with_extension_codec(
        &bytes,
        &ctx.task_ctx(),
        logical_codec().as_ref(),
    )
    .unwrap();
    let batches = ctx
        .execute_logical_plan(plan)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
    let batch = batches.iter().find(|b| b.num_rows() == 1).unwrap();
    for (i, value) in std::iter::once(table_version).chain(expected).enumerate() {
        assert_eq!(
            batch
                .column(i)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .value(0),
            value
        );
    }
}
#[tokio::test]
async fn native_index_lifecycle_search_snapshot_and_codec() {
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
    ]));
    catalog
        .create_from_reader(
            "docs",
            RecordBatchIterator::new(std::iter::empty(), schema),
            Default::default(),
        )
        .await
        .unwrap();
    run(
        &catalog,
        "INSERT INTO docs VALUES (1,'rust database database'),(2,'rust engine')",
    )
    .await;
    run(
        &catalog,
        "INSERT INTO docs VALUES (3,'cooking ramen'),(4,NULL)",
    )
    .await;
    assert_eq!(catalog.table("docs").await.unwrap().fragment_count(), 2);
    let table = catalog.table("docs").await.unwrap();
    let ctx = context(&catalog).await;
    operation(
        &ctx,
        FtsTable::create(&table, "body".into(), "body_fts".into()).unwrap(),
    )
    .await
    .unwrap();
    assert!(operation(
        &ctx,
        FtsTable::create(&table, "body".into(), "stale".into()).unwrap()
    )
    .await
    .is_err());
    let ctx = context(&catalog).await;
    let listed = ctx
        .sql("SELECT * FROM fts_indexes('docs')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(listed.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
    coverage(&catalog, [4, 0, 2, 0]).await;
    let pinned_coverage = ctx
        .sql("SELECT indexed_rows,unindexed_rows FROM fts_indexes('docs')")
        .await
        .unwrap();
    let query = "SELECT id,_score FROM fts_search('docs','body','rust') ORDER BY _score DESC,id";
    let logical = ctx.sql(query).await.unwrap().into_unoptimized_plan();
    let encoded = datafusion_proto::bytes::logical_plan_to_bytes_with_extension_codec(
        &logical,
        logical_codec().as_ref(),
    )
    .unwrap();
    let decoded = datafusion_proto::bytes::logical_plan_from_bytes_with_extension_codec(
        &encoded,
        &ctx.task_ctx(),
        logical_codec().as_ref(),
    )
    .unwrap();
    let result = ctx
        .execute_logical_plan(decoded)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let count = ctx
        .sql("SELECT COUNT(*) FROM fts_search('docs','body','rust')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        count[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        2
    );
    assert_eq!(result.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
    // Compare score/row pairs with direct native Lance on exactly this snapshot.
    use lance_sdk::index::DatasetIndexExt;
    // URI is available through the serialized logical provider, without exposing credentials.
    let provider = ctx.table_provider("docs").await.unwrap();
    let mut bytes = vec![];
    logical_codec()
        .try_encode_table_provider(&"docs".into(), provider, &mut bytes)
        .unwrap();
    let snapshot: serde_json::Value =
        serde_json::from_slice(bytes.split(|b| *b == 0).nth(1).unwrap()).unwrap();
    let ds = lance_sdk::Dataset::open(snapshot["uri"].as_str().unwrap())
        .await
        .unwrap();
    assert_eq!(ds.load_indices().await.unwrap().len(), 1);
    let mut indexed_scanner = ds.scan();
    indexed_scanner
        .full_text_search(lance_index::scalar::FullTextSearchQuery::new("rust".into()))
        .unwrap();
    let native_plan = indexed_scanner.create_plan().await.unwrap();
    let plan_text = datafusion::physical_plan::displayable(native_plan.as_ref())
        .indent(true)
        .to_string();
    eprintln!("FTS native physical plan: {plan_text}");
    // Lance's indexed operator is MatchQueryExec; the fallback is
    // FlatMatchQueryExec. Check the node type, not an ambiguous display substring.
    fn has_indexed_match(plan: &dyn ExecutionPlan) -> bool {
        plan.name() == "MatchQueryExec"
            || plan
                .children()
                .iter()
                .any(|child| has_indexed_match(child.as_ref()))
    }
    assert!(
        has_indexed_match(native_plan.as_ref()),
        "Expected an indexed FTS plan: {plan_text}"
    );
    use futures::TryStreamExt;
    let native = ds
        .scan()
        .full_text_search(lance_index::scalar::FullTextSearchQuery::new_query(
            lance_index::scalar::inverted::query::MatchQuery::new("rust".into())
                .with_column(Some("body".into()))
                .into(),
        ))
        .unwrap()
        .try_into_stream()
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    fn pairs(batches: &[datafusion::arrow::record_batch::RecordBatch]) -> Vec<(i64, u32)> {
        let mut pairs = vec![];
        for b in batches {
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
            pairs.extend((0..b.num_rows()).map(|i| (ids.value(i), scores.value(i).to_bits())));
        }
        pairs.sort_unstable();
        pairs
    }
    assert_eq!(pairs(&result), pairs(&native));
    let pinned = ctx.sql(query).await.unwrap();
    run(&catalog, "INSERT INTO docs VALUES (5,'rust database')").await;
    coverage(&catalog, [4, 1, 2, 1]).await;
    let pinned_coverage = pinned_coverage.collect().await.unwrap();
    assert_eq!(
        pinned_coverage[0]
            .column(1)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(0),
        0
    );
    // Reading coverage must never commit or migrate the table.
    let version = catalog.table("docs").await.unwrap().version();
    coverage(&catalog, [4, 1, 2, 1]).await;
    assert_eq!(catalog.table("docs").await.unwrap().version(), version);
    assert_eq!(
        pinned
            .collect()
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum::<usize>(),
        2
    );
    let fresh = context(&catalog).await;
    assert_eq!(
        fresh
            .sql(query)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum::<usize>(),
        3
    );
    let table = catalog.table("docs").await.unwrap();
    operation(
        &fresh,
        FtsTable::optimize(&table, "body_fts".into()).unwrap(),
    )
    .await
    .unwrap();
    coverage(&catalog, [5, 0, 3, 0]).await;
    run(&catalog, "DELETE FROM docs WHERE id=2").await;
    coverage(&catalog, [4, 0, 3, 0]).await;
    let ctx = context(&catalog).await;
    let results = ctx
        .sql("SELECT id FROM fts_search('docs','body','rust') WHERE id>1 ORDER BY id LIMIT 1")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        results[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        5
    );
    // Entirely deleted fragments (and their old bitmap entries) must not count.
    run(&catalog, "DELETE FROM docs").await;
    coverage(&catalog, [0, 0, 0, 0]).await;
    let table = catalog.table("docs").await.unwrap();
    operation(
        &ctx,
        FtsTable::drop_index(&table, "body_fts".into()).unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        context(&catalog)
            .await
            .sql("SELECT * FROM fts_indexes('docs')")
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
    assert!(FtsTable::create(&table, "id".into(), "bad".into()).is_err());
}

/// Exercise both Ballista extension codecs, not only in-process SQL execution.
async fn search_ids(ctx: &SessionContext, args: &str) -> Vec<i64> {
    let plan = ctx
        .sql(&format!("SELECT id FROM fts_search({args}) ORDER BY id"))
        .await
        .unwrap()
        .into_unoptimized_plan();
    let bytes = datafusion_proto::bytes::logical_plan_to_bytes_with_extension_codec(
        &plan,
        logical_codec().as_ref(),
    )
    .unwrap();
    let plan = datafusion_proto::bytes::logical_plan_from_bytes_with_extension_codec(
        &bytes,
        &ctx.task_ctx(),
        logical_codec().as_ref(),
    )
    .unwrap();
    let physical = ctx
        .execute_logical_plan(plan)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    collect(roundtrip(physical), ctx.task_ctx())
        .await
        .unwrap()
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect()
}

#[tokio::test]
async fn optional_fuzziness_validation_codecs_and_visibility() {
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
    ]));
    catalog
        .create_from_reader(
            "docs",
            RecordBatchIterator::new(std::iter::empty(), schema),
            Default::default(),
        )
        .await
        .unwrap();
    run(
        &catalog,
        "INSERT INTO docs VALUES (1,'burger'),(2,'pizza'),(3,NULL)",
    )
    .await;
    let ctx = context(&catalog).await;
    let missing_index = ctx
        .sql("SELECT * FROM fts_search('docs','body','brger',1)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap_err();
    assert!(missing_index
        .to_string()
        .contains("Fuzzy FTS requires full inverted-index coverage"));
    operation(
        &ctx,
        FtsTable::create(
            &catalog.table("docs").await.unwrap(),
            "body".into(),
            "body_fts".into(),
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let ctx = context(&catalog).await;
    assert_eq!(search_ids(&ctx, "'docs','body','burger'").await, vec![1]);
    assert_eq!(search_ids(&ctx, "'docs','body','burger',0").await, vec![1]);
    assert!(search_ids(&ctx, "'docs','body','brger'").await.is_empty());
    assert!(search_ids(&ctx, "'docs','body','brger',0").await.is_empty());
    assert_eq!(search_ids(&ctx, "'docs','body','brger',1").await, vec![1]);
    assert!(search_ids(&ctx, "'docs','body','brgr',1").await.is_empty());
    assert_eq!(search_ids(&ctx, "'docs','body','brgr',2").await, vec![1]);
    for args in [
        "'docs','body','brger',-1",
        "'docs','body','brger',3",
        "'docs','body','brger',4294967296",
        "'docs','body','brger',1.5",
        "'docs','body','brger','1'",
        "'docs','body','brger',NULL",
        "'docs','body','brger',true",
        "'docs','body','brger',0,1",
        "'docs','body'",
    ] {
        assert!(
            ctx.sql(&format!("SELECT * FROM fts_search({args})"))
                .await
                .is_err(),
            "accepted invalid arguments: {args}"
        );
    }
    // DataFusion folds constant expressions before invoking a table function.
    assert_eq!(search_ids(&ctx, "'docs','body','brger',1+0").await, vec![1]);
    assert!(ctx
        .sql("SELECT * FROM fts_indexes('docs',1)")
        .await
        .is_err());

    // Missing serialized field remains exact; malformed payloads fail at decode.
    let df = ctx
        .sql("SELECT * FROM fts_search('docs','body','brger',1)")
        .await
        .unwrap();
    let datafusion::logical_expr::LogicalPlan::Projection(projection) = df.logical_plan() else {
        panic!("expected projection")
    };
    let datafusion::logical_expr::LogicalPlan::TableScan(scan) = projection.input.as_ref() else {
        panic!("expected scan")
    };
    let provider = datafusion::datasource::source_as_provider(&scan.source).unwrap();
    let mut bytes = vec![];
    let reference = "search".into();
    logical_codec()
        .try_encode_table_provider(&reference, provider.clone(), &mut bytes)
        .unwrap();
    let split = bytes.iter().position(|b| *b == 0).unwrap() + 1;
    let mut payload: serde_json::Value = serde_json::from_slice(&bytes[split..]).unwrap();
    payload["operation"]["Search"]
        .as_object_mut()
        .unwrap()
        .remove("fuzziness");
    let encode = |payload: &serde_json::Value| {
        let mut result = bytes[..split].to_vec();
        result.extend(serde_json::to_vec(payload).unwrap());
        result
    };
    let legacy = logical_codec()
        .try_decode_table_provider(
            &encode(&payload),
            &reference,
            provider.schema(),
            &TaskContext::default(),
        )
        .unwrap();
    let batches = ctx.read_table(legacy).unwrap().collect().await.unwrap();
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 0);
    payload["operation"]["Search"]["fuzziness"] = serde_json::json!(3);
    assert!(logical_codec()
        .try_decode_table_provider(
            &encode(&payload),
            &reference,
            provider.schema(),
            &TaskContext::default()
        )
        .is_err());

    run(&catalog, "INSERT INTO docs VALUES (4,'burger')").await;
    assert_eq!(search_ids(&ctx, "'docs','body','brger',1").await, vec![1]); // pinned
    let fresh = context(&catalog).await;
    let uncovered = fresh
        .sql("SELECT * FROM fts_search('docs','body','brger',1)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap_err();
    assert!(uncovered
        .to_string()
        .contains("Fuzzy FTS requires full inverted-index coverage"));
    assert_eq!(
        search_ids(&fresh, "'docs','body','burger'").await,
        vec![1, 4]
    );
    operation(
        &fresh,
        FtsTable::optimize(&catalog.table("docs").await.unwrap(), "body_fts".into()).unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        search_ids(&context(&catalog).await, "'docs','body','brger',1").await,
        vec![1, 4]
    );
    // An already prepared/pinned snapshot with incomplete coverage stays rejected.
    assert!(fresh
        .sql("SELECT * FROM fts_search('docs','body','brger',1)")
        .await
        .unwrap()
        .collect()
        .await
        .is_err());
    run(&catalog, "DELETE FROM docs WHERE id=1").await;
    assert_eq!(
        search_ids(&context(&catalog).await, "'docs','body','brger',1").await,
        vec![4]
    );
}
