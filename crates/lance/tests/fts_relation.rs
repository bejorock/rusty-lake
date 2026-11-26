//! A WHERE clause must not silently redefine the corpus used for BM25 scores.
use datafusion::{
    arrow::{
        array::{Float32Array, Int64Array},
        datatypes::{DataType, Field, Schema},
        record_batch::{RecordBatch, RecordBatchIterator},
    },
    physical_plan::collect,
    prelude::{SessionConfig, SessionContext},
};
use lance::{logical_codec, physical_codec, register_fts, FtsTable, LanceCatalog};
use std::{collections::BTreeMap, sync::Arc};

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
fn pairs(batches: &[RecordBatch]) -> Vec<(i64, u32)> {
    batches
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
        .collect()
}
async fn assert_composition(ctx: &SessionContext) {
    let source = "fts_search('docs','body','rust')";
    let all = pairs(
        &wire(
            ctx,
            &format!("SELECT id,_score FROM {source} ORDER BY _score DESC,id"),
        )
        .await,
    );
    let expected: Vec<_> = all.iter().copied().filter(|(id, _)| *id >= 2).collect();
    assert!(!expected.is_empty());
    assert_eq!(
        pairs(
            &wire(
                ctx,
                &format!("SELECT id,_score FROM {source} WHERE id>=2 ORDER BY _score DESC,id")
            )
            .await
        ),
        expected
    );
    assert_eq!(pairs(&wire(ctx, &format!("SELECT id,_score FROM {source} WHERE id>=2 ORDER BY _score DESC,id LIMIT 1 OFFSET 1")).await), expected.into_iter().skip(1).take(1).collect::<Vec<_>>());
    let scores: BTreeMap<_, _> = all.into_iter().collect();
    let threshold = f32::from_bits(*scores.values().next().unwrap()) / 2.0;
    let filtered = pairs(
        &wire(
            ctx,
            &format!("SELECT id,_score FROM {source} WHERE _score>{threshold} ORDER BY id"),
        )
        .await,
    );
    for (id, bits) in filtered {
        assert_eq!(scores[&id], bits);
    }
    let count = wire(ctx, &format!("SELECT count(*) AS n FROM {source}")).await;
    assert_eq!(
        count[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        scores.len() as i64
    );
    let joined = pairs(&wire(ctx, &format!("SELECT s.id,s._score FROM {source} s JOIN docs d ON s.id=d.id WHERE d.id>=2 ORDER BY s.id")).await);
    assert_eq!(
        joined.into_iter().collect::<BTreeMap<_, _>>(),
        scores.into_iter().filter(|(id, _)| *id >= 2).collect()
    );
    assert!(
        pairs(&wire(ctx, &format!("SELECT id,_score FROM {source} WHERE false")).await).is_empty()
    );
}
#[tokio::test]
async fn sql_filters_preserve_full_corpus_scores_across_index_append_delete_and_codecs() {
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
    for sql in [
        "INSERT INTO docs VALUES (1,'rust rust rust'),(2,'rust database engine')",
        "INSERT INTO docs VALUES (3,'rust'),(4,'nothing'),(5,NULL)",
    ] {
        context(&catalog)
            .await
            .sql(sql)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
    }
    let ctx = context(&catalog).await;
    ctx.read_table(Arc::new(
        FtsTable::create(
            &catalog.table("docs").await.unwrap(),
            "body".into(),
            "body_fts".into(),
        )
        .unwrap(),
    ))
    .unwrap()
    .collect()
    .await
    .unwrap();
    let pinned = context(&catalog).await;
    let before = wire(
        &pinned,
        "SELECT id,_score FROM fts_search('docs','body','rust') ORDER BY id",
    )
    .await;
    assert_composition(&pinned).await;
    context(&catalog)
        .await
        .sql("INSERT INTO docs VALUES (6,'rust rust fresh')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_composition(&context(&catalog).await).await;
    context(&catalog)
        .await
        .sql("DELETE FROM docs WHERE id=2")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let version = catalog.table("docs").await.unwrap().version();
    let fresh = context(&catalog).await;
    assert_composition(&fresh).await;
    assert!(!pairs(
        &wire(
            &fresh,
            "SELECT id,_score FROM fts_search('docs','body','rust')"
        )
        .await
    )
    .iter()
    .any(|(id, _)| *id == 2));
    assert_eq!(
        pairs(
            &wire(
                &pinned,
                "SELECT id,_score FROM fts_search('docs','body','rust') ORDER BY id"
            )
            .await
        ),
        pairs(&before)
    );
    assert_eq!(catalog.table("docs").await.unwrap().version(), version);
}
