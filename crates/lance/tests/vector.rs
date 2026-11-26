use datafusion::{
    arrow::{
        array::{Array, Float32Array, Int64Array},
        datatypes::{DataType, Field, Schema},
        record_batch::{RecordBatch, RecordBatchIterator},
    },
    physical_plan::{collect, ExecutionPlan},
    prelude::{SessionConfig, SessionContext},
};
use lance::{logical_codec, physical_codec, register_vector, LanceCatalog, VectorTable};
use std::sync::Arc;
async fn context(catalog: &Arc<LanceCatalog>) -> SessionContext {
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
        "INSERT INTO points VALUES (1,[1.0,0.0]),(2,[0.0,1.0]),(3,[-1.0,0.0])",
        "INSERT INTO points VALUES (4,[2.0,0.0]),(5,NULL)",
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
    let bytes = datafusion_proto::bytes::physical_plan_to_bytes_with_extension_codec(
        physical,
        physical_codec().as_ref(),
    )
    .unwrap();
    let plan = datafusion_proto::bytes::physical_plan_from_bytes_with_extension_codec(
        &bytes,
        &ctx.task_ctx(),
        physical_codec().as_ref(),
    )
    .unwrap();
    collect(plan, ctx.task_ctx()).await.unwrap()
}
fn rows(batches: &[RecordBatch]) -> Vec<(i64, f32)> {
    batches
        .iter()
        .flat_map(|b| {
            let ids = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let d = b.column(1).as_any().downcast_ref::<Float32Array>().unwrap();
            (0..b.num_rows())
                .map(|i| (ids.value(i), d.value(i)))
                .collect::<Vec<_>>()
        })
        .collect()
}
#[tokio::test]
async fn vector_registration_keeps_normal_sql_and_has_no_distance_placeholder() {
    let (_dir, catalog) = fixture().await;
    let ctx = context(&catalog).await;
    for sql in [
        "SELECT distance(v, ARRAY[1.0,0.0]) FROM points",
        "SELECT id FROM points ORDER BY distance(v, ARRAY[1.0,0.0]) LIMIT 2",
    ] {
        let error = ctx.sql(sql).await.unwrap_err().to_string();
        assert!(error.contains("Invalid function 'distance'"), "{error}");
    }
    // Registration must not replace ordinary ordering, joins or aggregation.
    for (sql, expected) in [
        (
            "SELECT id FROM points ORDER BY id DESC LIMIT 2 OFFSET 1",
            vec![4, 3],
        ),
        (
            "SELECT p.id FROM points p JOIN points q ON p.id=q.id WHERE p.id<=2 ORDER BY p.id",
            vec![1, 2],
        ),
        (
            "SELECT id FROM points GROUP BY id HAVING id=2 ORDER BY id",
            vec![2],
        ),
    ] {
        let batches = wire(&ctx, sql).await;
        let ids: Vec<i64> = batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(ids, expected, "{sql}");
    }
}

#[tokio::test]
async fn manual_ivf_flat_search_coverage_and_maintenance() {
    let (_dir, catalog) = fixture().await;
    let ctx = context(&catalog).await;
    assert!(ctx
        .sql("SELECT * FROM vector_search_ann('points','v',[1,0],3,'l2',1)")
        .await
        .unwrap()
        .collect()
        .await
        .is_err());
    let run = async |provider| {
        let plan = ctx
            .read_table(Arc::new(provider))
            .unwrap()
            .into_unoptimized_plan();
        let (plan, intent) = lance::prepare_write(plan).await.unwrap();
        let intent = intent.unwrap();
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
        ctx.execute_logical_plan(plan)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            lance::resolve_write(&intent).await.unwrap(),
            lance::WriteResolution::Committed(0)
        );
    };
    run(lance::FtsTable::create_vector(
        &catalog.table("points").await.unwrap(),
        "v".into(),
        "v_idx".into(),
        1,
        "l2".into(),
    )
    .unwrap())
    .await;
    let duplicate = lance::FtsTable::create_vector(
        &catalog.table("points").await.unwrap(),
        "v".into(),
        "second_idx".into(),
        1,
        "cosine".into(),
    )
    .unwrap();
    assert!(ctx
        .read_table(Arc::new(duplicate))
        .unwrap()
        .collect()
        .await
        .is_err());
    for (sql, expected) in [
        ("SELECT id,_distance FROM vector_search_ann('points','v',[1,0],3,'l2',1) ORDER BY _distance,id", vec![(1,0.0),(4,1.0),(2,2.0)]),
        ("SELECT id,_distance FROM vector_search('points','v',[1,0],3,'l2') ORDER BY _distance,id", vec![(1,0.0),(4,1.0),(2,2.0)]),
    ] { assert_eq!(rows(&wire(&context(&catalog).await,sql).await), expected); }
    context(&catalog)
        .await
        .sql("INSERT INTO points VALUES (6,[1.0,0.1])")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let ctx2 = context(&catalog).await;
    lance::register_fts(
        &ctx2,
        vec![(
            "erica.public.points".into(),
            Arc::new(catalog.table("points").await.unwrap()),
        )],
    );
    let b = ctx2
        .sql("SELECT indexed_rows,unindexed_rows FROM vector_indexes('points')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        b[0].column(1)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::UInt64Array>()
            .unwrap()
            .value(0),
        1
    );
    let results = rows(&wire(&ctx2,"SELECT id,_distance FROM vector_search_ann('points','v',[1,0],2,'l2',1) ORDER BY _distance,id").await);
    assert_eq!(results.iter().map(|r| r.0).collect::<Vec<_>>(), [1, 6]);
    for _ in 0..2 {
        run(lance::FtsTable::optimize_vector_index(
            &catalog.table("points").await.unwrap(),
            "v_idx".into(),
        )
        .unwrap())
        .await;
    }
    context(&catalog)
        .await
        .sql("DELETE FROM points WHERE id=1")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let results = rows(&wire(&context(&catalog).await,"SELECT id,_distance FROM vector_search_ann('points','v',[1,0],2,'l2',1) ORDER BY _distance,id").await);
    assert_eq!(results.iter().map(|r| r.0).collect::<Vec<_>>(), [6, 4]);
    run(lance::FtsTable::drop_vector_index(
        &catalog.table("points").await.unwrap(),
        "v_idx".into(),
    )
    .unwrap())
    .await;
    assert!(context(&catalog)
        .await
        .sql("SELECT * FROM vector_search_ann('points','v',[1,0],2,'l2',1)")
        .await
        .unwrap()
        .collect()
        .await
        .is_err());
}
#[tokio::test]
async fn indexed_metrics_match_exact_when_all_partitions_are_probed() {
    let (_dir, catalog) = fixture().await;
    for metric in ["l2", "cosine", "dot"] {
        let ctx = context(&catalog).await;
        let provider = lance::FtsTable::create_vector(
            &catalog.table("points").await.unwrap(),
            "v".into(),
            format!("idx_{metric}"),
            2,
            metric.into(),
        )
        .unwrap();
        let (plan, _) = lance::prepare_write(
            ctx.read_table(Arc::new(provider))
                .unwrap()
                .into_unoptimized_plan(),
        )
        .await
        .unwrap();
        ctx.execute_logical_plan(plan)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let ctx = context(&catalog).await;
        let ann = rows(&wire(&ctx,&format!("SELECT id,_distance FROM vector_search_ann('points','v',[1,0],4,'{metric}',2) ORDER BY _distance,id")).await);
        let exact = rows(&wire(&ctx,&format!("SELECT id,_distance FROM vector_search('points','v',[1,0],4,'{metric}') ORDER BY _distance,id")).await);
        assert_eq!(ann, exact, "{metric}");
        let provider = lance::FtsTable::drop_vector_index(
            &catalog.table("points").await.unwrap(),
            format!("idx_{metric}"),
        )
        .unwrap();
        let (plan, _) = lance::prepare_write(
            ctx.read_table(Arc::new(provider))
                .unwrap()
                .into_unoptimized_plan(),
        )
        .await
        .unwrap();
        ctx.execute_logical_plan(plan)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
    }
}
#[tokio::test]
async fn exact_metrics_sql_composition_and_codecs() {
    let (_dir, catalog) = fixture().await;
    let ctx = context(&catalog).await;
    let cases = [
        ("l2", vec![(1, 0.0), (4, 1.0), (2, 2.0), (3, 4.0)]),
        ("cosine", vec![(1, 0.0), (4, 0.0), (2, 1.0), (3, 2.0)]),
        ("dot", vec![(4, -1.0), (1, 0.0), (2, 1.0), (3, 2.0)]),
    ];
    for (metric, expected) in cases {
        let got=rows(&wire(&ctx,&format!("SELECT id,_distance FROM vector_search('erica.public.points','v',[1.0,0.0],10,'{metric}') ORDER BY _distance,id")).await);
        assert_eq!(got.len(), expected.len(), "{metric}: {got:?}");
        for ((id, d), (expected_id, expected_d)) in got.into_iter().zip(expected) {
            assert_eq!(id, expected_id);
            assert!(
                (d - expected_d).abs() < 1e-6,
                "{metric}: {d} != {expected_d}"
            );
        }
    }
    assert_eq!(rows(&wire(&ctx,"SELECT id,_distance FROM vector_search('points','v',[1,0],2) ORDER BY _distance,id").await),vec![(1,0.0),(4,1.0)]);
    // WHERE stays AFTER top-k: id2 must not replace rejected id1/id4.
    assert_eq!(
        rows(
            &wire(
                &ctx,
                "SELECT id,_distance FROM vector_search('points','v',[1,0],2) WHERE id=2"
            )
            .await
        ),
        vec![]
    );
    assert_eq!(rows(&wire(&ctx,"SELECT id,_distance FROM vector_search('points','v',[1,0],4) ORDER BY _distance,id LIMIT 1").await),vec![(1,0.0)]);
    let count = wire(
        &ctx,
        "SELECT COUNT(*) FROM vector_search('points','v',[1,0],10)",
    )
    .await;
    assert_eq!(
        count[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        4
    );
    assert_eq!(rows(&wire(&ctx,"SELECT s.id,s._distance FROM vector_search('points','v',[1,0],2) s JOIN points p ON s.id=p.id ORDER BY s._distance,s.id").await),vec![(1,0.0),(4,1.0)]);
    for bad in [
        "vector_search('points','v',[1],2)",
        "vector_search('points','v',[1,NULL],2)",
        "vector_search('points','v',['a','b'],2)",
        "vector_search('points','id',[1,0],2)",
        "vector_search('points','v',[1,0],0)",
        "vector_search('points','v',[1,0],10001)",
        "vector_search('points','v',[1,0],2,'bad')",
        "vector_search('points','v',[0,0],2,'cosine')",
        "vector_search('missing','v',[1,0],2)",
    ] {
        let result = ctx.sql(&format!("SELECT * FROM {bad}")).await;
        assert!(result.is_err(), "accepted {bad}");
    }
}
#[tokio::test]
async fn pinned_search_survives_appends_deletes_and_validates_payloads() {
    let (_dir, catalog) = fixture().await;
    let ctx = context(&catalog).await;
    let old = ctx
        .sql("SELECT id,_distance FROM vector_search('points','v',[1,0],1)")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    context(&catalog)
        .await
        .sql("INSERT INTO points VALUES (6,[1.0,0.0])")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    context(&catalog)
        .await
        .sql("DELETE FROM points WHERE id=1")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        rows(&collect(old, ctx.task_ctx()).await.unwrap()),
        vec![(1, 0.0)]
    );
    assert_eq!(
        rows(
            &wire(
                &context(&catalog).await,
                "SELECT id,_distance FROM vector_search('points','v',[1,0],1)"
            )
            .await
        ),
        vec![(6, 0.0)]
    );
    let table = catalog.table("points").await.unwrap();
    assert!(VectorTable::exact(&table, "v".into(), vec![f32::NAN, 0.0], 1, "l2".into()).is_err());
    let provider = VectorTable::exact(&table, "v".into(), vec![1.0, 0.0], 1, "l2".into()).unwrap();
    let plan = ctx
        .read_table(Arc::new(provider))
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    // Peel DataFusion wrappers to inspect the leaf's defensive codec handling.
    fn leaf(mut p: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        while p.name() != "LanceVectorExact" {
            p = p.children()[0].clone();
        }
        p
    }
    let plan = leaf(plan);
    assert_eq!(plan.properties().partitioning.partition_count(), 1);
    assert!(plan.execute(1, ctx.task_ctx()).is_err());
    let mut bytes = vec![];
    physical_codec()
        .try_encode(plan.clone(), &mut bytes)
        .unwrap();
    assert!(physical_codec()
        .try_decode(&bytes, &[plan], &ctx.task_ctx())
        .is_err());
    let magic = b"erica-lance-vector-exact-v1\0";
    let mut json: serde_json::Value =
        serde_json::from_slice(bytes.strip_prefix(magic).unwrap()).unwrap();
    json[0]["k"] = 0.into();
    let mut bad = magic.to_vec();
    bad.extend(serde_json::to_vec(&json).unwrap());
    assert!(physical_codec()
        .try_decode(&bad, &[], &ctx.task_ctx())
        .is_err());
    // A native ANN index must not change this API's exact path or results.
    use lance_sdk::index::{vector::VectorIndexParams, DatasetIndexExt};
    let provider = VectorTable::exact(
        &catalog.table("points").await.unwrap(),
        "v".into(),
        vec![1.0, 0.0],
        1,
        "l2".into(),
    )
    .unwrap();
    let json = serde_json::to_value(provider).unwrap();
    let uri = json["snapshot"]["uri"].as_str().unwrap();
    let mut dataset = lance_sdk::Dataset::open(uri).await.unwrap();
    dataset
        .create_index(
            &["v"],
            lance_index::IndexType::Vector,
            Some("native_ann".into()),
            &VectorIndexParams::ivf_flat(1, "l2".try_into().unwrap()),
            false,
        )
        .await
        .unwrap();
    assert_eq!(dataset.load_indices().await.unwrap().len(), 1);
    assert_eq!(
        rows(
            &wire(
                &context(&catalog).await,
                "SELECT id,_distance FROM vector_search('points','v',[1,0],1)"
            )
            .await
        ),
        vec![(6, 0.0)]
    );
    // Search never creates dataset versions.
    let before = catalog.table("points").await.unwrap().version();
    wire(
        &context(&catalog).await,
        "SELECT id FROM vector_search('points','v',[1,0],10)",
    )
    .await;
    assert_eq!(catalog.table("points").await.unwrap().version(), before);
}

#[tokio::test]
async fn explicit_prefilter_selects_neighbors_inside_subset_and_roundtrips() {
    let (_dir, catalog) = fixture().await;
    let ctx = context(&catalog).await;
    let query = "SELECT id,_distance FROM vector_search('points','v',[1,0],2,'l2','id IN (2,3)') ORDER BY _distance,id";
    assert_eq!(rows(&wire(&ctx, query).await), vec![(2, 2.0), (3, 4.0)]);
    // Outer filtering still applies AFTER the explicit subset's top-k.
    assert!(rows(&wire(&ctx,"SELECT id,_distance FROM vector_search('points','v',[1,0],1,'l2','id IN (2,3)') WHERE id=3").await).is_empty());
    for (predicate, expected) in [
        ("id BETWEEN 2 AND 3 AND NOT (id = 3)", vec![(2, 2.0)]),
        ("id IS NULL", vec![]),
        ("false", vec![]),
        ("v IS NOT NULL AND id >= 3", vec![(4, 1.0), (3, 4.0)]),
    ] {
        let sql = format!("SELECT id,_distance FROM vector_search('points','v',[1,0],2,'l2','{predicate}') ORDER BY _distance,id");
        assert_eq!(rows(&wire(&ctx, &sql).await), expected);
    }
    let old = ctx
        .sql(query)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    use lance_sdk::index::{vector::VectorIndexParams, DatasetIndexExt};
    let table = catalog.table("points").await.unwrap();
    let json = serde_json::to_value(
        VectorTable::exact(&table, "v".into(), vec![1.0, 0.0], 2, "l2".into()).unwrap(),
    )
    .unwrap();
    let mut ds = lance_sdk::Dataset::open(json["snapshot"]["uri"].as_str().unwrap())
        .await
        .unwrap();
    ds.create_index(
        &["v"],
        lance_index::IndexType::Vector,
        Some("filtered_idx".into()),
        &VectorIndexParams::ivf_flat(1, "l2".try_into().unwrap()),
        false,
    )
    .await
    .unwrap();
    context(&catalog)
        .await
        .sql("INSERT INTO points VALUES (6,[0.9,0.0])")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    context(&catalog)
        .await
        .sql("DELETE FROM points WHERE id=2")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let ctx = context(&catalog).await;
    let before = catalog.table("points").await.unwrap().version();
    for function in ["vector_search", "vector_search_ann"] {
        let probes = if function.ends_with("ann") { ",1" } else { "" };
        // Includes unindexed appended id6, excludes deleted id2. Filter column
        // isn't projected, so projection pruning must not remove it.
        let sql = format!("SELECT id,_distance FROM {function}('points','v',[1,0],2,'l2'{probes},'id IN (2,3,6)') ORDER BY _distance,id");
        let got = rows(&wire(&ctx, &sql).await);
        assert_eq!(got.iter().map(|r| r.0).collect::<Vec<_>>(), vec![6, 3]);
        assert!((got[0].1 - 0.01).abs() < 1e-6);
        assert_eq!(got[1].1, 4.0);
        for predicate in ["false", "id IS NULL", "id = 999"] {
            let sql = format!("SELECT id,_distance FROM {function}('points','v',[1,0],2,'l2'{probes},'{predicate}')");
            assert!(rows(&wire(&ctx, &sql).await).is_empty());
        }
    }
    assert_eq!(
        rows(&collect(old, ctx.task_ctx()).await.unwrap()),
        vec![(2, 2.0), (3, 4.0)]
    );
    assert_eq!(catalog.table("points").await.unwrap().version(), before);
    for predicate in [
        "",
        "id",
        "unknown_col = 1",
        "_distance < 1",
        "id=1; DELETE FROM points",
        "id = (SELECT 1)",
        "random() > 0",
        "embed(''default'',''x'') IS NOT NULL",
        "count(*) > 0",
    ] {
        let sql = format!("SELECT * FROM vector_search('points','v',[1,0],2,'l2','{predicate}')");
        assert!(ctx.sql(&sql).await.is_err(), "accepted {predicate}");
    }
    assert!(ctx
        .sql("SELECT * FROM vector_search('points','v',[1,0],2,'l2',NULL)")
        .await
        .is_err());
    assert!(ctx
        .sql("SELECT * FROM vector_search('points','v',[1,0],2,'l2',42)")
        .await
        .is_err());
    // Invalid serialized predicates are rejected, not silently ignored.
    let mut value = json.clone();
    value["prefilter"] = serde_json::json!([255, 255]);
    let provider: VectorTable = serde_json::from_value(value).unwrap();
    assert!(ctx
        .read_table(Arc::new(provider))
        .unwrap()
        .create_physical_plan()
        .await
        .is_err());
    let mut legacy = json;
    legacy.as_object_mut().unwrap().remove("prefilter");
    let provider: VectorTable = serde_json::from_value(legacy).unwrap();
    assert_eq!(
        rows(
            &ctx.read_table(Arc::new(provider))
                .unwrap()
                .select_columns(&["id", "_distance"])
                .unwrap()
                .collect()
                .await
                .unwrap()
        )[0]
        .0,
        1
    );
}
