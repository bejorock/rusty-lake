//! Local exploration only: compare SQL WHERE with native pre-top-k filtering.
//! No services, object storage, PostgreSQL or embedding provider are used.
use std::sync::Arc;

use datafusion::{
    arrow::{
        array::Int64Array,
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatchIterator,
    },
    physical_plan::{collect, displayable},
    prelude::{SessionConfig, SessionContext},
};
use lance::{register_vector, LanceCatalog};

#[tokio::test]
async fn inspect_outer_where_and_native_prefilter_plans() {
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
    let config = || SessionConfig::new().with_default_catalog_and_schema("erica", "public");
    let writer = SessionContext::new_with_config(config());
    catalog.register(&writer).await.unwrap();
    writer
        .sql("INSERT INTO points VALUES (1,[1.0,0.0]),(2,[2.0,0.0]),(3,[3.0,0.0])")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    // All IVF partitions are probed here so ANN candidate coverage does not
    // obscure this experiment's filtering-order comparison.
    use lance_sdk::index::{vector::VectorIndexParams, DatasetIndexExt};
    let table = catalog.table("points").await.unwrap();
    let snapshot = serde_json::to_value(
        lance::VectorTable::exact(&table, "v".into(), vec![1.0, 0.0], 2, "l2".into()).unwrap(),
    )
    .unwrap();
    let mut dataset = lance_sdk::Dataset::open(snapshot["snapshot"]["uri"].as_str().unwrap())
        .await
        .unwrap();
    dataset
        .create_index(
            &["v"],
            lance_index::IndexType::Vector,
            Some("plan_probe".into()),
            &VectorIndexParams::ivf_flat(1, "l2".try_into().unwrap()),
            false,
        )
        .await
        .unwrap();
    let ctx = SessionContext::new_with_config(config());
    catalog.register(&ctx).await.unwrap();
    register_vector(
        &ctx,
        vec![(
            "erica.public.points".into(),
            Arc::new(catalog.table("points").await.unwrap()),
        )],
    );

    for function in ["vector_search", "vector_search_ann"] {
        let probes = if function.ends_with("_ann") { ",1" } else { "" };
        for (label, sql, expected) in [
            ("outer WHERE", format!("SELECT id,_distance FROM {function}('points','v',[1,0],2,'l2'{probes}) WHERE id >= 2 ORDER BY _distance,id"), vec![2]),
            ("native prefilter", format!("SELECT id,_distance FROM {function}('points','v',[1,0],2,'l2'{probes},'id >= 2') ORDER BY _distance,id"), vec![2,3]),
        ] {
            let df = ctx.sql(&sql).await.unwrap();
            let logical = df.logical_plan().display_indent().to_string();
            let optimized = df.clone().into_optimized_plan().unwrap().display_indent().to_string();
            let physical = df.create_physical_plan().await.unwrap();
            let physical_text = displayable(physical.as_ref()).indent(true).to_string();
            println!("\n=== {function}: {label} ===\nSQL: {sql}\nLOGICAL:\n{logical}\nOPTIMIZED LOGICAL:\n{optimized}\nPHYSICAL:\n{physical_text}");
            // The provider defaults to Unsupported. The SQL predicate must
            // remain outside the table function's already-top-k row source.
            assert_eq!(optimized.contains("Filter:"), label == "outer WHERE");
            assert_eq!(physical_text.contains("FilterExec:"), label == "outer WHERE");
            let batches = collect(physical, ctx.task_ctx()).await.unwrap();
            let ids: Vec<i64> = batches.iter().flat_map(|batch| batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().iter().copied()).collect();
            println!("RESULT IDS: {ids:?}");
            assert_eq!(ids, expected);
        }
    }
}
