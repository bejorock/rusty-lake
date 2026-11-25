//! Direct official Lance SDK experiment. No SQL, catalogs, Ballista or services.
use datafusion::arrow::{
    array::{types::Float32Type, FixedSizeListArray, Float32Array, Int64Array, StringArray},
    datatypes::{DataType, Field, Schema},
    record_batch::{RecordBatch, RecordBatchIterator},
};
use futures::TryStreamExt;
use lance_sdk::{dataset::scanner::ColumnOrdering, Dataset};
use std::sync::Arc;

async fn fixture() -> (tempfile::TempDir, Dataset) {
    let dir = tempfile::tempdir().unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("category", DataType::Utf8, false),
        Field::new(
            "embedding",
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 2),
            true,
        ),
    ]));
    // Deliberately unsorted. The globally nearest row (id 1) is NOT science.
    // Eligible squared L2 distances from [1,0]: id 30 -> 9, id 20 -> 1, id 10 -> 4.
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![30, 1, 20, 10])),
            Arc::new(StringArray::from(vec![
                "science", "art", "science", "science",
            ])),
            Arc::new(
                FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                    vec![
                        Some(vec![Some(1.0), Some(3.0)]),
                        Some(vec![Some(1.0), Some(0.0)]),
                        Some(vec![Some(2.0), Some(0.0)]),
                        Some(vec![Some(1.0), Some(2.0)]),
                    ],
                    2,
                ),
            ),
        ],
    )
    .unwrap();
    let ds = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        dir.path().join("points.lance").to_str().unwrap(),
        None,
    )
    .await
    .unwrap();
    (dir, ds)
}

fn ids(batches: &[RecordBatch]) -> Vec<i64> {
    batches
        .iter()
        .flat_map(|b| {
            let ids = b
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            (0..b.num_rows()).map(|i| ids.value(i)).collect::<Vec<_>>()
        })
        .collect()
}
fn distances(batches: &[RecordBatch]) -> Vec<f32> {
    batches
        .iter()
        .flat_map(|b| {
            let d = b
                .column_by_name("_distance")
                .unwrap()
                .as_any()
                .downcast_ref::<Float32Array>()
                .unwrap();
            (0..b.num_rows()).map(|i| d.value(i)).collect::<Vec<_>>()
        })
        .collect()
}

#[tokio::test]
async fn native_filtered_exact_nearest_returns_distance_order() {
    let (_dir, dataset) = fixture().await;
    let query_vector = Float32Array::from(vec![1.0, 0.0]);
    let original_version = dataset.version().version;

    // This is the user's exact native SDK chain. Default metric is squared L2.
    let batches: Vec<RecordBatch> = dataset
        .scan()
        .filter("category = 'science'")
        .unwrap()
        .prefilter(true)
        .nearest("embedding", &query_vector, 10)
        .unwrap()
        .use_index(false)
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(ids(&batches), vec![20, 10, 30]);
    assert_eq!(distances(&batches), vec![1.0, 4.0, 9.0]);
    println!(
        "prefilter=true, k=10: ids={:?}, distances={:?}",
        ids(&batches),
        distances(&batches)
    );

    // k=2 chooses the two closest WITHIN science, not two globally then filtered.
    let batches: Vec<RecordBatch> = dataset
        .scan()
        .filter("category = 'science'")
        .unwrap()
        .prefilter(true)
        .nearest("embedding", &query_vector, 2)
        .unwrap()
        .use_index(false)
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(ids(&batches), vec![20, 10]);
    assert_eq!(distances(&batches), vec![1.0, 4.0]);
    println!(
        "prefilter=true, k=2: ids={:?}, distances={:?}",
        ids(&batches),
        distances(&batches)
    );

    // Explicit postfilter contrast: global top 2 are art id1 + science id20.
    let batches: Vec<RecordBatch> = dataset
        .scan()
        .filter("category = 'science'")
        .unwrap()
        .prefilter(false)
        .nearest("embedding", &query_vector, 2)
        .unwrap()
        .use_index(false)
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(ids(&batches), vec![20]);
    println!("prefilter=false, k=2: ids={:?}", ids(&batches));
    assert_eq!(dataset.latest_version_id().await.unwrap(), original_version);
}

#[tokio::test]
async fn native_order_by_stored_column_and_limit_are_separate_controls() {
    let (_dir, dataset) = fixture().await;
    let batches: Vec<RecordBatch> = dataset
        .scan()
        .filter("category = 'science'")
        .unwrap()
        .order_by(Some(vec![ColumnOrdering::asc_nulls_last("id".into())]))
        .unwrap()
        .limit(Some(2), None)
        .unwrap()
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(ids(&batches), vec![10, 20]);
    assert!(batches
        .iter()
        .all(|b| b.column_by_name("_distance").is_none()));
    println!(
        "stored-column ORDER BY id ASC + limit 2: ids={:?}",
        ids(&batches)
    );

    // order_by takes a column name, NOT a computed-distance expression.
    let mut scan = dataset.scan();
    let error = scan
        .order_by(Some(vec![ColumnOrdering::asc_nulls_last(
            "distance(embedding, [1,0])".into(),
        )]))
        .err()
        .expect("computed expression must not be accepted as a column name");
    println!("computed expression supplied as column name rejected: {error}");
}

#[tokio::test]
async fn native_nearest_metric_can_be_selected_without_sql() {
    let (_dir, dataset) = fixture().await;
    let query_vector = Float32Array::from(vec![1.0, 0.0]);
    for metric in ["l2", "cosine", "dot"] {
        let batches: Vec<RecordBatch> = dataset
            .scan()
            .filter("category = 'science'")
            .unwrap()
            .prefilter(true)
            .nearest("embedding", &query_vector, 3)
            .unwrap()
            .distance_metric(metric.try_into().unwrap())
            .use_index(false)
            .try_into_stream()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let d = distances(&batches);
        assert_eq!(d.len(), 3);
        assert!(d.windows(2).all(|pair| pair[0] <= pair[1]));
        match metric {
            "l2" => {
                assert_eq!(ids(&batches), vec![20, 10, 30]);
                assert_eq!(d, vec![1.0, 4.0, 9.0]);
            }
            "cosine" => {
                assert_eq!(ids(&batches), vec![20, 10, 30]);
                let expected = [0.0, 1.0 - 1.0 / 5.0_f32.sqrt(), 1.0 - 1.0 / 10.0_f32.sqrt()];
                for (actual, expected) in d.iter().zip(expected) {
                    assert!((actual - expected).abs() < 1e-5);
                }
            }
            "dot" => {
                assert_eq!(ids(&batches)[0], 20);
                assert_eq!(d, vec![-1.0, 0.0, 0.0]);
            } // remaining rows tie
            _ => unreachable!(),
        }
        println!("metric={metric}: ids={:?}, distances={d:?}", ids(&batches));
    }
}
