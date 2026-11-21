use std::sync::Arc;

use datafusion::{
    arrow::{
        array::{Int64Array, StringArray},
        datatypes::{DataType, Field, Schema},
        record_batch::{RecordBatch, RecordBatchIterator},
    },
    catalog::TableProvider,
    execution::TaskContext,
    physical_plan::collect,
    prelude::SessionContext,
};
use lance::{logical_codec, physical_codec, LanceScan, LanceTable};
use lance_sdk::{
    dataset::{WriteMode, WriteParams},
    Dataset,
};

fn batches(
    start: i64,
    end: i64,
) -> RecordBatchIterator<
    std::vec::IntoIter<Result<RecordBatch, datafusion::arrow::error::ArrowError>>,
> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("category", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(start..end)),
            Arc::new(StringArray::from_iter((start..end).map(|i| {
                if i % 3 == 0 {
                    None
                } else {
                    Some("value")
                }
            }))),
        ],
    )
    .unwrap();
    RecordBatchIterator::new(vec![Ok(batch)].into_iter(), schema)
}

async fn fixture() -> (tempfile::TempDir, String, Dataset) {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("data.lance").to_str().unwrap().to_owned();
    let dataset = Dataset::write(
        batches(0, 12),
        uri.as_str(),
        Some(WriteParams {
            max_rows_per_file: 3,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    (dir, uri, dataset)
}

async fn ids(ctx: &SessionContext, sql: &str) -> Vec<i64> {
    ctx.sql(sql)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap()
        .iter()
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

#[tokio::test]
async fn fragment_partitions_roundtrip_without_duplicates() {
    let (_dir, uri, _ds) = fixture().await;
    let table = LanceTable::open(&uri, None).await.unwrap();
    assert_eq!(table.fragment_count(), 4);
    let ctx = SessionContext::new();
    let plan = table
        .scan(&ctx.state(), Some(&vec![0]), &[], None)
        .await
        .unwrap();
    assert!(plan.downcast_ref::<LanceScan>().is_some());
    let codec = physical_codec();
    let mut buf = vec![];
    codec.try_encode(plan, &mut buf).unwrap();
    let decoded = codec
        .try_decode(&buf, &[], &TaskContext::default())
        .unwrap();
    assert_eq!(
        decoded.properties().output_partitioning().partition_count(),
        4
    );
    for i in 0..4 {
        let stream = decoded.execute(i, ctx.task_ctx()).unwrap();
        let result = datafusion::physical_plan::common::collect(stream)
            .await
            .unwrap();
        let actual: Vec<i64> = result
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
        assert_eq!(actual, (i as i64 * 3..i as i64 * 3 + 3).collect::<Vec<_>>());
    }
    assert!(decoded.execute(4, ctx.task_ctx()).is_err());
    assert!(codec
        .try_decode(b"not a valid plan", &[], &TaskContext::default())
        .is_err());
}

#[tokio::test]
async fn provider_roundtrip_and_projection_validation() {
    let (_dir, uri, _ds) = fixture().await;
    let table = Arc::new(LanceTable::open(&uri, None).await.unwrap());
    let codec = logical_codec();
    let reference = "data".into();
    let mut buf = vec![];
    codec
        .try_encode_table_provider(&reference, table.clone(), &mut buf)
        .unwrap();
    let restored = codec
        .try_decode_table_provider(&buf, &reference, table.schema(), &TaskContext::default())
        .unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("data", restored.clone()).unwrap();
    assert_eq!(
        ids(&ctx, "SELECT id FROM data ORDER BY id").await,
        (0..12).collect::<Vec<_>>()
    );
    assert!(restored
        .scan(&ctx.state(), Some(&vec![200]), &[], None)
        .await
        .is_err());
    assert!(codec
        .try_decode_table_provider(
            &buf,
            &reference,
            Arc::new(Schema::empty()),
            &TaskContext::default()
        )
        .is_err());
    // No storage configuration or secrets are serialized.
    assert!(!String::from_utf8_lossy(&buf).contains("secret_access_key"));
}

#[tokio::test]
async fn snapshot_survives_appends_deletes_and_global_limits() {
    let (_dir, uri, _initial) = fixture().await;
    let pinned = Arc::new(LanceTable::open(&uri, None).await.unwrap());
    Dataset::write(
        batches(12, 15),
        uri.as_str(),
        Some(WriteParams {
            mode: WriteMode::Append,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    let mut ds = lance_sdk::dataset::builder::DatasetBuilder::from_uri(&uri)
        .load()
        .await
        .unwrap();
    ds.delete("id < 2").await.unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("old", pinned).unwrap();
    ctx.register_table("new", Arc::new(LanceTable::open(&uri, None).await.unwrap()))
        .unwrap();
    assert_eq!(ids(&ctx, "SELECT COUNT(*) FROM old").await, vec![12]);
    assert_eq!(ids(&ctx, "SELECT COUNT(*) FROM new").await, vec![13]);
    assert_eq!(
        ids(
            &ctx,
            "SELECT id FROM new WHERE id >= 10 ORDER BY id LIMIT 3"
        )
        .await,
        vec![10, 11, 12]
    );
    assert_eq!(
        ids(&ctx, "SELECT COUNT(*) FROM new WHERE category IS NULL").await,
        vec![4]
    );
    assert_eq!(ids(&ctx, "SELECT SUM(id) FROM new").await, vec![104]);
    assert_eq!(
        ids(&ctx, "SELECT COUNT(*) FROM old a JOIN new b ON a.id = b.id").await,
        vec![10]
    );
    assert_eq!(
        ids(&ctx, "SELECT id FROM new LIMIT 0").await,
        Vec::<i64>::new()
    );
}

#[tokio::test]
async fn empty_dataset_count_and_scan() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("empty.lance").to_str().unwrap().to_owned();
    Dataset::write(batches(0, 0), uri.as_str(), None)
        .await
        .unwrap();
    let table = LanceTable::open(&uri, None).await.unwrap();
    let ctx = SessionContext::new();
    let plan = table.scan(&ctx.state(), None, &[], None).await.unwrap();
    assert!(collect(plan, ctx.task_ctx())
        .await
        .unwrap()
        .iter()
        .all(|b| b.num_rows() == 0));
    ctx.register_table("data", Arc::new(table)).unwrap();
    assert_eq!(ids(&ctx, "SELECT COUNT(*) FROM data").await, vec![0]);
}

#[tokio::test]
async fn rejects_credential_bearing_uri() {
    assert!(LanceTable::open("s3://user:password@bucket/data", None)
        .await
        .is_err());
    assert!(LanceTable::open("s3://bucket/data?secret=x", None)
        .await
        .is_err());
}
