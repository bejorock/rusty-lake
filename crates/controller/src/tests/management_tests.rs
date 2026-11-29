use crate::catalog::management::*;
use arrow_flight::encode::FlightDataEncoderBuilder;
use datafusion::arrow::{
    array::Int64Array,
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use lance::{LanceCatalog, WriteOptions};
use std::sync::Arc;

async fn catalog() -> (tempfile::TempDir, Arc<LanceCatalog>) {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(
        LanceCatalog::open(dir.path().to_str().unwrap())
            .await
            .unwrap(),
    );
    (dir, catalog)
}
#[tokio::test]
async fn ddl_is_persistent_and_rejects_unsupported_semantics() {
    let (dir, catalog) = catalog().await;
    assert_eq!(
        update(
            &catalog,
            "CREATE TABLE numbers (id BIGINT NOT NULL, label VARCHAR)"
        )
        .await
        .unwrap(),
        0
    );
    assert!(catalog.table_at(&["numbers".into()]).await.is_ok());
    let reopened = LanceCatalog::open(dir.path().to_str().unwrap())
        .await
        .unwrap();
    assert!(reopened.table_at(&["numbers".into()]).await.is_ok());
    assert!(update(&catalog, "CREATE TABLE numbers (id BIGINT)")
        .await
        .is_err());
    update(&catalog, "CREATE TABLE IF NOT EXISTS numbers (id BIGINT)")
        .await
        .unwrap();
    for sql in [
        "CREATE TABLE bad AS SELECT 1",
        "CREATE TABLE bad (id BIGINT DEFAULT 1)",
        "CREATE TABLE bad (id BIGINT PRIMARY KEY)",
        "CREATE TEMP TABLE bad (id BIGINT)",
        "CREATE OR REPLACE TABLE numbers (id BIGINT)",
        "DROP TABLE numbers CASCADE",
        "CREATE TABLE bad (id BIGINT); DROP TABLE numbers",
        "CREATE TABLE other.public.bad (id BIGINT)",
        "INSERT INTO numbers VALUES (1, 'a')",
    ] {
        assert!(update(&catalog, sql).await.is_err(), "{sql}");
    }
    assert_eq!(catalog.table_names_at(&[]).await.unwrap(), ["numbers"]);
    update(&catalog, "DROP TABLE numbers").await.unwrap();
    update(&catalog, "DROP TABLE IF EXISTS numbers")
        .await
        .unwrap();
    assert!(update(&catalog, "DROP TABLE numbers").await.is_err());
}
#[test]
fn insert_query_detection_keeps_plain_values_and_delete_on_native_path() {
    for (sql, expected) in [
        ("INSERT INTO numbers VALUES (1, 'a')", false),
        ("INSERT INTO numbers VALUES (1 + 2, 'select')", false),
        ("DELETE FROM numbers WHERE id = 1", false),
        ("INSERT INTO numbers SELECT 1, 'a'", true),
        (
            "INSERT INTO numbers WITH src AS (SELECT id, label FROM other) SELECT * FROM src",
            true,
        ),
        (
            "INSERT INTO numbers VALUES ((SELECT MIN(id) FROM other), 'a')",
            true,
        ),
        (
            "INSERT INTO numbers WITH src AS (SELECT 1) VALUES (1, 'a')",
            true,
        ),
    ] {
        let statement = mutation_statement(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert_eq!(has_insert_query_source(&statement), expected, "{sql}");
    }
}

fn encoded() -> impl futures::Stream<Item = Result<arrow_flight::FlightData, tonic::Status>> + Send
{
    use futures::StreamExt;
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from_iter_values(0..2500))],
    )
    .unwrap();
    FlightDataEncoderBuilder::new()
        .with_schema(schema)
        .build(futures::stream::iter([Ok(batch)]))
        .map(|r| r.map_err(tonic::Status::from))
}
#[tokio::test]
async fn standard_decoder_ingests_with_rollover_and_protects_failed_uploads() {
    let (_dir, catalog) = catalog().await;
    catalog.create_database("erica", true).await.unwrap();
    let options = WriteOptions {
        max_rows_per_file: Some(1000),
        ..Default::default()
    };
    assert_eq!(
        ingest(&catalog, "numbers", options, 1_000_000, encoded())
            .await
            .unwrap(),
        2500
    );
    assert_eq!(catalog.table("numbers").await.unwrap().fragment_count(), 3);
    assert!(ingest(&catalog, "numbers", options, 1_000_000, encoded())
        .await
        .is_err());
    assert_eq!(
        ingest(&catalog, "oversized", options, 10, encoded())
            .await
            .unwrap_err()
            .code(),
        tonic::Code::ResourceExhausted
    );
    use futures::StreamExt;
    let interrupted = encoded().chain(futures::stream::iter([Err(tonic::Status::cancelled(
        "disconnected",
    ))]));
    assert!(
        ingest(&catalog, "interrupted", options, 1_000_000, interrupted)
            .await
            .is_err()
    );
    assert!(ingest(
        &catalog,
        "empty",
        options,
        1_000_000,
        futures::stream::empty()
    )
    .await
    .is_err());
    assert_eq!(catalog.table_names().await.unwrap(), ["numbers"]);
    assert!(write_options(&[("unknown".into(), "1".into())].into()).is_err());
    assert!(write_options(&[("max_rows_per_file".into(), "0".into())].into()).is_err());
}
