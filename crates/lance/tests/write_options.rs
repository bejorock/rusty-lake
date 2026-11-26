use datafusion::{
    arrow::{
        array::Int64Array,
        datatypes::{DataType, Field, Schema},
        ipc::{reader::StreamReader, writer::StreamWriter},
        record_batch::RecordBatch,
    },
    prelude::{SessionConfig, SessionContext},
};
use lance::{LanceCatalog, WriteOptions};
use std::{io::Cursor, sync::Arc};

fn reader() -> StreamReader<Cursor<Vec<u8>>> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from_iter_values(0..8500))],
    )
    .unwrap();
    let mut writer = StreamWriter::try_new(Vec::new(), &schema).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
    StreamReader::try_new(Cursor::new(writer.into_inner().unwrap()), None).unwrap()
}

#[tokio::test]
async fn configured_rollover_preserves_rows_and_rejects_invalid_options() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(
        LanceCatalog::open(dir.path().to_str().unwrap())
            .await
            .unwrap(),
    );
    catalog.create_database("erica", true).await.unwrap();
    for options in [
        WriteOptions {
            max_rows_per_file: Some(0),
            ..Default::default()
        },
        WriteOptions {
            max_bytes_per_file: Some(0),
            ..Default::default()
        },
    ] {
        assert!(catalog
            .create_from_reader("bad", reader(), options)
            .await
            .is_err());
    }
    assert!(catalog.table_names().await.unwrap().is_empty());
    let options = WriteOptions {
        max_rows_per_file: Some(1000),
        ..Default::default()
    };
    catalog
        .create_from_reader("numbers", reader(), options)
        .await
        .unwrap();
    let table = catalog.table("numbers").await.unwrap();
    assert!(table.fragment_count() >= 9);
    assert!(catalog
        .create_from_reader("numbers", reader(), options)
        .await
        .is_err());
    let ctx = SessionContext::new_with_config(
        SessionConfig::new().with_default_catalog_and_schema("erica", "public"),
    );
    catalog.register(&ctx).await.unwrap();
    let batches = ctx
        .sql("SELECT COUNT(*) AS n, SUM(id) AS total FROM numbers")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let batch = &batches[0];
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        8500
    );
    assert_eq!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        36120750
    );
    catalog.drop_table("numbers").await.unwrap();
}
