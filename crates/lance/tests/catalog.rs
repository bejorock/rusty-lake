use std::sync::Arc;

use datafusion::{
    arrow::{
        array::Int64Array,
        datatypes::{DataType, Field, Schema},
        ipc::writer::StreamWriter,
        record_batch::RecordBatch,
    },
    prelude::{SessionConfig, SessionContext},
};
use lance::LanceCatalog;

fn ipc(ids: Vec<i64>) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch =
        RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(ids))]).unwrap();
    let mut writer = StreamWriter::try_new(Vec::new(), &schema).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
    writer.into_inner().unwrap()
}

#[tokio::test]
async fn explicit_catalogs_register_only_their_own_tables() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    let mut contexts = Vec::new();
    for (root, scope, exclusive, value) in [
        (a.path(), "warehouse-a", "only_a", 11),
        (b.path(), "warehouse-b", "only_b", 22),
    ] {
        let catalog = Arc::new(
            LanceCatalog::open_scoped(root.to_str().unwrap(), scope, Default::default())
                .await
                .unwrap(),
        );
        catalog.create_database("erica", false).await.unwrap();
        let database = catalog.for_database("erica").await.unwrap();
        database
            .create_table("orders", ipc(vec![value]))
            .await
            .unwrap();
        database
            .create_table(exclusive, ipc(vec![value]))
            .await
            .unwrap();
        assert_eq!(
            database.table_names().await.unwrap(),
            vec![exclusive, "orders"]
        );
        let ctx = SessionContext::new_with_config(
            SessionConfig::new().with_default_catalog_and_schema("erica", "public"),
        );
        catalog.register(&ctx).await.unwrap();
        assert!(ctx.sql("SELECT id FROM orders").await.is_ok());
        contexts.push(ctx);
    }
    assert!(contexts[0]
        .sql("SELECT id FROM erica.public.only_b")
        .await
        .is_err());
    assert!(contexts[1]
        .sql("SELECT id FROM erica.public.only_a")
        .await
        .is_err());
    // The scope must be retained by database handles and the registered provider.
    // A local session without a resolver may plan the query but must not read it.
    let query = contexts[0].sql("SELECT id FROM orders").await.unwrap();
    let err = query.collect().await.unwrap_err();
    assert!(
        err.to_string().contains("Lance scan storage denied"),
        "{err}"
    );
}

#[tokio::test]
async fn scoped_catalog_rejects_missing_credentials_before_opening_s3() {
    let error = LanceCatalog::open_scoped("s3://fixture/warehouse", "test", Default::default())
        .await
        .unwrap_err();
    assert!(error
        .to_string()
        .contains("requires explicit region, endpoint and static keys"));
}

#[tokio::test]
async fn namespace_catalog_lifecycle_and_name_resolution() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_str().unwrap();
    let catalog = Arc::new(LanceCatalog::open(root).await.unwrap());
    catalog.create_database("erica", true).await.unwrap();
    assert!(catalog.table_names().await.unwrap().is_empty());
    catalog
        .create_table("events", ipc(vec![1, 2, 3]))
        .await
        .unwrap();
    catalog
        .create_table("users", ipc(vec![2, 3]))
        .await
        .unwrap();
    assert!(catalog.create_table("events", ipc(vec![99])).await.is_err());
    assert_eq!(
        catalog.table_names().await.unwrap(),
        vec!["events", "users"]
    );
    assert!(catalog.table("missing").await.is_err());
    assert!(catalog.table("../escape").await.is_err());
    // Reconnect: names and locations persist in the official namespace manifest.
    let reopened = Arc::new(LanceCatalog::open(root).await.unwrap());
    let ctx = SessionContext::new_with_config(
        SessionConfig::new()
            .with_default_catalog_and_schema("erica", "public")
            .with_information_schema(true),
    );
    reopened.register(&ctx).await.unwrap();
    let rows = ctx
        .sql("SELECT e.id FROM events e JOIN erica.public.users u ON e.id = u.id ORDER BY e.id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let values: Vec<i64> = rows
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
    assert_eq!(values, vec![2, 3]);
    let schema = ctx.catalog("erica").unwrap().schema("public").unwrap();
    let a = schema.table("events").await.unwrap().unwrap();
    let b = schema.table("events").await.unwrap().unwrap();
    assert!(Arc::ptr_eq(&a, &b));
    catalog.drop_table("events").await.unwrap();
    assert_eq!(reopened.table_names().await.unwrap(), vec!["users"]);
    assert!(reopened.table("events").await.is_err());
    catalog.drop_table("users").await.unwrap();
    assert!(reopened.table_names().await.unwrap().is_empty());
    assert!(dir.path().join("__manifest").exists());
}
