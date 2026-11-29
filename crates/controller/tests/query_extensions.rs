use std::sync::Arc;

use controller::QueryExtensions;
use datafusion::{
    arrow::datatypes::DataType,
    logical_expr::{create_udf, Volatility},
};
use query_runtime::ExecutionExtensions;

#[test]
fn configuration_rejects_builtin_names() {
    let udf = create_udf(
        "embed",
        vec![DataType::Utf8],
        DataType::Utf8,
        Volatility::Immutable,
        Arc::new(|args| Ok(args[0].clone())),
    );
    let result = ExecutionExtensions::new().with_scalar_udf(udf);
    assert!(result.is_err(), "the builtin name must be reserved");

    assert!(QueryExtensions::new()
        .with_catalog("__erica_root", |_| async { Ok(None) })
        .is_err());
    assert!(QueryExtensions::new()
        .with_table_function("fts_search", |_| async { Ok(None) })
        .is_err());
    let bundle = QueryExtensions::new()
        .with_catalog("partner", |_| async { Ok(None) })
        .unwrap();
    assert!(bundle
        .with_catalog("partner", |_| async { Ok(None) })
        .is_err());
}

#[test]
fn store_origins_cannot_embed_credentials_or_replace_local_files() {
    for url in [
        "file:///",
        "partner://user:fixture-password@host/",
        "partner://host/private?token=fixture-secret",
    ] {
        let error = ExecutionExtensions::new()
            .with_object_store(url, || unreachable!())
            .unwrap_err();
        assert!(!error.to_string().contains("fixture-"));
    }
    let bundle = ExecutionExtensions::new()
        .with_object_store("partner://fixture", || unreachable!())
        .unwrap();
    assert!(bundle
        .with_object_store("partner://fixture/", || unreachable!())
        .is_err());
}
