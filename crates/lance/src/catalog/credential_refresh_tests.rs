use super::options::ScopedStorage;
use std::collections::HashMap;

#[tokio::test]
async fn opening_an_existing_scope_cannot_bootstrap_a_missing_manifest() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_str().unwrap();
    assert!(
        super::LanceCatalog::open_existing_scoped(root, "cold", HashMap::new())
            .await
            .is_err()
    );
    assert!(!tmp.path().join("__manifest").exists());
    let original = std::sync::Arc::new(
        super::LanceCatalog::open_scoped(root, "cold", HashMap::new())
            .await
            .unwrap(),
    );
    let a = original.scoped_snapshot().await.unwrap();
    let (_, b) = super::LanceCatalog::open_existing_scoped(root, "cold", HashMap::new())
        .await
        .unwrap();
    assert_eq!((a.generation(), a.version()), (b.generation(), b.version()));
}

#[test]
fn refreshing_a_scoped_connection_may_only_change_credential_fields() {
    let base = HashMap::from([
        (
            "aws_endpoint_url_s3".to_owned(),
            "https://a.example".to_owned(),
        ),
        ("aws_region".into(), "east".into()),
        ("aws_access_key_id".into(), "fixture-id".into()),
        ("aws_secret_access_key".into(), "fixture-secret".into()),
    ]);
    let settings = |scope: &str, values: HashMap<String, String>| {
        ScopedStorage::new("s3://example/catalog", scope, values).unwrap()
    };
    let original = settings("bound", base.clone());
    let mut next = base.clone();
    next.insert("aws_access_key_id".into(), "replacement".into());
    next.insert("aws_secret_access_key".into(), "replacement-secret".into());
    next.insert("aws_session_token".into(), "replacement-token".into());
    assert!(original.same_location_and_options(&settings("bound", next.clone())));
    assert!(!original.same_location_and_options(&settings("other", next.clone())));
    for (field, value) in [
        ("aws_endpoint_url_s3", "https://elsewhere.example"),
        ("aws_region", "west"),
        ("aws_allow_invalid_certificates", "true"),
    ] {
        let mut changed = next.clone();
        changed.insert(field.into(), value.into());
        assert!(!original.same_location_and_options(&settings("bound", changed)));
    }
}
