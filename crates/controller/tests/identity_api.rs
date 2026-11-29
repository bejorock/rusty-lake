//! Public startup boundary; unsupported modes must fail before opening storage.
use controller::{FrontendAuth, FrontendConfig, FrontendServer, IdentityProvider, QueryExtensions};

struct RejectAll;

#[tonic::async_trait]
impl IdentityProvider for RejectAll {
    async fn authenticate(&self, _: &str, _: &str) -> anyhow::Result<Option<uuid::Uuid>> {
        Ok(None)
    }
}

async fn start_error(config: FrontendConfig) -> String {
    FrontendServer::start_with_identity_provider(config, QueryExtensions::new(), RejectAll)
        .await
        .err()
        .expect("unsupported config must fail before startup")
        .to_string()
}

#[tokio::test]
async fn downstream_identity_requires_protected_managed_tls() {
    let mut config = FrontendConfig::new("unsupported://must-not-open");
    let expected =
        "Identity providers require managed accounts and protected warehouse authorization";
    assert_eq!(start_error(config).await, expected);

    config = FrontendConfig::new("unsupported://must-not-open");
    config.auth = FrontendAuth::Managed;
    assert_eq!(start_error(config).await, expected);

    config = FrontendConfig::new("unsupported://must-not-open");
    config.auth = FrontendAuth::Managed;
    config.namespace_authorization_preview = true;
    assert_eq!(
        start_error(config).await,
        "Password authentication requires TLS"
    );
}
