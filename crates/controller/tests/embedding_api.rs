//! Public API tests compile as a consumer of the library, not as part of it.
use controller::{FrontendAuth, FrontendConfig, FrontendServer};

#[tokio::test]
async fn non_loopback_requires_auth_before_opening_warehouse() {
    let mut config = FrontendConfig::new("unsupported://must-not-open");
    config.flight_bind = ([0, 0, 0, 0], 0).into();
    let error = FrontendServer::start(config)
        .await
        .err()
        .expect("must reject");
    assert!(error.to_string().contains("may bind only to loopback"));
}

#[tokio::test]
async fn password_auth_requires_tls_even_on_loopback() {
    let mut config = FrontendConfig::new("unsupported://must-not-open");
    config.auth = FrontendAuth::PasswordFile("missing-test-users".into());
    let error = FrontendServer::start(config)
        .await
        .err()
        .expect("must reject");
    assert_eq!(error.to_string(), "Password authentication requires TLS");
}

#[tokio::test]
async fn invalid_session_limits_are_rejected() {
    let mut config = FrontendConfig::new("unsupported://must-not-open");
    config.auth_session_ttl_seconds = 0;
    let error = FrontendServer::start(config)
        .await
        .err()
        .expect("must reject");
    assert_eq!(error.to_string(), "Invalid authentication session limits");
}
