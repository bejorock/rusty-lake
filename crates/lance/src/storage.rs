use std::collections::HashMap;

/// Process-local storage settings. Credentials never enter serialized query plans.
/// Set these variables independently on frontend, scheduler and every executor.
pub fn storage_options() -> HashMap<String, String> {
    let mut options = HashMap::new();
    for (env, key) in [
        ("S3_ENDPOINT", "endpoint"),
        ("S3_REGION", "region"),
        ("S3_ACCESS_KEY_ID", "access_key_id"),
        ("S3_SECRET_ACCESS_KEY", "secret_access_key"),
        ("S3_SESSION_TOKEN", "session_token"),
        ("S3_ALLOW_HTTP", "allow_http"),
    ] {
        if let Ok(value) = std::env::var(env) {
            options.insert(key.to_owned(), value);
        }
    }
    options.insert("virtual_hosted_style_request".into(), "false".into());
    options.insert("connect_timeout".into(), "5s".into());
    options.insert("timeout".into(), "30s".into());
    options
}
