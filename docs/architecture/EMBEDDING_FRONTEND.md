# Embedding the server

[`controller`](../../crates/controller/Cargo.toml) is the reusable Flight SQL library. The [`server`](../../crates/server/Cargo.toml) executable reads environment and command-line settings and delegates serving and offline operator actions to `controller`. A separate Rust application can depend on the library directly without invoking or copying the executable.

## Use it from another Cargo package

During development, use a path dependency on `crates/controller`. For a reproducible Git dependency, pin a revision containing the library:

```toml
[dependencies]
controller = { git = "https://github.com/bejorock/rusty-lake.git", rev = "<repository-commit>" }
anyhow = "1"
tokio = { version = "1", features = ["macros", "rt-multi-thread", "signal"] }

# Match the workspace's debug/test profile setting. Cargo uses only
# the root project's profile settings, not the settings of dependencies.
[profile.dev.package.datafusion-proto]
opt-level = 1
```

The host owns its entry point, startup configuration, and shutdown:

```rust,no_run
use controller::{FrontendConfig, FrontendServer};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut config = FrontendConfig::new("/path/to/local/warehouse");
    config.state_dir = "/path/to/local/control-state".into();
    config.scheduler = "df://127.0.0.1:51050".into();

    let server = FrontendServer::start(config).await?;
    println!("Flight SQL is listening on {}", server.local_addr()?);
    server.serve(async {
        let _ = tokio::signal::ctrl_c().await;
    }).await
}
```

Start a matching scheduler and executor as usual. The default listener is loopback and does not require a password. For managed accounts, set `config.auth` to `FrontendAuth::Managed`, supply `config.control_database`, the PostgreSQL connection settings, and `config.tls`. A password-verifier file is also supported. Configure storage access for the frontend and executors as described in [Setup](../SETUP.md).

For downstream SQL functions, catalogs, and read-only connectors, see [the query extension contract](QUERY_EXTENSIONS.md) and its standalone Cargo demo.

This API serves **one configured warehouse** and retains the server's authentication and write-control checks. For custom worker and scheduler startup, use [`query-runtime`](QUERY_EXTENSIONS.md) from the same revision.
