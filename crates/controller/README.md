# `controller`

The reusable Rust library for rusty-lake's Arrow Flight SQL server. The public [`server`](../server/Cargo.toml) executable and future downstream hosts use the same library; command-line flags and terminal I/O stay in the executable.

Use `FrontendConfig` and `FrontendServer` to serve **one configured warehouse** on a caller-supplied Tokio runtime. Run a matching Ballista scheduler and executor, and provide a Lance catalog root and durable control state. The library retains the OSS server's TLS and authentication requirements, write ownership and recovery checks, and standard Flight SQL interface. `maintenance` and `users` expose operator actions to trusted host code; they do not grant new privileges to Flight clients.

See [Embedding the server](../../docs/architecture/EMBEDDING_FRONTEND.md) for a Cargo dependency and startup example, and [Extending SQL](../../docs/architecture/QUERY_EXTENSIONS.md) for the supported hooks.
