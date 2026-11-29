# Changelog

## v0.1.1

- Apply the configured warehouse read policy to `INSERT … SELECT` sources, so an account cannot copy rows from a source that the policy denies. Destination permissions and plain `INSERT … VALUES` are unchanged.

## v0.1.0

First source release of **rusty-lake**.

- Run SQL joins, aggregations, and window queries over Lance tables with DataFusion and Ballista. Connect using Arrow Flight SQL, the interactive CLI, or an ADBC client.
- Create nested namespaces, tables, and views; ingest Arrow data; and use SQL inserts and deletes.
- Use BM25 full-text search, exact vector search, and approximate vector search with manually managed indexes. Optional SQL embeddings use a shared PostgreSQL cache.
- Manage TLS logins and users. The opt-in authorization preview adds role-based namespace, table, and view grants and ownership.
- Track and reconcile uncertain writes, compact or sort eligible tables, and preview offline cleanup.
- Embed the server or add SQL functions, read-only sources, codecs, and providers through the public Rust APIs.

See [Setup](docs/SETUP.md), [Configuration](docs/CONFIGURATION.md), and the links in the [README](README.md) to get started.

The name change does not migrate existing warehouses. Keep the same catalog root, PostgreSQL schemas, environment variables, and durable control state when upgrading an existing deployment. The bundled embedding crate is now `rusty-lake-embedding`; the `server`, `scheduler`, `executor`, and `client-cli` commands are unchanged.
