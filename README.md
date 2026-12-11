# rusty-lake

## Introduction

rusty-lake is a Rust lakehouse for **SQL analytics, full-text search, and vector search** in one warehouse. It stores tables in the [Lance format](https://lance.org/), plans SQL with [Apache DataFusion](https://datafusion.apache.org/), and distributes work with [Apache Ballista](https://datafusion.apache.org/ballista/). Applications connect through [Apache Arrow Flight SQL](https://arrow.apache.org/docs/format/FlightSql.html).

The server accepts SQL and manages the catalog. The scheduler assigns tasks to executors, which read and write Lance data. Use a local directory for development or an S3-compatible bucket for shared storage. PostgreSQL can hold accounts, durable write records, and cached embeddings; analytical tables stay in Lance.

## Features

| Feature | What you can do | Guide |
| --- | --- | --- |
| SQL and storage | Create root or nested tables and views, ingest Arrow data, insert and delete rows, and run distributed joins, aggregations, and window queries. | [Query and load data](docs/SQL.md) |
| Search and embeddings | Run BM25 text search with optional fuzziness, exact or indexed approximate vector search, and optional batched embedding generation. | [Search and embeddings](docs/SEARCH.md) |
| Users and access | Sign in over TLS, manage accounts, and opt into the **authorization preview** for namespace, table, and view grants. | [Users and access](docs/ACCESS.md) |
| Recovery and maintenance | Check interrupted writes, retry with a stable request ID, compact or sort eligible tables, and preview offline cleanup. | [Operate the warehouse](docs/OPERATIONS.md) |
| Extension APIs | Embed the server in a Rust application and add SQL functions, read-only sources, or providers through public APIs. | [Embed the server](docs/architecture/EMBEDDING_FRONTEND.md) · [Extend SQL and runtime](docs/architecture/QUERY_EXTENSIONS.md) |

rusty-lake does not implement general multi-statement transactions, `UPDATE`, upserts, or general `ALTER TABLE`. Index and table maintenance are manual.

## Installation

With Docker Engine and Compose, run `docker compose up --build -d --wait` from the source checkout. The [Docker guide](docs/DOCKER.md) covers the first query, persistent volumes, and a protected deployment.

To install from source instead, install Rust **1.98 or newer**, a native compiler/linker, and the Protocol Buffers compiler (`protoc`) with the standard `.proto` files. From the repository root, build matching server, scheduler, executor, and client binaries:

```sh
cargo build --locked --workspace
```

Follow the [setup guide](docs/SETUP.md) to run the binaries locally or use shared storage with PostgreSQL. See the [configuration reference](docs/CONFIGURATION.md) for settings and defaults, and [Users and access](docs/ACCESS.md) before exposing the server to other hosts. See the [changelog](CHANGELOG.md) for release notes.

## Examples

With the local services running and no existing `events` table:

```sh
./target/debug/client-cli --update 'CREATE TABLE events (id BIGINT, kind VARCHAR)'
./target/debug/client-cli --update "INSERT INTO events VALUES (1, 'created'), (2, 'updated')"
./target/debug/client-cli 'SELECT kind, COUNT(*) AS total FROM events GROUP BY kind ORDER BY kind'
./target/debug/client-cli --interactive
```

In the interactive client, end statements with `;` and type `\q` on its own line to quit. For applications, see the [Python ADBC and Arrow examples](docs/SQL.md#connect-with-python-adbc). For the component layout and source map, see the [architecture guide](docs/architecture/README.md).
