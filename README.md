# erica-lake

Lance tables in MinIO, queried through Ballista, with **one Arrow Flight SQL endpoint** for queries, table management and ingestion. There is no REST server.

```text
client-cli / ADBC / Flight SQL client
                  ↓
       frontend · Flight SQL :50060
          ├─ queries / SQL INSERT / DELETE → Ballista → executor(s) → Lance / MinIO
          └─ CREATE / DROP / Arrow ingest → Lance Directory Namespace + writer
```

## Components and versions

- `crates/frontend`: standard Flight SQL service using the official Rust `arrow-flight` crate's `FlightSqlService`, metadata builders, decoder and encoder; served with Tonic.
- `crates/scheduler`: Ballista scheduler with the shared Lance codecs.
- `crates/executor`: Ballista executor with those same codecs.
- `crates/lance`: official namespace adapter, DataFusion catalog/schema providers, fragment-partitioned scans, and logical/physical codecs. Upstream Lance is imported as `lance_sdk`.
- `crates/client-cli`: a separate network client using the official Rust Flight SQL client; no Lance or storage credentials required.

Locked versions: **Ballista 54.1.0, DataFusion 54.2.0, Lance 14.0.3, Arrow 58, arrow-flight 58.4.2**. Rust **1.94+** is required. Do not mix these services with installed Ballista 55 binaries.

## Build and test

```sh
cargo build --workspace --locked
cargo test --workspace --locked
cargo clippy --workspace --all-targets --locked -- -D warnings
```

No Docker, generated application directory, custom installation path or wrapper is needed. Run services directly; in Pi use a separate `bg_task` for each service, not for builds.

## MinIO configuration

Set credentials on the frontend and every executor. The scheduler does not need storage credentials for this provider. Credentials are never serialized into query plans.

```sh
export S3_ENDPOINT=http://YOUR_MINIO_HOST:9000
export S3_REGION=us-east-1
export S3_ACCESS_KEY_ID=YOUR_ACCESS_KEY
export S3_SECRET_ACCESS_KEY=YOUR_SECRET_KEY
export S3_ALLOW_HTTP=true
# Optional: S3_SESSION_TOKEN
```

Use HTTPS outside trusted development networks. Path-style S3 addressing is enabled. Create the bucket beforehand; Lance manages catalog/table objects beneath the root. All workers must reach the same storage. A local filesystem root works only when all relevant processes can access the same paths.

## Start

Run separately:

```sh
./target/debug/scheduler \
  --bind-host 127.0.0.1 --external-host 127.0.0.1 --bind-port 51050

./target/debug/executor \
  --bind-host 127.0.0.1 --external-host 127.0.0.1 \
  --scheduler-host 127.0.0.1 --scheduler-port 51050 \
  --bind-port 51051 --bind-grpc-port 51052 --concurrent-tasks 1

# Optional second worker on this machine:
./target/debug/executor \
  --bind-host 127.0.0.1 --external-host 127.0.0.1 \
  --scheduler-host 127.0.0.1 --scheduler-port 51050 \
  --bind-port 51061 --bind-grpc-port 51062 --concurrent-tasks 1

./target/debug/frontend \
  --catalog-root s3://erica-lake/warehouse \
  --flight-bind 127.0.0.1:50060
```

Frontend options: `--catalog-root`, `--scheduler` (default `df://127.0.0.1:51050`), `--flight-bind`, `--max-upload-bytes` (default 4 GiB). Environment alternatives: `LANCE_CATALOG_ROOT`, `BALLISTA_SCHEDULER`. The former HTTP `--bind` option and REST port 8080 are removed. Remote workers need appropriate advertised addresses and trusted networking.

## Query and management through Flight SQL

### Database and schemas

The default SQL database/catalog is **`erica`** and default schema is **`public`**. Databases are persisted first-level Lance namespaces; schemas are second-level namespaces. Startup idempotently creates `erica` and `erica.public`. Discovery registers every persisted database as a DataFusion catalog and exposes it through standard Flight SQL catalog metadata.

```text
SQL name                       Lance identifier
 erica.public.events           ["erica", "public", "events"]
 sales.public.orders           ["sales", "public", "orders"]
 sales.analytics.events        ["sales", "analytics", "events"]
```

Namespace/table storage locations are managed by Lance (including generated hash prefixes); they are not inferred from manually created MinIO folders. Database records and schema records live in the catalog's `__manifest` table. The new three-level layout starts at **`s3://erica-lake/warehouse`**. Former roots `s3://erica-lake/erica` and `s3://erica-lake/catalog` remain untouched and are not loaded. There is no automatic layout migration: do not point this version at an older schema-only root.

```sh
cargo run --locked -p client-cli -- --update 'CREATE DATABASE sales'
cargo run --locked -p client-cli -- --update 'CREATE SCHEMA sales.analytics'
cargo run --locked -p client-cli -- --update \
  'CREATE TABLE sales.analytics.orders (id BIGINT)'
cargo run --locked -p client-cli -- --update \
  'INSERT INTO sales.analytics.orders VALUES (1), (2)'
cargo run --locked -p client-cli -- 'SELECT * FROM sales.analytics.orders'
cargo run --locked -p client-cli -- --update 'DROP TABLE sales.analytics.orders'
cargo run --locked -p client-cli -- --update 'DROP SCHEMA sales.analytics'
cargo run --locked -p client-cli -- --update 'DROP DATABASE sales'
```

`CREATE DATABASE` automatically creates its `public` schema. `IF NOT EXISTS` repairs a missing default schema after a partial initialization. `DROP DATABASE [IF EXISTS]` is restrictive: remove all tables and user-created schemas first; the implementation removes the empty default `public` namespace. The default database `erica` cannot be dropped. Location/owner/replacement/CASCADE clauses are unsupported. Database initialization and deletion use multiple namespace commits, **not** an atomic multi-object transaction; failed operations may require inspection/retry. Concurrent namespace lifecycle operations have not been certified.

Unqualified names still resolve to **`erica.public`**. Use `database.schema.table` for other databases. `USE`, per-client database selection, permissions and resource isolation are not implemented; database names provide organization, not a security boundary.

```sh
cargo run --locked -p client-cli -- --update 'CREATE SCHEMA analytics'
cargo run --locked -p client-cli -- --update \
  'CREATE TABLE erica.analytics.events (id BIGINT)'
cargo run --locked -p client-cli -- --update \
  'INSERT INTO analytics.events VALUES (1), (2)'
cargo run --locked -p client-cli -- 'SELECT * FROM erica.analytics.events'
cargo run --locked -p client-cli -- --update 'DROP TABLE analytics.events'
cargo run --locked -p client-cli -- --update 'DROP SCHEMA analytics'
```

`CREATE SCHEMA IF NOT EXISTS` and `DROP SCHEMA IF EXISTS` are supported. Drop is restrictive: nonempty namespaces are rejected, and CASCADE is unsupported. `public` cannot be dropped. `system` and `information_schema` are reserved virtual SQL schemas, not user Lance namespaces. A target schema must already exist before table creation/ingestion. Names use ASCII letters, digits and underscores. The exposed hierarchy is database → schema → table; deeper arbitrary namespace hierarchies are not exposed.

The pinned Lance SDK does not honor namespace `ExistOk`/`Skip` modes in its manifest implementation. The adapter handles only the corresponding **typed** already-exists/not-found errors for SQL IF semantics; other errors propagate. It never overwrites the default namespace on restart.

### Query

```sh
cargo run --locked -p client-cli -- 'SELECT * FROM events ORDER BY id'
cargo run --locked -p client-cli -- 'SELECT 1 AS value'
```

Default client endpoint: `http://127.0.0.1:50060`. Set `FLIGHT_SQL_URI` for another endpoint. Query results stream as typed Arrow batches, without collecting the complete result or converting to JSON in the frontend. SQL parsing and table resolution happen server-side; Ballista schedules execution.

### Create and drop tables

DDL uses the standard **`CommandStatementUpdate`**, or **`CommandPreparedStatementUpdate`** for prepared DDL. Use update execution, not query execution:

```sh
cargo run --locked -p client-cli -- --update \
  'CREATE TABLE measurements (id BIGINT NOT NULL, label VARCHAR)'

cargo run --locked -p client-cli -- --update \
  'DROP TABLE measurements'
```

`CREATE TABLE IF NOT EXISTS` and `DROP TABLE IF EXISTS` are supported. Creates persist an empty Lance dataset and catalog entry, not a DataFusion in-memory table. Drop is **destructive**, not just unregistering an alias. Successful DDL returns affected rows `0`.

For table DDL, schema-only `CREATE TABLE` and single-table `DROP TABLE` are implemented. Unsupported modifiers fail instead of silently being ignored: CTAS, replacement, temporary tables, defaults, constraints and `DROP ... CASCADE`. `NOT NULL` column declarations are accepted. Writable tables are in persisted databases and schemas (default `erica.public`); names use ASCII letters, digits and underscores. SQL INSERT and DELETE are supported through Ballista as described below. ALTER TABLE and UPDATE remain unsupported.

### SQL INSERT and DELETE

Use the same standard Flight SQL update methods for row mutations:

```sh
cargo run --locked -p client-cli -- --update \
  "INSERT INTO measurements (id, label) VALUES (1, 'first'), (2, NULL)"

cargo run --locked -p client-cli -- --update \
  'INSERT INTO measurements (id, label) SELECT id, label FROM another_table WHERE id > 10'

cargo run --locked -p client-cli -- --update \
  'DELETE FROM measurements WHERE id = 2'
```

`INSERT` appends to an existing table; it does not create or overwrite one. Column lists, DataFusion casts/expressions, nullable omitted columns, `VALUES` and query inputs are supported. `DELETE` supports a predicate or no predicate (which deletes all rows). Successful operations return the affected-row count. Empty inserts and no-match deletes return zero. `RETURNING`, overwrite, conflict clauses, joined/USING deletes, UPDATE and ALTER are not supported. Invalid/unsupported forms fail instead of silently ignoring modifiers.

**Both SQL mutations go through the Ballista planner and executors.** DataFusion's `TableProvider::insert_into` / `delete_from` hooks produce a serializable `LanceMutation` physical plan. For INSERT, upstream scans and computation can run on multiple workers; the input is gathered to one worker that writes uncommitted Lance fragments and commits once. For DELETE, a single executor evaluates the predicate over the pinned dataset and commits Lance deletion metadata. DELETE is therefore executor-side, **not yet fragment-parallel across workers**. No SQL row mutation writes from the frontend.

The commit coordinator uses Lance's uncommitted write/delete and commit APIs. A documented `CommitHandler` adapter restricts the commit to the next version of the pinned snapshot, delegating the actual atomic write to Lance's conditional-put handler for S3/MinIO or rename handler for local storage. A concurrent change causes a conflict instead of rebasing the operation onto new data. Replan and retry explicitly; do not blindly retry ambiguous failures.

Each physical mutation has a stable random ID, persisted with the affected-row count in Lance transaction properties. Re-executing that same physical plan after its commit reads the fixed committed version and returns the stored count instead of appending/deleting again. Per-attempt transaction UUIDs remain unique. This is **task-plan replay protection**, not a persistent client request idempotency API: resubmitting the SQL creates a new operation. Simultaneous task attempts may fail with a conflict; transaction-history cleanup can prevent replay recognition. Retain required versions and transaction files. Failed attempts can leave unreferenced data/deletion files; repair/cleanup is not automatic. No-op mutations currently commit a new version to record replay identity.

Prepared mutations are validated during preparation and replanned against a fresh catalog at each update execution; unlike prepared SELECT plans, they do not pin a write snapshot at preparation. Bound parameters and multi-statement transactions remain unsupported.

### Discovery and describe

Standard Flight SQL metadata supports catalogs, schemas, table types, and tables including Arrow schemas and name filters. SQL discovery is also available:

```sh
cargo run --locked -p client-cli -- \
  "SELECT table_name, column_name, data_type FROM information_schema.columns WHERE table_schema='public' ORDER BY table_name, ordinal_position"

cargo run --locked -p client-cli -- \
  'SELECT table_schema, table_name, version, fragments FROM erica.system.tables'
```

**Version and fragment count are not standard Flight SQL metadata fields.** They are exposed as a SQL-readable system view using ordinary Flight SQL queries, not proprietary RPCs or custom fields. These are discovery-time observations, not a database-wide transactional snapshot. Opening a query session currently resolves storage metadata for all catalog tables to build this view.

### Bulk creation

The standard **`CommandStatementIngest`** streams Arrow batches to the same endpoint. This is create-only, matching the former REST ingestion behavior:

```sh
cargo run --locked -p client-cli -- --ingest readings readings.arrow 1000
```

The client accepts `TABLE`, `SCHEMA.TABLE`, or `DATABASE.SCHEMA.TABLE` as the target. For example, `--ingest analytics.readings readings.arrow 1000` creates in the existing `analytics` namespace.

The input is an Arrow IPC **stream file**. The optional final argument sets `max_rows_per_file`; omit it for Lance defaults. The server accepts these standard ingest fields:

- `table`, optional `catalog` (default `erica`) and `schema` (default `public`); the database and schema must already exist.
- `table_definition_options`: `if_not_exist=CREATE`, `if_exists=FAIL`.
- Backend-specific `options` map: `max_rows_per_file`, `max_bytes_per_file` (positive integers). This uses the protocol's existing extension map; it is not a custom Flight action.

Existing names fail; append, replacement, temporary tables and transactions are rejected. Unknown options are rejected. Success returns the ingested row count in the standard `DoPutUpdateResult` through the library.

A 1,000-row file cap is for distribution tests, **not** a production recommendation. Defaults remain upstream Lance's 1,048,576 rows per file, 1,024 rows per group and soft 90 GiB byte limit. A smaller row/file limit also reduces the row-group limit. Row groups are not query partitions; byte rollover is a soft boundary.

The server uses the official Flight decoder, spools validated batches to a private temporary IPC file, then invokes Lance's namespace-aware writer. This avoids retaining the entire upload in RAM and prevents interrupted/invalid input from committing partial uploads. Memory still depends on batch size and writer/decoder buffers. Scratch disk holds the complete upload; ingestion is not resumable or distributed. The 4 GiB bound counts incoming Flight header/body/application-metadata bytes, not gRPC framing, decompressed memory or spool size. Tonic also limits an individual incoming message to 64 MiB.

**JSON has no standard Flight SQL ingestion representation.** The former JSON-over-REST request is removed. Clients should convert JSON rows to Arrow batches and ingest them; no custom JSON RPC was added.

Failures during the subsequent namespace/storage write can still leave a declared entry or unreferenced files. Automatic cleanup/repair and safe overwrite retries are not implemented.

### ADBC Python client

Install `adbc-driver-flightsql` and `pyarrow`, or use `uv run --no-project --with adbc-driver-flightsql --with pyarrow python ...`:

```python
import adbc_driver_flightsql.dbapi as db
import pyarrow as pa

with db.connect("grpc://127.0.0.1:50060", autocommit=True) as conn:
    with conn.cursor() as cur:
        # DBAPI execute() uses query execution; use the underlying standard
        # update operation for DDL rather than assuming SQL-text dispatch.
        cur.adbc_prepare("CREATE TABLE demo (id BIGINT)")
        cur.adbc_statement.execute_update()
        cur.adbc_prepare("DROP TABLE demo")
        cur.adbc_statement.execute_update()

        cur.adbc_ingest("demo", pa.table({"id": [1, 2]}), mode="create")
        cur.execute("SELECT * FROM demo ORDER BY id")
        print(cur.fetch_arrow_table())
        cur.adbc_prepare("DROP TABLE demo")
        cur.adbc_statement.execute_update()
```

Configure autocommit: there are no Flight SQL transactions. Standard metadata is also available via ADBC `adbc_get_objects`.

## Execution and handle semantics

- Lance's Directory Namespace persists catalog metadata independently of the frontend.
- Table lookup pins the latest immutable version on first use per query. Repeated references reuse that provider. This is per-table pinning, not multi-table transactional consistency.
- Serialized scans contain URI, version, schema and fragment IDs, never credentials.
- Each fragment is one Ballista scan partition; executors reopen the pinned version and scan their assigned fragment, respecting deletions and projection.
- Filters and limits remain above the scan for correctness. There is no row-range splitting within a fragment or vector/full-text/scalar index pushdown.
- Executors emit `LANCE_SCAN` completion records with PID, task/job identity, fragment, version, rows and timing. `LANCE_MUTATION` records additionally identify worker-side commits/replays, the read version, operation ID and affected rows. Failed/cancelled streams do not emit completion. This is diagnostics, not durable audit logging.
- Result tickets are random, single-use, process-local and expire after five minutes. Prepared handles are reusable, expire five minutes after creation and pin their query plan; close them when done. Each registry is limited to 256 entries and pruned on access.
- Prepared DDL/DML is validated at preparation but storage changes happen only at update execution. Parameter binding is unsupported. Empty parameter schemas from standard clients are accepted.
- Never delete dataset versions while queries/prepared plans reference them.

## Validation

Rust tests cover catalog lifecycle/reconnect, persistent DDL and rejection of unsupported statements, codec round trips, fragment coverage, pinning, projections, deletes/nulls/limits, rollover/options, Flight ingest decoding, size limits/interruption, and bounded/single-use result handles.

Live Flight SQL-only integration test:

```sh
uv run --no-project --with adbc-driver-flightsql --with pyarrow python \
  crates/frontend/tests/flight_sql.py \
  --executor-log /path/to/executor-a.log \
  --executor-log /path/to/executor-b.log
```

Run in an otherwise idle development cluster with two executors and no log rotation. It uses standard Rust client update/ingest operations plus ADBC prepared DDL, ingestion and metadata; creates unique tables; validates >16 MiB ingestion, nine fragments / 8,500 rows with a 1,000-row cap, typed streaming, joins, duplicate/unsupported-operation rejection and no REST listener; then drops only its tables. Passing without log arguments does not prove distribution.

Verified multi-database-layout MinIO run: job `Dy0VGTN` scanned nine distinct fragments at version 1 across executor PIDs `2428597` and `2428670`; 8,500 distinct IDs, sum 36,120,750. This proves two-process execution on one machine, not cross-host reliability or benchmark performance. Temporary validation tables were removed.

### SQL mutation validation

```sh
uv run --no-project --with adbc-driver-flightsql --with pyarrow python \
  crates/frontend/tests/mutations.py \
  --executor-log /path/to/executor-a.log \
  --executor-log /path/to/executor-b.log
```

This independent test creates unique source/target tables, uses standard Rust statement updates and ADBC prepared updates, and checks scheduler job completion plus executor `LANCE_MUTATION` evidence for each successful mutation. Verified on MinIO:

- INSERT VALUES job `PpHvFzJ`: 3 rows, worker-side commit.
- Predicate DELETE job `7s455WY`: 2 rows removed.
- INSERT SELECT job `7bUinkI`: 8,500 source rows across workers `2428597` and `2428670`, nine source fragments, one coordinator commit under the same job ID.
- Empty/no-match operations, DELETE all, partial-column INSERT, exact final contents/counts, and rejection of invalid casts/nulls/unsupported modifiers passed.

Local Rust tests additionally cover physical mutation codec round trips, replay after subsequent commits, same-provider concurrent mutations conflicting without overwrite, and older snapshot visibility after deletes. These do not replace fault-injection tests for worker/scheduler loss or ambiguous object-store failures. Temporary test tables were removed; existing user tables were not mutated.

### Namespace validation

```sh
uv run --no-project --with adbc-driver-flightsql --with pyarrow python \
  crates/frontend/tests/namespaces.py
```

Verifies erica/public defaults, schema DDL and IF semantics, same table names in separate namespaces, qualified reads/worker mutations/Arrow ingestion, schema-filtered Flight SQL metadata, information_schema, and reserved/nonempty/missing-schema rejection. Local Rust tests verify namespace persistence across reconnection. Namespace and database tests use the new three-level layout. A live frontend restart preserved `restart_database_check.public.persisted` with row `42`; the validation table and database were removed afterward, leaving only `erica.public` and no user tables. Only unique validation schemas/tables are created and cleaned up.

### Database validation

```sh
uv run --no-project --with adbc-driver-flightsql --with pyarrow python \
  crates/frontend/tests/databases.py
```

Validates native and prepared database DDL, default `public` creation, duplicate/IF semantics, restrictive deletion, two databases with identically named tables, cross-database Ballista INSERT SELECT/DELETE/joins, qualified Arrow ingestion, standard Flight SQL catalog/schema filters, and per-database system views. Test databases are uniquely named and removed afterward. Local Rust tests reopen the catalog and verify discovery; a separate live frontend restart proved persisted database/table discovery.

DataFusion 54 has no `DROP DATABASE` logical-plan variant. Database DDL is parsed and validated as a typed SQL AST, then mapped directly to the official Lance namespace operations, using standard Flight SQL update handlers. It does not invent a custom protocol or execute in-memory catalog DDL. Queries and SQL row mutations still use Ballista.

## Standard coverage and remaining boundaries

The migration uses the official [`FlightSqlService`](https://docs.rs/arrow-flight/58.4.2/arrow_flight/sql/server/trait.FlightSqlService.html), its standard update/ingest hooks, metadata builders, `FlightRecordBatchStream`, `FlightDataEncoderBuilder` and official Rust client. No custom Flight action is required. See the [Flight SQL specification](https://arrow.apache.org/docs/format/FlightSql.html).

- Former REST list/describe/create/drop/large-upload capabilities use standard Flight SQL operations. JSON payload shape is intentionally replaced by Arrow batches; storage-specific metadata is a SQL view.
- `/health` has no Flight SQL equivalent. There is no HTTP health listener. `SELECT 1` probes query connectivity, not full storage readiness; inspect standard table metadata or query a known table for a stronger check. No separate gRPC Health service is added.
- No authentication, authorization, TLS or tenant isolation; opaque handles are not bound to a user. Keep all ports on a trusted network. SQL restrictions are not a security sandbox.
- No bound parameters, transactions, savepoints, UPDATE, ALTER, RETURNING, append/replacement Arrow ingestion, cancellation API, namespace levels deeper than SQL schemas, session-level database switching or resumable ingestion. SQL INSERT appends; the separate Arrow ingest command is still create-only.
- No global admission control, query timeout, durable results, production failure-recovery guarantees, concurrent-writer certification or scale/performance claim.
- An invalid table entry can currently prevent session creation because system-view discovery opens every table. Repair tooling is not implemented.

See `RESEARCH.md` for broader DataFusion/Ballista/Lance research.
