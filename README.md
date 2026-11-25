# erica-lake

Server-side embeddings and exact/manual-IVF_FLAT vector search are deployed in the sandbox.
See [EMBEDDING_DESIGN.md](EMBEDDING_DESIGN.md) for the
provider-neutral batched UDF and shared PostgreSQL cache. Matching stored vectors
are reused regardless of age; creation/update timestamps support a separate future
retention cleanup policy. There is no cache TTL or age-based miss. An approved small
real-provider batch and a fresh-worker cache-only repeat passed on isolated Ballista.
The development lakehouse has been restarted with matching embedding binaries;
basic SQL and direct NULL-only embedding queries pass. The embedding-subquery
aggregation metadata fix is also deployed and verified through Flight SQL/Ballista
with real OpenAI embeddings, duplicate/NULL inputs, filters, LIMIT and cache reuse.
See `EMBEDDING_DESIGN.md` for bounded verification evidence.
Embedding transport uses `rusty-bot-providers` 0.1.1 (with `rusty-bot-messages`
0.1.0 supplied by the SDK), rather than a hand-written OpenAI HTTP client.

Lance tables in MinIO, queried through Ballista, with **one Arrow Flight SQL endpoint** for queries, table management and ingestion. There is no REST server.

```text
client-cli / ADBC / Flight SQL client
                  ↓
       frontend · Flight SQL :50060
          ├─ queries / SQL INSERT / DELETE → Ballista → executor(s) → Lance / MinIO
          └─ CREATE / DROP / Arrow ingest → staged data + tagged Lance catalog commit
       PostgreSQL control database · intent / owner epoch / retry results
```

## Components and versions

- `crates/embedding`: provider-neutral batched async embedding UDF, rusty-bot OpenAI adapter and shared no-TTL PostgreSQL cache.
- `crates/frontend`: standard Flight SQL service using the official Rust `arrow-flight` crate's `FlightSqlService`, metadata builders, decoder and encoder; served with Tonic.
- `crates/scheduler`: Ballista scheduler with the shared Lance codecs.
- `crates/executor`: Ballista executor with those same codecs.
- `crates/lance`: official namespace adapter, DataFusion catalog/schema providers, fragment-partitioned scans, and logical/physical codecs. Upstream Lance is imported as `lance_sdk`.
- `crates/client-cli`: a separate network client using the official Rust Flight SQL client; no Lance or storage credentials required.

### Shared provider and native SDK lessons

Catalog tables, `fts_search`, `vector_search` and `vector_search_ann` now produce
our SQL-facing `LanceProvider` (`crates/lance/src/table/unified_provider.rs`). Its modes
share the provider boundary, not one execution algorithm: normal tables still
use fragment-partitioned `LanceScan`, FTS uses `FtsExec`, and vector queries use
`VectorExec`. Only normal-table mode accepts INSERT/DELETE, with the existing
mutation identities, recovery and commit guards. Index commands and metadata
remain separate; `LanceTable`, `FtsTable` and `VectorTable` are retained as typed
operation descriptors/compatibility adapters. Existing read modes retain their wire tags;
the new full exact-vector relation has a distinct tag. Decoded read providers also
use `LanceProvider`.

The official `lance_sdk::datafusion::LanceTableProvider` is not the same type.
Studying its pinned 14.0.3 implementation showed that it combines filter Exprs,
projects requested columns, applies a scanner limit and calls
`create_plan_with_session`. It advertises exact filter pushdown because native
Lance uses DataFusion expressions. We retain our distributed node/codecs and
write protocol rather than assuming its native physical tree is automatically
Ballista-serializable or fragment-sliced. A local comparison test checks ordinary
filtering, projection, NULLs, limits and offsets against that SDK provider.

The next local increment adds a **SQL-composable exact-vector relation**:
`vector_search(table,column,query[,metric])` streams all valid scored vectors;
normal SQL owns WHERE, ordering, projection, LIMIT and OFFSET. Legacy k-bearing
calls still select neighbors before outer WHERE; FTS still exposes all matches.
An optional logical rule now fuses a conservative subset into native exact top-k;
unsupported shapes keep the scored-stream baseline. FTS score preservation and
a separate SQL-bounded ANN overload are now also verified locally (see below).
No persistent-service rollout is implied by these source changes.

Locked versions: **Ballista 54.1.0, DataFusion 54.2.0, Lance 14.0.3, Arrow 58, arrow-flight 58.4.2**. Rust **1.98+** is required (the rusty-bot provider SDK minimum). Do not mix these services with installed Ballista 55 binaries.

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
  --flight-bind 127.0.0.1:50060 --control-database erica_control
```

Frontend options: `--catalog-root`, `--scheduler` (default `df://127.0.0.1:51050`), `--flight-bind`, `--max-upload-bytes` (default 4 GiB), `--execution-timeout-seconds` (default 60). Set the execution deadline to suit your workload; expiration is not proof of worker cancellation. Environment alternatives: `LANCE_CATALOG_ROOT`, `BALLISTA_SCHEDULER`. The former HTTP `--bind` option and REST port 8080 are removed. Remote workers need appropriate advertised addresses and trusted networking.

## Query and management through Flight SQL

### Database and schemas

The default SQL database/catalog is **`erica`** and default schema is **`public`**. Databases are persisted first-level Lance namespaces; schemas are second-level namespaces. Startup idempotently creates `erica` and `erica.public`. Discovery registers every persisted database as a DataFusion catalog and exposes it through standard Flight SQL catalog metadata.

```text
SQL name                       Lance identifier
 erica.public.events           ["erica", "public", "events"]
 sales.public.orders           ["sales", "public", "orders"]
 sales.analytics.events        ["sales", "analytics", "events"]
```

Namespace/table storage locations are managed by Lance (including generated hash prefixes); they are not inferred from manually created MinIO folders. Database records and schema records live in the catalog's `__manifest` table. The new three-level layout starts at **`s3://erica-lake/warehouse`**. The development data was explicitly reset for the PostgreSQL-backed fresh start; former roots `s3://erica-lake/erica` and `s3://erica-lake/catalog` were cleared and are not loaded. There is no automatic layout migration: do not point this version at an older schema-only root.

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

`CREATE DATABASE` automatically creates its `public` schema. `IF NOT EXISTS` repairs a missing default schema after a partial initialization. `DROP DATABASE [IF EXISTS]` is restrictive: remove all tables and user-created schemas first; the implementation removes the empty default `public` namespace. The default database `erica` cannot be dropped. Location/owner/replacement/CASCADE clauses are unsupported. SQL database creation/deletion publishes one tagged overwrite of the official V2 `__manifest`: the database and its empty default `public` schema change atomically. Startup bootstrap uses the official namespace SDK; it is idempotent initialization, not a client retry API.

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

`CREATE TABLE IF NOT EXISTS` and `DROP TABLE IF EXISTS` are supported. Creates persist an empty Lance dataset and catalog entry, not a DataFusion in-memory table. Drop atomically **unregisters the table**. It deliberately does not delete its dataset objects: old readers and stale processes must not delete or corrupt replacement tables. Physical reclamation is a separate, currently unimplemented maintenance operation. Successful DDL returns affected rows `0`.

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

The commit coordinator uses Lance's uncommitted write/delete and commit APIs. A documented `CommitHandler` adapter restricts the commit to the next version of the pinned snapshot, delegating the actual atomic write to Lance's conditional-put handler for S3/MinIO or rename handler for local storage. A concurrent change causes a conflict instead of rebasing the operation onto new data. A conflict is not blanket permission to resubmit: the durable admission barrier below may still require reconciliation of other attempts.

Each physical mutation has a stable random ID, persisted with the affected-row count in Lance transaction properties. Re-executing that same physical plan after its commit reads the fixed committed version and returns the stored count instead of appending/deleting again. Per-attempt transaction UUIDs remain unique. This is **task-plan replay protection**. Optional persistent client request IDs add the retry contract described below; without one, resubmitting SQL creates a new operation. Simultaneous task attempts may fail with a conflict; transaction-history cleanup can prevent replay recognition. Retain required versions and transaction files. Failed attempts can leave unreferenced data/deletion files; repair/cleanup is not automatic. No-op mutations currently commit a new version to record replay identity.

Prepared mutations are validated during preparation and replanned against a fresh catalog at each update execution; unlike prepared SELECT plans, they do not pin a write snapshot at preparation. Bound parameters and multi-statement transactions remain unsupported.

### Commit outcome handling

The fixed-version wrapper delegates Lance's commit readback resolvers and outcome-policy flags to its underlying handler. With the built-in storage handlers, a lost commit response is returned as success **when Lance verifies that our transaction landed**; the strict next-version guard remains in place. Custom handlers that explicitly preserve errors after verification retain that policy.

Worker errors carry recognizable conflict/unknown labels because Ballista transports error text. The frontend does **not** treat a conflict from one attempt as proof that every other attempt stopped. For submitted DML/index operations, execution failure or deadline expiry triggers reconciliation and a fixed-slot recovery attempt: a matching commit returns its original count; a proved fence returns `ABORTED` with `erica-operation-id`; inconclusive recovery returns `UNKNOWN` (`erica-write-outcome: unknown`, `erica-operation-id: <UUID>`) and retains the barrier. Planning/validation errors before journaling retain ordinary statuses. DDL/ingestion use the catalog identity described below; errors can require explicit offline recovery, not blind SQL resubmission.

An unresolved outcome retains a **durable write barrier**, described below. It must not be blindly resubmitted, even when the original worker error was a conflict.

Local fault tests exercise published-but-lost responses (I/O error and apparent conflict), unavailable readback, non-publication, custom-handler error preservation, and strict-version rejection. A codec replay test discards a worker-plan result and reconstructs the same INSERT/DELETE plan, checking stored counts and unchanged versions. Run them with `cargo test --workspace`; these are not real network-partition or worker-crash tests.

### PostgreSQL control database (recommended for replaceable hosts)

PostgreSQL stores **control state**, not Lance table data. MinIO still holds tables, indexes and transaction evidence; Ballista still executes queries/writes. Select this backend with `--control-database erica_control` (or `ERICA_CONTROL_DATABASE=erica_control`). Without it, the legacy local-journal mode below remains available for single-host development; there is **no fallback to local state** if a configured PostgreSQL connection fails.

The development database `erica_control` was provisioned on the supplied server. Other deployments must create an empty database first; startup creates the versioned `erica_control` schema inside it.

For local development, the **frontend only** automatically loads `.env` from the working directory or its nearest ancestor before parsing arguments. PostgreSQL tests use the same loader. Existing shell/container environment variables take precedence; a missing file is allowed, but an unreadable or malformed file fails with a message that does not expose its contents. Start commands from the workspace root (or a directory below it). The scheduler and executors do not load this file.

The workspace's private, gitignored `.env` contains `PG_HOST`, `PG_PORT`, `PG_USER`, `PG_PASSWORD`, `ERICA_CONTROL_DATABASE`, and `ERICA_TEST_CONTROL_DATABASE`. Keep it mode `600`, never commit it, and use a managed secret injection mechanism rather than a plaintext development file in production. PostgreSQL passwords are not command-line arguments.

```bash
# PostgreSQL settings are loaded automatically from the private .env.
# Supply MinIO credentials separately as before.
cargo run -p frontend -- --catalog-root s3://erica-lake/warehouse
```

`ERICA_CONTROL_DATABASE` in `.env` selects PostgreSQL automatically; an explicit `--control-database` overrides it. To use the legacy local backend, remove that setting and any inherited `ERICA_CONTROL_DATABASE` first. Changing `.env` takes effect on a new frontend process, not an already-running one.

**One active frontend per exact catalog-root string.** A dedicated PostgreSQL session holds an advisory owner lock; a second frontend or offline recovery command is rejected while that session lives. A new owner increments a durable epoch. Ledger transactions check that epoch, use synchronous commit and serialize admission under a catalog-root row lock. A partial unique index independently enforces one pending operation per destination. This is single-active ownership across hosts, **not active-active frontends**, a connection pool, automatic leader election, or load balancing. Session loss fails closed; the old frontend never reconnects its owner session. Restart it explicitly after investigation. Do not use transaction-pooling proxies: ownership requires one stable PostgreSQL session.

Pending records survive host/container replacement in PostgreSQL. Startup reconciles DML, index and catalog transactions using the same Lance evidence and fixed-slot protocol described below. Losing a PostgreSQL lock **does not cancel old Ballista workers**. A replacement owner may read and serve unrelated writes, but cannot bypass a pending destination. Explicit offline recovery first proves the original commit or atomically fences its guarded manifest slot:

```bash
# Stop the active frontend first. Supply the same PG_* and storage environment.
cargo run -p frontend -- \
  --catalog-root s3://erica-lake/warehouse \
  --control-database erica_control --recover-write OPERATION_UUID
```

Table/database/schema DDL and create ingestion now persist an identified **catalog write intent before side effects**, in both backends. New table data is staged at a unique, unregistered location, then one tagged fixed-slot overwrite publishes the official V2 `__manifest`. Its transaction carries the operation ID and affected count. A matching catalog transaction proves publication; the same empty-Append fence can defeat an old catalog publisher. Catalog writes serialize globally and a pending catalog intent blocks all writes; a catalog change also waits for pending table operations. SQL namespace modifiers and unknown manifest feature flags are rejected rather than silently ignored. Existing nullable extension columns are preserved. Failed/fenced creates may leave staged files, and drops unregister without deleting data; no automatic garbage collection is enabled. **Legacy opaque records still cannot be reconciled/fenced**: upgrading does not manufacture evidence for them.

#### Migrate an existing local journal

Do not point a fresh PostgreSQL ledger at a running legacy frontend's root. First stop all old frontends and retain the original `.erica-state` directory. Import, offline, with the same root and PostgreSQL environment:

```bash
cargo run -p frontend -- \
  --catalog-root s3://erica-lake/warehouse \
  --control-database erica_control --state-dir .erica-state --import-local-state
```

Import holds both ownership locks, validates the legacy journal, and atomically copies IDs, pending barriers and terminal results into an **empty** root ledger; merging/reimport is refused and the local files are not modified. Then deploy matching scheduler/executor/frontend binaries and start only PostgreSQL-backed frontends for that root. `--state-dir` is otherwise unused in PostgreSQL mode. This is an optional migration procedure, not the procedure used for the current development instance: the user requested a data reset, and it was initialized fresh with PostgreSQL control state.

#### Deployment limits

- PostgreSQL is now a correctness dependency: use durable storage, backups and an appropriate single-primary/failover policy. Do not roll it back independently of MinIO or promote a stale replica; losing acknowledged intent records can remove barriers while workers still exist. Synchronous commit is requested, but cannot compensate for disabled server durability or asynchronous replica promotion. PostgreSQL and Lance do **not** share an atomic transaction.
- The current connection uses **unencrypted PostgreSQL transport (`NoTls`)**, appropriate only for this trusted development/private-network setup. Add verified TLS or a secure tunnel before an untrusted-network deployment. The supplied administrator account is development-only; use a dedicated restricted role and managed schema migrations in production. Full SQL text is stored in private control rows.
- All frontends must use the **same control database and identical canonical root string**, and the same fixed-slot-capable worker protocol. Another database, a URI alias, a legacy local backend or direct external Lance writes bypasses this ownership domain. Do not mix them. PostgreSQL ownership cannot stop external writers or unjournaled legacy workers.
- Durable pending records protect the gap between saving intent and dispatching work, even if an old owner submits after losing its session. This depends on identified DML/index workers and catalog publishers enforcing their fixed-slot guard. Legacy opaque operations instead keep a global barrier because no equivalent fence exists.
- No automatic takeover loop, Ballista job-graph/result resumption, ledger compaction, automatic index maintenance, or production partition/power-loss certification. Optional request-ID deduplication and scheduler-loss write-outcome recovery are bounded protocols, not a universal exactly-once execution guarantee. One connection and catalog row serialize brief control transactions; query-time operation views currently load the root ledger in full and are not designed for unbounded history.

Eight opt-in real-PostgreSQL tests cover owner exclusion, session termination without reconnect, pending-record survival, concurrent admission/root isolation, immutable outcomes, atomic local import, positive DML/index/catalog reconciliation and fencing, request-ID uniqueness/mismatch handling, and legacy opaque barriers:

```bash
# PG_* and ERICA_TEST_CONTROL_DATABASE load from .env automatically.
# These explicitly opted-in tests create/delete only isolated UUID control-root rows.
cargo test -p frontend postgres -- --ignored --test-threads=1
```

An isolated Flight SQL → Ballista → MinIO run also verified concurrent INSERTs, DELETE, FTS create/optimize/no-op/drop, ten persisted operation IDs/counts across frontend replacement, and normal table DDL. Reproduce with `crates/frontend/tests/postgres_control.py` (`prepare`, restart the isolated frontend, then `verify`). It does not target the shared warehouse and does not certify arbitrary PostgreSQL network partitions or failover.

### Optional client retry identity

Flight SQL remains the standard transport. Erica additionally accepts an optional UUID in the gRPC metadata header **`erica-request-id`** for direct/prepared statement updates and create ingestion. The Rust client sets it from `ERICA_REQUEST_ID`:

```bash
export ERICA_REQUEST_ID="$(python -c 'import uuid; print(uuid.uuid4())')"
cargo run -p client-cli -- --update 'INSERT INTO events VALUES (42)'
# If the reply is lost, repeat the EXACT statement with the SAME ID.
# Unset/generate a new ID only for a genuinely new intentional operation.
unset ERICA_REQUEST_ID
```

- IDs are unique within the control ledger's catalog root and survive frontend replacement. A committed retry returns the original count without planning/submitting a new write—even if the table was later dropped or changed.
- Reusing an ID for different SQL is rejected. SQL matching is exact text, not semantic equivalence; whitespace changes are a different payload. Arrow ingestion matches the normalized destination/options plus SHA-256 of the complete validated IPC spool; changing data, batch boundaries or schema encoding can change that fingerprint. Retrying an upload still transfers/validates its bytes before returning a stored result.
- Pending IDs are not re-executed; reconcile/recover the existing operation. Fenced IDs return `ABORTED`, not a fabricated successful count. A new intentional attempt needs a new ID after the barrier is resolved.
- Without the header, each submission is a new operation. Standard clients that cannot set custom headers do not acquire this retry contract automatically. There is no general exactly-once execution or transaction API, no authorization scope per user, and no safe deduplication after deleting/rolling back the ledger or required history.

Live test:

```sh
uv run --no-project --with adbc-driver-flightsql --with pyarrow python \
  crates/frontend/tests/request_identity.py
```

### Scheduler-loss recovery: outcomes, not job resumption

Ballista 54.1.0 retains scheduler job state in memory. Erica does **not** persist/restore its job graph. Instead, `--execution-timeout-seconds` bounds remote execution waits and streamed-read waits. On a DML/index execution error or deadline, the frontend attempts to prove the original Lance commit or atomically fence its exact publication slot. A proved commit returns its stored count; a fence returns `ABORTED` without publishing the old write; unavailable/foreign evidence keeps the operation pending and conflicting writes blocked. This path can recover write outcomes while the scheduler is down. It never resubmits SQL or considers a timeout proof that workers stopped.

After restarting the scheduler, allow workers to re-register and become schedulable; new queries/writes can then proceed. Already running SELECTs and partial result streams fail rather than being silently replayed; clients must issue a fresh read and account for any data already consumed. A healthy operation exceeding the configured deadline can be fenced, so choose that deadline deliberately.

The isolated test `crates/frontend/tests/scheduler_recovery.py` passed four real worker-boundary cases with the scheduler killed: INSERT/index creation fenced before publication, DELETE/index optimization recovered as committed after publication. Scheduler restart, stable request-ID retries, preserved rows/index coverage and later writes also passed. See [`CONTROL_RECOVERY_VERIFICATION.md`](CONTROL_RECOVERY_VERIFICATION.md) for the test matrix, evidence, cleanup and final deployment. Raw ignored evidence is under `.recovery-verification/scheduler/`; no claim is made about arbitrary partitions, automatic scheduler restart, job/result reconstruction or production failover certification.

### Single-frontend write coordination

Within one frontend, INSERT, DELETE, and index create/drop/optimization take turns per fully qualified destination table. A request acquires its table's lane **before loading its execution session/catalog snapshot**, and holds it until the worker result completes. Prepared and direct statement updates share the same lanes. `articles`, `public.articles`, and `erica.public.articles` identify the same lane; different databases/schemas/tables have independent lanes. Source tables in INSERT SELECT are snapshot reads, not locked destinations. SELECT remains unlocked.

CREATE/DROP TABLE and create-only Arrow ingestion also use these lanes so they do not bypass table coordination. Waiting requests can be cancelled; once an operation is admitted, its execution task stays alive and keeps the lane even if the requesting client disconnects. Releasing the in-memory lane does **not** remove a pending journal barrier. Without the optional request ID described below, resubmitting SQL still creates a new operation.

A shared/exclusive namespace gate prevents database/schema lifecycle changes from racing admitted writes in this frontend. Namespace changes are refused while any journaled operation remains pending. In local mode, other frontends and direct Lance writers are not coordinated; PostgreSQL mode adds the single-active cross-host owner described above. Direct Lance writers remain outside that ownership protocol; existing fixed-version checks reject competing commits. No automatic indexing scheduler is enabled.

The earlier isolated live test sends concurrent prepared/direct INSERT, DELETE, and optimization requests using qualified aliases and checks exact rows/counts:

```sh
uv run --no-project --with adbc-driver-flightsql --with pyarrow python \
  crates/frontend/tests/write_coordination.py
```

The earlier live run passed 22 concurrent operations without commit conflicts, duplicate inserted IDs, or lost deletes. Its old assertion that an arbitrary failed optimization immediately unlocks the table is superseded: submitted failures now remain blocked without positive commit evidence. Unit tests separately verify independent lanes and cancellation.

### Durable write tracking and restart recovery

**Local backend only** (when `--control-database` is omitted): the frontend maintains a local journal in `.erica-state/` by default; `--state-dir PATH` selects another **durable, private local directory**. Always reuse that directory and the same catalog root on restart. It contains SQL text and storage identities; protect it as application state. Do not delete, edit, restore an old copy, or start another frontend with a fresh directory to bypass unresolved operations. The journal uses an exclusive local owner lock, atomic file replacement, file fsync and directory fsync. I/O or malformed-state errors fail closed. This is not a replicated store or multi-host lease.

**Container deployment requirement:** mount a persistent volume at `--state-dir` (for example, `--state-dir /var/lib/erica`). A process restart may keep a container's writable layer, but container/pod replacement or rescheduling can discard it. Keeping only the image or MinIO table data does not preserve this journal or its pending-write barriers. Reattach the same durable state before serving writes; an empty replacement journal is not crash recovery. Surviving host/volume loss and moving this state to shared durable storage remain unresolved deployment requirements; do not use a fresh journal to bypass them.

Before remote INSERT/DELETE or index execution, the frontend persists an operation UUID, exact SQL, fully qualified destination, dataset URI/creation-transaction identity, pinned read version and mutation ID. DML and index identities are bound into the **logical** plan, so scheduler rephysicalization preserves them. New index intents also retain their dataset generation in the serialized provider. Success is durably recorded before returning its count. No Ballista job ID is currently captured; the journal is not a scheduler job registry.

On startup and before another write to a pending destination, reconciliation checks Lance's immutable transaction history. A matching dataset generation plus operation ID/read version/count at the guarded next version resolves INSERT/DELETE or an identified index operation as committed **without resubmitting SQL**. Index create/drop/optimization transactions carry `erica.index_operation_id` and a zero affected-row count; an already-covered optimization records a tagged empty Append in that same guarded slot so successful no-ops are recoverable too. An absent transaction, competing commit, missing storage, unavailable history or different dataset generation leaves the operation pending. A table's pending record blocks its writes, table drop/recreate and ingestion; ordinary reads and unrelated table writes remain available while the journal is healthy. Namespace changes remain blocked globally.

```sql
SELECT operation_id, table_schema, table_name, state, read_version, affected_rows
FROM erica.system.write_operations;
```

Use a fresh query to refresh this snapshot. There is no force-unlock, automatic retry, timeout release or cancellation-based proof of quiescence. New index operations have persisted result identities and use the same positive-evidence reconciliation as DML. **Legacy index records with an empty mutation ID remain blocked**: upgrading does not manufacture an identity or make their old workers safe to fence. New CREATE/DROP table/database/schema and create-only Arrow ingestion are also durably journaled and recoverable through their tagged catalog transaction in both backends. Legacy opaque records remain blocked.

#### Explicit offline DML, index and catalog recovery

Stop the frontend, keep its **same journal and catalog root**, then run:

```sh
target/debug/frontend --catalog-root s3://erica-lake/warehouse \
  --state-dir /opt/workspaces/erica-lake/.erica-state \
  --recover-write OPERATION_UUID
```

Supply the same storage environment as the normal frontend. This command takes the journal's exclusive owner lock, performs recovery and exits **without starting the SQL service**. It refuses to run alongside the frontend using that state directory. It never resubmits the stored SQL. Restart the frontend normally afterwards.

- If the original INSERT/DELETE, identified index write, or catalog publication won its next-version slot, recover `committed` and its affected-row count (zero for DDL/index, uploaded rows for ingestion).
- Otherwise, compete for that **same atomic Lance manifest slot** using an empty Append tagged with `erica.fenced_mutation_id`. If that fence wins, record `fenced` with NULL affected rows: the original mutation did **not** succeed. Data rows are unchanged, but the table gains a new version.
- Old Erica workers may finish computation or write staged files, but their fixed-version commit guard prevents publication at a later slot. There is no separate check-then-commit token race.
- A lost fence response or a crash before recording its terminal journal state can be reconciled from that exact persisted fence. Repeating recovery does not create another fence.
- Foreign commits, replaced datasets, missing/unreadable evidence and legacy unidentified index operations remain blocked. No timeout unlock or remote task cancellation is assumed. Do not delete transaction history needed by pending operations, delete fence manifests, restore old versions or reuse a dataset URI while stale workers may exist.

This guarantee is restricted to INSERT/DELETE, newly identified index plans and identified catalog publications emitted by Erica's fixed-slot protocol, on its supported atomic manifest commit path (S3 conditional PUT or local rename-if-absent). It is **not** a general Lance writer lock or multi-frontend ownership. External writers, dataset replacement and history manipulation remain outside the protocol.

Local-backend limits: no cross-host ownership, journal compaction or production crash certification. PostgreSQL mode adds single-active cross-host ownership, not active-active execution. Both backends support optional request IDs and fixed-slot write-outcome recovery, but neither persists Ballista job graphs or resumes partial result streams. Local tests cover both publication race orders, lost fence responses, old serialized INSERT/DELETE plans, restart after fence publication and conservative unresolved barriers. They do not certify every power-loss or network-partition scenario.

Reproduce the local recovery cases with `cargo test -p frontend --bin frontend journal_tests`, DML publication-boundary races with `cargo test -p lance@0.1.0 --lib fencing_tests`, and index races with `cargo test -p lance@0.1.0 --lib index_recovery_tests` (the opt-in MinIO test remains ignored unless explicitly selected).

Index tests exercise native create, drop, optimization and already-covered optimization through logical/physical codec round trips: both publication race orders, lost worker/fence replies, replay after later commits, failed fence publication, generation replacement, journal reopening and failed terminal persistence. The later isolated verification passed **20 native index scenarios against MinIO**, plus **eight Flight SQL/Ballista index publication cases with actual frontend SIGKILL and fresh-process recovery**, and an unavailable-evidence fail-closed check. All four actions were covered. See [`INDEX_RECOVERY_VERIFICATION.md`](INDEX_RECOVERY_VERIFICATION.md) for commands, job IDs, raw evidence locations, cleanup and limits. These are controlled handler-boundary faults, not arbitrary network-partition certification. That isolated index verification left the then-running services untouched. Use matching normal scheduler/executor/frontend binaries before relying on the protocol; the later fresh PostgreSQL-backed development instance is a separate deployment.

#### MinIO publication-boundary verification

`crates/lance/src/write/minio_fencing_tests.rs` verifies the actual S3 `ConditionalPutCommitHandler` against MinIO. With the S3 environment from the configuration section set in your shell, run:

```sh
cargo build -p frontend
ERICA_MINIO_TEST_ROOT=s3://erica-lake/fencing-verification \
ERICA_FRONTEND_BIN="$PWD/target/debug/frontend" \
cargo test -p lance@0.1.0 --lib minio_fixed_slot_fencing -- --ignored --nocapture
```

The test creates an unregistered UUID prefix under the supplied root, never opens the service's `.erica-state`, and deletes/verifies only that run's objects. It requires permission to create, list and delete test objects. It checks:

- INSERT and DELETE: old worker paused after its fixed-version guard; fence wins and rejects publication, or original write wins and its count is recovered.
- A successful conditional publish followed by an injected I/O error, for both fence and original write. New offline CLI processes recover terminal state from a pending journal without resubmitting SQL.
- The offline CLI itself publishing a fence, repeated recovery leaving the version unchanged, and a never-published fence remaining unresolved while the old worker can still succeed.

Verified final run: `run-904fc01a-1204-49e4-9c8d-9b30324c142b`, eight scenarios passed; its object prefix was verified empty after cleanup. These are controlled handler-level lost replies and fresh-process recovery tests, **not** a network proxy outage, killed Ballista cluster, or power-loss certification. Pending test journal images model the crash boundary after intent persistence and before result persistence. No running scheduler/executor/frontend was stopped. That historical run covers DML, not the later index/catalog increments. PostgreSQL ownership was added subsequently.

The separate live two-phase persistence check is:

```sh
uv run --no-project --with adbc-driver-flightsql --with pyarrow python \
  crates/frontend/tests/write_recovery.py before --table recovery_UNIQUE
# Restart the frontend with the same catalog root and --state-dir.
uv run --no-project --with adbc-driver-flightsql --with pyarrow python \
  crates/frontend/tests/write_recovery.py after --table recovery_UNIQUE
```

Use a unique lowercase table suffix. The live check preserves two committed operation IDs/counts across a frontend restart and removes only its table; ambiguous publication cases are covered separately by local tests and the isolated MinIO test above, not by killing the shared cluster. Updated live coordination, FTS, mutation and Flight SQL suites passed with this journal. INSERT SELECT job `34OhyYB` processed 8,500 rows on workers `2732144` and `2732200`.

### Native full-text indexes and BM25 search

FTS uses Lance's built-in inverted index and BM25 engine; there is no separate search service. The matching `lance-index` Rust crate supplies the native public types.

```sh
cargo run --locked -p client-cli -- --update \
  'CREATE TABLE articles (id BIGINT, body VARCHAR)'
cargo run --locked -p client-cli -- --update \
  "INSERT INTO articles VALUES (1, 'rust database engine'), (2, 'cooking ramen')"
cargo run --locked -p client-cli -- --update \
  'CREATE INDEX articles_body_fts ON erica.public.articles USING INVERTED (body)'
cargo run --locked -p client-cli -- \
  "SELECT id, body, _score FROM fts_search('erica.public.articles', 'body', 'rust database') ORDER BY _score DESC, id LIMIT 20"
cargo run --locked -p client-cli -- \
  "SELECT * FROM fts_indexes('articles')"
cargo run --locked -p client-cli -- --update \
  "CALL optimize_fts_index('articles', 'articles_body_fts')"
cargo run --locked -p client-cli -- --update \
  "CALL drop_fts_index('articles', 'articles_body_fts')"
```

Deploy the matching frontend, scheduler and executor binaries together when changing search options/codecs; older executors do not understand the new fuzziness setting safely. The optional argument requires no client-library change.

Index statements use standard Flight SQL statement/prepared update commands and return zero affected rows. `fts_search` and `fts_indexes` use the normal query path. Table arguments accept `table`, `schema.table`, or `database.schema.table`; names default to `erica.public`. The first three `fts_search` arguments (and the `fts_indexes` table argument) must be string literals. `fts_search` accepts an optional fourth integer fuzziness argument: `0` (default, exact terms), `1`, or `2` allowed single-character insertions, deletions or substitutions per token. Larger values, strings, fractions, and NULL are rejected. DataFusion may fold constant expressions before validation. Index names are scoped to the table. `fts_indexes` returns one row per logical Lance index name (all index kinds), not a new proprietary metadata RPC. It includes snapshot-local coverage:

| Column | Meaning |
| --- | --- |
| `index_name`, `columns` | Index name and comma-separated column names |
| `table_version` | Dataset version used to calculate these counts |
| `indexed_rows`, `unindexed_rows` | Live rows in covered/uncovered fragments, excluding deleted rows |
| `indexed_fragments`, `unindexed_fragments` | Current fragments covered/not covered by the index |

```sql
SELECT index_name, table_version, indexed_rows, unindexed_rows
FROM fts_indexes('articles');
```

For example, an index built over 4 rows reports `4 / 0`. Append one row and a fresh query reports `4 / 1`; after manual optimization it reports `5 / 0`. Unindexed rows are still searchable. These are **fragment-coverage counts**, not matching-document/posting counts: null text rows also count as covered when their fragment is covered. Multiple index segments are combined without double counting, and removed fragments are ignored. No indexes returns an empty result. Missing coverage metadata fails explicitly rather than reporting invented counts.

Coverage is read-only, computed by a Ballista executor from the pinned Lance snapshot and live fragment row counts; it does not build indexes or commit metadata migrations. It can involve storage reads and is not a cached monitoring service. Prepared SELECTs retain their snapshot: execute a fresh statement or reprepare to observe new commits. Coverage adds visibility only. The separate single-frontend write lanes described above coordinate manual maintenance with writes; there is still **no background scheduler** or automatic refresh.

Index creation, maintenance, deletion, discovery, and searches are serialized through our logical/physical codecs and executed by Ballista workers. A search uses **one whole-table partition on one executor**, not one search per fragment. Lance owns corpus statistics and scores; SQL ORDER BY/filter/LIMIT remain above the native scan. No native top-k pushdown is applied, so SQL filters cannot accidentally discard valid results through premature limiting. This is correct but may read/score many matches. SELECT results pin the dataset version just like ordinary scans.

Initial scope is one text column (`VARCHAR`/Lance UTF-8), default tokenization and keyword/BM25 matching, with optional typo tolerance:

```sql
-- Existing three-argument queries remain exact.
SELECT * FROM fts_search('products', 'name', 'burger');
-- Allow one edit: brger can match burger.
SELECT * FROM fts_search('products', 'name', 'brger', 1);
```

Fuzziness is a query setting; existing inverted indexes do not need rebuilding. Reproduce live SQL checks against a matching running cluster with `python3 crates/frontend/tests/fuzzy_fts.py` (optional `FLIGHT_SQL_URI`; creates/drops only a unique test table). Local codec and behavior tests run with `cargo test -p lance@0.1.0 --test fts`. Increasing it can expand more terms, increase work and return less relevant matches; native Lance expansion limits still apply. **Pinned Lance 14's flat/unindexed fallback does not implement fuzzy matching.** For fuzziness `1` or `2`, we reject any snapshot whose native search plan includes that fallback rather than silently omit typo matches. Create an FTS index on the column and, after appends, run `CALL optimize_fts_index('products','products_name_fts')` using your actual index name, then issue a fresh query/reprepare. Exact (`0`) searches retain their indexed-plus-unindexed behavior. Deleted rows remain excluded. Indexes are built with token positions, but phrase/boolean query objects and custom analyzers are not yet exposed in SQL. A source column called `_score` is rejected for search to avoid ambiguity. Unique/partial/expression/multi-column indexes, IF NOT EXISTS, replacement, and additional index options are rejected. Missing tables, columns and indexes fail explicitly through the native/planner APIs.

Appended rows remain searchable through Lance's indexed-plus-unindexed path; run `optimize_fts_index` periodically to incorporate new fragments. Deletions are respected. Index metadata is committed in Lance and persists across frontend restart. Writes are restricted to the next version of the planned snapshot; concurrent modifications fail rather than silently rebasing. New index operations carry a stable logical-plan identity and persist it in their native Lance transaction. The same serialized operation returns zero on replay after a verified commit, without rebuilding, dropping or optimizing again. An identified unresolved operation can use the offline recovery procedure above; never resubmit SQL just because a response was lost. Successful no-op optimization deliberately advances the version using a tagged empty Append. Legacy unidentified index records remain blocked. Failed builds may leave unreferenced artifacts; automatic repair/cleanup is not implemented. Rebuild/restart all three server binaries together when changing the custom codecs.

Validation: `cargo test --workspace` checks actual indexed `MatchQueryExec` use, multi-fragment score equality against the direct Lance SDK, snapshot isolation, codec roundtrips, append/delete behavior, lifecycle and SQL validation. The live isolated test verifies completed Ballista jobs and executor diagnostics:

```sh
uv run --no-project --with adbc-driver-flightsql --with pyarrow python \
  crates/frontend/tests/fts.py --executor-log /path/to/executor-a.log \
  --executor-log /path/to/executor-b.log
```

The latest live MinIO run completed twelve FTS worker operations, including coverage before/after append, optimization, and deletion (`4/0 → 4/1 → 5/0 → 4/0` indexed/unindexed live rows), with all jobs confirmed completed by the scheduler. Coverage queries also left the table version unchanged. Earlier frontend restart validation preserved `restart_fts` and returned row 42 with score `0.28768212`. Test tables were removed afterward; existing user databases/tables were not removed.

### Vector search interface and execution boundary

Vector search uses explicit `vector_search` (exact) and `vector_search_ann` (approximate) table functions. These are our Flight SQL wrappers around **native Lance nearest-neighbor search**, not native Lance SQL syntax. Ballista schedules a single whole-table search task against a pinned snapshot; Lance performs candidate selection and scoring, and Arrow Flight SQL returns the results.

The **legacy k-bearing** search's `k` argument selects the nearest candidates. An outer `ORDER BY _distance` orders those results; an outer `WHERE` or `LIMIT` applies afterward. Use the explicit optional prefilter argument below to restrict candidates before search. Inline `embed('default', 'query text')` remains supported and runs once on the search executor through the existing provider/cache path.

There is no registered `distance()` placeholder or mandatory analyzer rewrite of `ORDER BY distance(...) LIMIT k`. General per-row distance expressions and ordinary-table vector-SQL optimization are not implemented. Exact and ANN search, manual index lifecycle/recovery, and FTS remain separate, explicit operations. HNSW and stored-row query vectors remain deferred.

### SQL-composable exact-vector relation (local, not deployed)

```sql
SELECT id, _distance
FROM vector_search('documents', 'embedding', [1.0, 0.0], 'cosine')
WHERE category = 'science'
ORDER BY _distance ASC, id ASC
LIMIT 5 OFFSET 1;
```

The new overload takes **no internal k**: `vector_search(table,column,query[,metric])`,
with default metric `l2`. It emits all rows with valid native distances on one
pinned dataset. SQL WHERE restricts that relation before SQL sorting/limiting;
there is no hidden candidate truncation. Reads without LIMIT, descending or
secondary sorts, distance predicates, projection-only reads, counts and OFFSET
are valid. Without ORDER BY no ordering is promised. Null vectors and native
NaN distances are excluded; nonfinite remaining distances fail rather than
silently returning invalid scores. Metric meanings remain squared L2, cosine
distance and `1 - dot`.

`VectorExec` uses Lance 14's exported `KNNVectorDistanceExec` over a native scan;
it does not request `nearest(k)`, select an ANN index or implement distance math
in this service. One Ballista partition streams scored batches; DataFusion
executes SQL filters/sorts/limits above it on the fallback path. That path may
therefore score many rows and fetch their payloads; no late payload optimization
is claimed. Creating an index does not change this exact mode.
Inline `embed('default','literal query text')` works in this overload too, lazily
once per consumed source execution, not during planning or once per document;
LIMIT 0 does not initialize inference. Task retries can still repeat work.

Legacy exact and ANN calls with explicit k retain their old semantics and wire
tag. The new descriptor uses `erica-lance-vector-relation-v1` in both codecs;
mode/tag mismatches fail closed. All participating binaries must be rebuilt and
restarted together before deploying the new mode. Persistent services have not
been restarted for this change.

Local verification: **90 Rust tests passed**, 13 external opt-in tests ignored;
workspace clippy with warnings denied, build, formatting and diff checks passed.
`crates/lance/tests/vector_relation.rs` covers full logical/physical round trips,
SQL filtering vs legacy post-top-k filtering, ordering/ties/offset/limits/counts,
all metrics, pinned snapshots, append/delete visibility and exact reads with an
index present. Offline inline tests cover lazy single inference, malformed
responses and codec-round-tripped LIMIT 0.

**Optional native exact top-k:** `ExactVectorTopK` is registered in frontend
query contexts and the scheduler session builder. It recognizes a single ascending
`_distance` sort with a finite fetch of at most 10,000 (including OFFSET), direct
column projections/aliases and supported source-column predicates. It passes
those predicates to `scanner.filter_expr(...).prefilter(true)` and runs native
`nearest(k).use_index(false)`. Final SQL filters, sort, limit, offset and output
schema remain intact. Secondary tie sorts, descending/non-distance sorts,
generated-distance predicates, computed projections, unsupported predicates,
legacy bounded sources, joins and other unrecognized shapes keep the full scored
relation. There is no silent mandatory rewrite or rejected valid exact query.
Equal-distance selection without a secondary sort remains unspecified; with a
secondary sort the full relation is retained to avoid truncating the wrong tie.

Tests compare rule-enabled and disabled results and optimize decoded logical
plans using the actual scheduler builder. Offline inline inference remains once
on both paths. An isolated local-storage Flight SQL → Ballista → Lance run passed
**15 completed jobs**, with worker-confirmed **3 native-fused and 7 full-relation
scans**, including append/delete with an ANN index present. The isolated services
were stopped and their catalog/state/shuffle removed. Evidence:
`.recovery-verification/vector-relation/`; reproduce against an isolated matching
cluster with `python3 crates/frontend/tests/vector_relation.py --executor-log LOG`.
No PostgreSQL, MinIO or provider APIs were accessed. Persistent services were not
restarted, and no commit was made.

### SQL-bounded ANN and FTS composition (local, not deployed)

The new **five-argument ANN overload** takes its result bound from SQL:

```sql
SELECT id, _distance
FROM vector_search_ann('documents', 'embedding', [1.0, 0.0], 'cosine', 8)
WHERE category = 'science'
ORDER BY _distance
LIMIT 5 OFFSET 2;
```

Here `8` is `nprobes`, not a result count. The analyzer validates the complete
query shape and binds native `nearest(OFFSET + LIMIT)`, applying supported
source-column predicates with `prefilter(true)`. The executor requires an actual
compatible native ANN index plan; it never silently substitutes exact search.
Unindexed appended fragments are included by the normal Lance fallback branch;
deleted rows are masked on the pinned snapshot. ANN remains approximate and may
return fewer eligible rows than requested.

This initial overload accepts one source, direct column projections/aliases,
row-local Boolean predicates from the existing vector-filter subset, a single
`ORDER BY _distance ASC NULLS LAST`, and a literal finite bound with
`OFFSET + LIMIT <= 10000`. It rejects missing LIMIT, aggregates, joins, computed
projections, distance predicates, secondary tie sorts and unsupported predicates.
Source table aliases/subquery boundaries are also deferred (column aliases are
supported). Secondary tie ordering is deliberately deferred rather than claiming global tie
stability over a truncated approximate candidate set. `LIMIT 0` produces no rows
without consuming the source. Final SQL ordering/pagination are preserved; the
scheduler revalidates decoded plans, including already-bound descriptors.

Legacy **six/seven-argument** `vector_search_ann(..., k, metric, nprobes[, filter])`
retains its existing internal top-k and post-top-k outer-WHERE semantics. Wire
modes have distinct tags; a SQL-bounded ANN descriptor cannot masquerade as a
legacy or full exact relation. This analyzer binds an explicit ANN query contract;
it does not restore the removed scalar `distance()` placeholder.

FTS keeps its full matching scored relation. SQL source predicates, `_score`
filters, joins, ordering, LIMIT and OFFSET remain above native FTS. No native
predicate/top-k pushdown is claimed: surviving rows keep the original snapshot's
BM25 score rather than silently redefining corpus statistics. Tests compare score
bits through both codecs before/after appends and deletes and retain old-snapshot
results. Fuzzy coverage restrictions and manual index upkeep are unchanged.

Validation: 90 Rust tests plus formatting, Clippy and build passed. An isolated
local-storage Flight SQL → Ballista → Lance run completed **15 jobs**, including
**3 worker-confirmed SQL-bounded ANN scans**, FTS score-preserving filtering and
pagination, legacy ANN and append/delete behavior. Invalid ANN shapes failed at
planning. Offline inline-embedding tests prove no inference during binding and
one invocation per consumed search task. Evidence is retained in
`.recovery-verification/search-relations/`; the live script is
`crates/frontend/tests/search_relations.py`. Test services are stopped and their
local catalog/state/shuffle removed. No PG, MinIO or provider API access, no
persistent-service restart, and no commit were performed.

After removing the experimental ordinary-table rewrite, local verification passed 76 workspace Rust tests (13 external opt-in tests ignored), clippy with warnings denied, formatting and the workspace build. Regression tests check that `distance` is unregistered, normal ordering/joins/aggregation still work, and explicit exact/ANN search, prefilters and lazy inline embeddings survive logical/physical codec round trips. This verification did not access PostgreSQL, MinIO or a paid provider, and did not restart the persistent services.

### Native exact vector search

`vector_search` searches stored `FixedSizeList<Float32, D>` vectors through native Lance exact search on a Ballista executor. It does **not** call an embedding API or require an index. Index creation and maintenance are manual; IVF_FLAT ANN SQL is also available below.

```sql
CREATE TABLE points (id BIGINT, embedding REAL[2]);
INSERT INTO points VALUES
  (1, [1.0, 0.0]), (2, [0.0, 1.0]), (3, [2.0, 0.0]);

SELECT id, _distance
FROM vector_search('erica.public.points', 'embedding', [1.0, 0.0], 2)
ORDER BY _distance, id;
-- id 1: distance 0; id 3: distance 1

SELECT id, _distance
FROM vector_search('points', 'embedding', [1.0, 0.0], 2, 'cosine')
ORDER BY _distance, id;
```

Use the client `--update` flag for CREATE/INSERT and ordinary query mode for SELECT. The query array is a **constant numeric literal**, converted to Float32; its dimension must match the column. NULL/nonfinite/overflowing query values, zero-norm cosine queries, non-Float32 fixed-size columns, and source `_distance` name collisions are rejected. `k` is an integer literal from 1 to 10000. The optional metric is `l2` (default, squared Euclidean distance), `cosine` (`1 - cosine similarity`) or `dot` (native Lance **`1 - dot product`**, not negative dot product). Smaller distances are better. Stored vectors should contain finite, non-null elements and have nonzero norm for cosine; this slice does not audit the entire stored column. NULL whole-vector rows are skipped by Lance. Nonfinite returned distances fail explicitly.

The logical/physical codecs carry the query, pinned table version, metric and k. One whole-table task computes top-k across all fragments with `use_index(false)`, **even if a native ANN index already exists**. This is not fragment-parallel ANN or automatic index training. Appends/deletes are visible in fresh query sessions; already planned/prepared searches retain their pinned snapshot. Search does not publish a Lance version or create a control-plane write operation.

### Inline query embeddings (deployed and live-verified)

```sql
SELECT id, _distance
FROM vector_search('documents', 'embedding',
  embed('default', 'how to maintain running shoes'), 10, 'cosine')
ORDER BY _distance, id;

SELECT id, _distance
FROM vector_search_ann('documents', 'embedding',
  embed('default', 'how to maintain running shoes'), 10, 'cosine', 8)
ORDER BY _distance, id;
```

The frontend binds the non-secret embedding profile and literal query text to the pinned search plan. No inference/cache/client initialization happens during planning or serialization. The single search task generates one query vector **when consumed on an executor**, reusing the existing shared PostgreSQL cache and provider limits, then runs native Lance exact/ANN search. Retries may repeat provider calls if no completed cache row exists; there is no provider-billing exactly-once claim. NULL/empty/oversized text is rejected, profile dimensions must match the vector column, and runtime vectors must be finite with nonzero cosine norm. Correlated document columns are not accepted as search-query text. Ordinary `SELECT id, embed('default', body) FROM documents` remains the batched per-document path.

Profile settings come from `.env` (existing environment wins):

```dotenv
EMBEDDING_PROVIDER=openai
EMBEDDING_MODEL=text-embedding-3-small
EMBEDDING_DIMENSIONS=1536
EMBEDDING_PROFILE_VERSION=1
# OPENAI_API_KEY is a secret supplied on executors; never put it in SQL.
```

Only the `default` profile and OpenAI adapter are currently implemented (`text-embedding-3-small` / `text-embedding-3-large`). Changing `EMBEDDING_PROVIDER` alone does not implement another provider. Frontend/executors need matching profile settings and a coordinated restart after configuration changes. Cache identity includes provider/model/dimensions/version/mode/scope. Stored vectors do not automatically record or enforce their generating model: use the same model/preprocessing for document and query vectors, not merely the same dimension. No automatic re-embedding or migration occurs on configuration changes.

Offline tests use deterministic inference with the real native Lance scanner and full logical/physical codec round trips for exact and ANN search, checking lazy single invocation, invalid inputs/responses, legacy literal plans and no inference during planning. After an approved matching-binary restart, paid live verification passed through Flight SQL → Ballista → Lance on MinIO: a cold inline query created its cache entry, L2/cosine/dot matched literal-vector and independent numerical baselines, and repeated inline IVF_FLAT search matched exact results with all partitions probed. The successful run used three unique short inputs, completed 19 jobs and confirmed ten native scans (two ANN); warm searches preserved cache vectors/timestamps and dataset versions. Both test table registrations and the three exact cache rows were removed, catalog listing restored and 158 committed/zero pending writes remained. An earlier attempt stopped after successful exact checks due to ADBC cursor reuse in the test harness; its three cache rows and registrations were also cleaned before the successful rerun. This is not an independently measured HTTP/billing request count. Evidence: ignored `.recovery-verification/inline-embedding-vector/a911a2c397624f61993bd81d141b8d9f/`, with matching binary hashes and worker logs in the parent directory. Reproduce only with paid-call approval:

```bash
ERICA_ALLOW_PAID_EMBEDDINGS=1 uv run --no-project \
  --with adbc-driver-flightsql --with pyarrow --with 'psycopg[binary]' \
  --with python-dotenv python crates/frontend/tests/inline_embedding_vector.py
```

**Filtering and ordering:** an outer `WHERE` filters the selected top-k; it does not search for k neighbors *within* that subset. Outer LIMIT is also applied afterward. No automatic outer-filter or limit pushdown is advertised. Use explicit `ORDER BY _distance, id` when ordering matters; ties at the k boundary are not promised deterministic. Projection, counts and joins are supported. The query-vector argument also accepts `embed('default', 'literal query text')`. Column/correlated query vectors, arbitrary query-vector expressions/subqueries, hybrid ranking and other ANN index families remain unsupported.

### Explicit filtered vector search

Pass a final **filter string** to restrict candidates *before* native top-k selection. With exact search this finds the nearest rows within the eligible subset, rather than filtering the table-wide top-k afterward:

```sql
-- Exact: nearest 5 engineering documents (when at least 5 eligible vectors exist).
SELECT id, body, _distance
FROM vector_search('documents', 'embedding', [1.0, 0.0], 5, 'l2',
                   'category = ''engineering''')
ORDER BY _distance, id;

-- ANN: same eligible subset, with IVF probing still approximate.
SELECT id, _distance
FROM vector_search_ann('documents', 'embedding', [1.0, 0.0], 5, 'l2', 10,
                       'category = ''engineering'' AND published = true')
ORDER BY _distance, id;
```

These examples assume a two-dimensional vector column; supply the correct dimension for your table. The same final argument works with `embed('default', 'literal query text')`. Exact filtered syntax is `vector_search(table,column,query,k,metric,filter)` (metric is required when supplying a filter); ANN syntax is `vector_search_ann(table,column,query,k,metric,nprobes,filter)`. Calls without a filter retain their previous behavior.

The filter is a non-NULL, nonempty string literal, at most 16384 UTF-8 bytes, parsed as one SQL expression against the **source table's schema**, then serialized as a validated DataFusion expression. Column comparisons, boolean operators, `IN`, `BETWEEN`, `LIKE`, null checks and casts are supported. UDF/function calls (including `embed` inside the predicate), aggregates, subqueries, variables, unknown columns and `_distance` are rejected. SQL quotes inside the string must be doubled. NULL/unknown predicate results are not matches. It is a query restriction, **not a tenant authorization or row-level-security mechanism**.

Lance applies this expression with `prefilter(true)` on the pinned snapshot, including indexed and unindexed appended rows and current deletion masks. ANN remains approximate; filtering does not guarantee exact recall or k results at every probe setting. An additional outer `WHERE` still runs **after this subset's top-k**, and may reduce the returned row count. Prepared queries retain their pinned snapshot; issue a fresh query to see later writes. Search does not commit a table version.

Validation covers full logical/physical codec round trips, filtered-vs-postfiltered results, empty/NULL predicates, malformed input/payloads, snapshot pinning, append/delete visibility, exact and indexed ANN paths, and lazy inline query embedding with deterministic inference. An isolated local-storage Flight SQL → Ballista → Lance run confirmed 13 explicit-prefilter native scans on executor PID `3372827`, with both exact and ANN operations and quoted string predicates; all expected query results and rejection checks passed. No paid inference, PostgreSQL or MinIO calls were used for that verification. Evidence is retained in ignored `.recovery-verification/vector-filter/`. This filtered-search change is **not yet rolled out to the persistent sandbox**; restart matching frontend, scheduler and executor binaries together before evaluating there.

```sh
FLIGHT_SQL_URI=http://127.0.0.1:59060 python3 crates/frontend/tests/vector_filter.py \
  --executor-log /path/to/isolated-executor.log
```

HNSW and searching with a stored row's vector are deferred pending evaluation of this filtered-search slice.

Validation:

```sh
cargo test -p lance@0.1.0 --test vector
FLIGHT_SQL_URI=http://127.0.0.1:57060 python3 crates/frontend/tests/vector.py \
  --executor-log /path/to/isolated-executor.log
```

Local tests cover known distances for all three metrics, NULL rows, multi-fragment global top-k, postfilter/limit/join/count semantics, snapshot pinning, append/delete visibility, logical/physical codec validation, invalid inputs and exact results with a native index present. An isolated local-storage Flight SQL → Ballista → Lance run completed **14 jobs**, including **9 executor-confirmed exact scans**; evidence is retained in ignored `.recovery-verification/vector-exact/`. After an approved matching-binary restart, the same checks also passed on the main **MinIO/PostgreSQL-backed** cluster, with nine native exact scans confirmed on executor PID `3321800`. The fuzzy FTS regression passed too: the combined run reported 29 completed jobs and one expected fuzzy-coverage rejection, two registered executors, unchanged registered tables after cleanup, and 119 committed/zero pending write operations in the SQL view. No embedding API calls were made. Restart evidence, job records, test output and running-binary hashes are retained in ignored `.recovery-verification/vector-main/`. Restart matching frontend, scheduler and executor binaries together when changing the custom codec.

Approved paid end-to-end verification also passed: executor-side `embed('default', body)` generated real OpenAI `text-embedding-3-small` vectors, `INSERT … SELECT` persisted them into Lance on MinIO, and exact searches over those stored vectors matched independently calculated L2/cosine/dot distances. The run used two distinct UUID-qualified short texts (plus a duplicate and NULL), produced 1536-dimensional vectors, completed 11 Ballista jobs and confirmed three native exact scans on a worker. That historical test used a separate SQL query to embed the first text through the warm cache before supplying its vector literal to search; it did not verify the subsequent inline-search implementation. Stored vectors matched cache Float32 hashes, search left the table version/cache timestamps unchanged, both temporary table registrations and the two exact test cache rows were removed, and no pending writes remained. Raw vectors, reference distances, jobs, worker diagnostics and binary/script hashes are retained in ignored `.recovery-verification/embedding-vector/9fd015c489724441a48bd14dbc367ae5/`. DROP unregisters tables; it does not physically vacuum their files. Reproduce only with paid-call approval:

```sh
ERICA_ALLOW_PAID_EMBEDDINGS=1 uv run --no-project --with adbc-driver-flightsql \
  --with pyarrow --with 'psycopg[binary]' --with python-dotenv \
  python crates/frontend/tests/embedding_vector.py
```

The initial direct `INSERT … SELECT … FROM (VALUES ...)` variant was rejected before submission by DataFusion 54's target-schema inference (`Inconsistent data length across values list: got 2 values in row 0 but expected 3`). The successful test uses a real two-column temporary source table. That planner limitation is not fixed by this verification.

### Manual vector indexes and ANN search

These commands run from the existing Flight SQL client. Use `--update` for `CREATE` and `CALL`, and normal query mode for `SELECT`:

```sql
CREATE INDEX points_embedding_idx ON erica.public.points
USING IVF_FLAT (embedding) WITH (num_partitions = 1, metric = 'l2');

SELECT * FROM vector_indexes('erica.public.points');

SELECT id, _distance
FROM vector_search_ann('erica.public.points', 'embedding', [1.0, 0.0], 2, 'l2', 1)
ORDER BY _distance, id;

CALL optimize_vector_index('erica.public.points', 'points_embedding_idx');
CALL drop_vector_index('erica.public.points', 'points_embedding_idx');
```

`num_partitions` is required (1–65536); metric defaults to `l2` and also accepts `cosine` or `dot`. The final ANN argument is required `nprobes` (1–65536). One partition is useful for small correctness tests, **not a production tuning recommendation**. IVF_FLAT stores unquantized candidates but searches selected IVF partitions; fewer probes can miss neighbors. Measure recall against `vector_search`, which continues to force exact search even when an index exists. ANN rejects missing or metric-mismatched indexes rather than silently becoming an exact scan. The executor checks the native plan for an ANN node. This is still one whole-table Ballista task, not a distributed index build or fragment-parallel ANN search.

Only `FixedSizeList<Float32,D>` columns and IVF_FLAT creation are exposed. One vector index per column is supported: Lance 14 otherwise selects the first column index even if another has the requested metric, and explicit segment selection suppresses uncovered-row fallback. Drop before changing metric or partition layout. Choose enough non-NULL training vectors for the requested partition count; native training errors are not hidden or automatically retried. No `IF NOT EXISTS`, replacement, retraining option, PQ/RQ/HNSW creation or automatic maintenance is exposed. Unsupported SQL modifiers/options are rejected. Runtime failures retain the existing conservative recovery/barrier rules.

`vector_indexes` returns vector-only snapshot-local coverage (`index_name`, `columns`, `table_version`, indexed/unindexed rows/fragments), not a performance estimate or posting count. NULL rows in covered fragments can count as covered. `fts_indexes` retains its previous all-index coverage behavior. Vector maintenance commands verify that the named index is vector-type. Newly appended rows remain visible through Lance's indexed-plus-unindexed search; optimization adds them to the existing IVF model, without retraining. Fresh queries respect deletions. Physical garbage collection remains separate. Outer WHERE/LIMIT and snapshot semantics are the same as exact search.

Create, optimize (including no-op) and drop reuse serialized index-operation identities, PostgreSQL/local write tracking, table lanes, guarded Lance publication and positive commit/fence reconciliation. Local fault tests cover actual vector operations winning/losing publication races, lost replies and replay without another commit. This is not an additional exactly-once guarantee for new SQL request IDs. No model inference is involved in these commands.

Validation: 72 ordinary Rust tests pass, with external tests still opt-in. An isolated local-storage Flight SQL → Ballista → Lance run passed creation, inspection, real ANN execution, append fallback, optimization/no-op, delete masks and drop: 19 completed jobs and three expected read failures (missing index before/after drop and metric mismatch), with three ANN scans on the executor. Evidence: ignored `.recovery-verification/vector-index/`. A subsequent approved matching-binary restart deployed this increment to the persistent MinIO/PostgreSQL sandbox. The same manual vector-index test passed against MinIO (three confirmed native ANN scans), and fuzzy FTS regression passed. The combined run recorded 35 completed jobs and four expected read failures (missing/mismatched ANN index and fuzzy coverage); test table registrations were removed, the original catalog listing was restored and 144 committed/zero pending writes remained. Rollout evidence, worker diagnostics, jobs and binary hashes: ignored `.recovery-verification/vector-index-main/`. No new paid embedding calls were made.

```sh
FLIGHT_SQL_URI=grpc://127.0.0.1:58060 python3 crates/frontend/tests/vector_index.py \
  --executor-log /path/to/isolated-executor.log
```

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

## Manual table compaction

The source implementation supports manual compaction through Flight SQL updates:

```sql
CALL compact_table('erica.public.events');
CALL compact_table('erica.public.events', 1000000);
```

The optional target is a positive integer literal from `1` to `100000000` (default `1000000` rows per fragment). This is a fragment sizing target, not a guaranteed file byte size or hard limit. Eligible small fragments are rewritten/merged and eligible deletion-bearing fragments have deleted rows physically omitted from the **new** files. Live rows and schema are preserved. It does not sort or cluster rows, clean old versions, or delete files still used by old snapshots. Nothing runs automatically.

**Initial safety boundary:** tables with any index metadata or stable row IDs are rejected before durable admission; the worker repeats the check. Do not drop useful indexes just to work around this restriction without considering rebuild cost. Indexed/stable-ID compaction requires a separate address-remapping and recovery design. This command is not a replacement for `optimize_fts_index` / `optimize_vector_index`.

The command uses the normal per-table write lane, durable intent/request identity, Ballista codecs, executor execution and fixed-version recovery/fencing. It is **one executor task** per table, not a distributed rewrite across executors. Native `plan_compaction` / task execution stages files; one tagged `Rewrite` transaction publishes them. We deliberately do not call native `commit_compaction`, whose fragment-ID reservation can publish an additional version. The restricted unindexed, non-stable-ID path lets the final transaction allocate fragment IDs atomically. A successful no-op records a tagged empty Append in the same next-version slot. The affected-row count is `0` (maintenance, not DML), not the number of rows rewritten. Replaying the same bound operation does not compact again; a newly submitted operation may create a new no-op version.

Validation: local SQL lifecycle, deletion materialization, full logical/physical codec round trips, both publication/fence race orders, lost replies, unpublished fences and replay are covered by Rust tests. An isolated local Flight SQL → Ballista → executor run reduced two fragments to one at version `4 → 5`, preserved the two remaining rows, verified no-op publication and indexed-table rejection without a write barrier: **14 completed jobs, zero failed**. Evidence: `.recovery-verification/compaction/`; rerun against matching servers with `python3 crates/frontend/tests/compaction.py` (optional `FLIGHT_SQL_URI`). A subsequent isolated MinIO/PostgreSQL run also passed compaction and sorted rewrite through Ballista (see the maintenance verification report below). The running main cluster has **not** been restarted to deploy these additions.

## Manual sorted fragment rewrite

```sql
CALL rewrite_table('erica.public.events', 'event_time');
CALL rewrite_table('erica.public.events', 'event_time', 1000000);
```

This **whole-table rewrite** uses native Lance `Scanner.order_by` (one stored column, ascending, NULLs last), stages replacement fragments, and publishes **one guarded Rewrite**. It preserves schema/live rows and materializes deletion masks into new files. The optional fragment row target has the same bounds as compaction. Supported sort columns: Int32, Int64, Float32, Float64, Utf8 and Boolean. Multi-column, descending and Z-order clustering are not implemented; no persistent clustering declaration is installed. SQL reads still need `ORDER BY` for a guaranteed result order: Ballista can return fragments out of storage order.

The same unindexed/non-stable-ID restrictions, write lane, durable identity, replay/fence rules and maintenance count `0` apply. This is one executor per table, not parallel distributed sorting; native sorting can require substantial memory/spill resources and must consume the input before returning sorted rows. Old files remain available to retained snapshots. Failed or fenced staging can leave orphan files; it is not safe to delete them blindly.

## Offline retention and orphan cleanup

Cleanup deletes storage objects and is **irreversible**. It is deliberately not an online SQL command: a manifest fence cannot stop an old reader or file-deletion task. Stop the normal frontend, stop/quiesce all executors, readers and external SDK writers, and use the **same catalog root and control database / local state directory**. Root ownership prevents a second participating frontend; it does not stop external clients or old workers. Explicit quiescence confirmation is an operator assertion, not automatic distributed fencing.

```sh
# Read-only preview (default 30 days; minimum 7).
frontend --catalog-root "$CATALOG_ROOT" \
  --cleanup-table erica.public.events --retain-days 30

# Delete eligible old versions and unreferenced files after reviewing preview.
frontend --catalog-root "$CATALOG_ROOT" \
  --cleanup-table erica.public.events --retain-days 30 \
  --execute-cleanup --confirm-quiescent

# Orphan-only: retain every manifest version; remove eligible abandoned files.
frontend --catalog-root "$CATALOG_ROOT" \
  --cleanup-table erica.public.events --orphans-only \
  --execute-cleanup --confirm-quiescent
```

Local mode also needs `--state-dir /same/persistent/state`. The frontend loads its normal `.env` / control configuration; no separate server runs during these commands. JSON reports list protected/eligible versions, estimated bytes/versions, native candidate paths (possibly truncated), warnings, removed bytes and failed deletes. Execution recalculates candidates; a changed dataset generation or version is rejected.

Safety and limitations:

- Preserve version 1 (dataset identity), latest, native tags, and every transaction with an `erica.*` property **plus its read version**. Missing transaction evidence fails closed. Cleanup cannot erase recovery/idempotency evidence just because it is old. For lakehouse-written tables this can retain most history and substantially limit reclaimed space.
- `--retain-days` controls old manifest eligibility, not a universal file-age override. Native Lance keeps its separate safety window for unverified files; recent staged files are not forcibly removed. Orphan-only retains all snapshots and removes only unreferenced eligible files inside this dataset.
- No branch-cascade cleanup, arbitrary directory sweeping, or garbage collection of datasets unregistered by `DROP TABLE`. This is not secure erasure of deleted rows from all history.
- Before deletion, persist an opaque **global write barrier**. Only complete success clears it; partial deletion, storage error or a crash leaves it pending. Ordinary writes then remain blocked. Automatic `--recover-write` cannot resolve this operation: establish quiescence and investigate the partial deletion before any operator repair. Do not delete/edit the journal as a shortcut.
- Preview is read-only and does not create a write operation. Nothing runs on a timer; no automatic compaction, sorting, retention or orphan sweeping is enabled.

Validation: 109 local Rust tests pass (13 external opt-ins ignored), including sorted storage order/deletions/empty tables, both publication/fence race orders, replay, deletion of an aged unprotected snapshot, preservation of native tags and recovery evidence, dataset-replacement rejection, aged/recent orphan handling, and a pending cleanup barrier surviving restart. An isolated local Flight SQL → Ballista test verified rewrite, indexed-table rejection without a barrier, actual offline preview/retention/orphan commands, owner exclusion, and successful reads/writes after reopening. Evidence: `.recovery-verification/maintenance/` and [maintenance verification](docs/architecture/MAINTENANCE_VERIFICATION.md). A subsequent isolated MinIO/PostgreSQL run passed compaction, sorted rewrite, offline preview/cleanup, ownership exclusion and reads/writes after reopening: **16 completed jobs, zero failed; 13 committed control operations**. The initial remote cleanup reclaimed zero bytes because every fresh snapshot was protected. A separately approved synthetic aged MinIO fixture then proved actual retention deletion: **three objects / 739 bytes removed**, nine protected/live objects unchanged, no failed deletes. The test backdated only disposable manifest timestamps; production policy and S3 object timestamps were unchanged. Unverified aged-orphan deletion is still tested locally, not on MinIO. The test prefix and control rows were removed; main data/control state and services stayed unchanged. These additions are **not deployed** to the running main servers.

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

Local Rust tests additionally cover physical mutation codec round trips, replay after subsequent commits and discarded results, same-provider concurrent mutations conflicting without overwrite, and older snapshot visibility after deletes. Local commit-handler fault injection covers ambiguous publication/readback as described above; it does not replace live worker/scheduler-loss and network-partition testing. Temporary test tables were removed; existing user tables were not mutated.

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

## Source organization and coordinated planning

Use [the pinned architecture baseline](docs/architecture/PINNED_BASELINE.md)
and its [five-page Draw.io diagram](docs/architecture/lakehouse-baseline.drawio)
as the reference for future work. See [the code map](docs/architecture/CODE_MAP.md)
for module responsibilities and [architecture navigation](docs/architecture/README.md)
for the shared query pipeline.
`SearchBoundaryAnalyzer` validates ANN bounds per subtree, allowing independently
bounded ANN results to join FTS, ordinary tables or other bounded ANN results.
An outer limit never supplies a missing bound through a join. Existing exact
fallbacks, FTS scoring, codec identities and write-recovery safeguards remain.

The current source passed 101 local tests and strict workspace Clippy; 13
external-service tests remained opt-in. Separate isolated MinIO/PostgreSQL
verification and matching main-cluster deployment also passed, including mixed
search joins, EXPLAIN, write/restart checks and ordinary joins. See the architecture
verification reports for the bounded evidence; those runs made no paid-provider calls.
