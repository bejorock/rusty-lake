# erica-lake

## Introduction

**erica-lake is a Rust lakehouse for SQL analytics, full-text search and vector search on object storage.** It stores tables in the Lance format, plans SQL with Apache DataFusion, distributes work with Apache Ballista, and serves queries through Apache Arrow Flight SQL.

A frontend accepts SQL and manages the catalog, a scheduler distributes query tasks, and executors read and write Lance data. PostgreSQL stores durable write-operation records and can also cache generated embeddings. Data stays in your object store; PostgreSQL is not the analytical table store.

## Features

| Feature | What you can do |
| --- | --- |
| SQL analytics | Filter, join, group, aggregate and use window functions across tables and databases. |
| Optional namespaces | Create tables and views at the root or organize them in explicit, nested Lance namespaces. |
| Table writes | Create and drop tables, insert rows or query results, and delete matching rows. |
| Persistent views | Save read-only SQL queries over Lance tables and query them by name. |
| Arrow ingestion | Create tables from Arrow IPC streams through Flight SQL. |
| Full-text search | Search text with native Lance inverted indexes, BM25 scores and optional fuzzy matching. |
| Exact vector search | Rank eligible rows by L2, cosine or dot-product distance. |
| Approximate vector search | Build and maintain IVF_FLAT indexes and run explicitly approximate searches. |
| Server-side embeddings | Generate embeddings in SQL using executor-side OpenAI calls and a shared PostgreSQL cache. |
| Distributed execution | Run scans, joins and aggregations across Ballista executors. |
| Write recovery | Track durable write outcomes, reconcile interrupted operations and optionally deduplicate client retries. |
| Manual maintenance | Compact files, rewrite data in sorted order, and preview or clean up eligible old versions and orphan files. |

This is a development lakehouse, not a PostgreSQL replacement. General SQL transactions, `UPDATE`, upserts and `ALTER TABLE` are not supported. Index maintenance is manual. Normal serving mode authenticates accounts but does not enforce per-table or per-view permissions. A separate [authorization preview](docs/architecture/NAMESPACE_AUTHORIZATION.md) enforces namespace, table, and view grants in disposable environments only.

## Installation

### 1. Build

Install Rust **1.98 or newer**, a native compiler/linker toolchain, and Protocol Buffers compiler (`protoc`). From the repository root:

```sh
cargo build --locked --workspace
```

This builds `server`, `scheduler`, `executor` and `client-cli` in `target/debug/`. Use matching binaries from the same build for all services. Docker is not required.

The `server` executable (formerly `frontend`) uses the shared [`controller`](crates/controller/README.md) library. A separate application can run the same Flight SQL server without importing the OSS command line and add [SQL functions and read-only connectors](docs/architecture/QUERY_EXTENSIONS.md) with the matching `query-runtime` library. See [Embedding the server](docs/architecture/EMBEDDING_FRONTEND.md). Each server still serves one warehouse.

### 2. Configure storage

Create an S3-compatible bucket, then supply storage settings to the frontend and **every executor**. For MinIO:

```sh
export S3_ENDPOINT=http://localhost:9000
export S3_REGION=us-east-1
export S3_ACCESS_KEY_ID=YOUR_ACCESS_KEY
export S3_SECRET_ACCESS_KEY=YOUR_SECRET_KEY
export S3_ALLOW_HTTP=true
```

Use HTTPS outside trusted development networks. All executors must reach the same bucket. Export these variables in each service's shell; the scheduler does not need storage credentials.

### 3. Configure durable control state

Create a PostgreSQL database named `erica_control`. Put its connection settings in a private `.env` in the repository root:

```dotenv
PG_HOST=localhost
PG_PORT=5432
PG_USER=YOUR_USER
PG_PASSWORD=YOUR_PASSWORD
ERICA_CONTROL_DATABASE=erica_control
```

```sh
chmod 600 .env
```

The frontend loads `.env` automatically without overriding existing environment variables and initializes its control schema. Keep credentials out of SQL and source control. The current PostgreSQL client uses a non-TLS connection, so use a trusted development network.

PostgreSQL coordinates **one active frontend per catalog root**, not active-active frontends. Keep using the same control database and catalog root after a restart. Without PostgreSQL configuration, the frontend uses a local `.erica-state` directory instead; that directory must survive container or host replacement.

### 4. Start the services

Run each command in a separate terminal from the repository root. The frontend and executor terminals need the storage settings above.

**Scheduler:**

```sh
./target/debug/scheduler \
  --bind-host 127.0.0.1 --external-host 127.0.0.1 --bind-port 51050
```

**Executor:**

```sh
./target/debug/executor \
  --bind-host 127.0.0.1 --external-host 127.0.0.1 \
  --scheduler-host 127.0.0.1 --scheduler-port 51050 \
  --bind-port 51051 --bind-grpc-port 51052 --concurrent-tasks 1
```

**Frontend:**

```sh
./target/debug/server \
  --scheduler df://127.0.0.1:51050 \
  --catalog-root s3://YOUR_BUCKET/warehouse \
  --flight-bind 127.0.0.1:50060
```

For another local executor, repeat its command with unused ports, such as `--bind-port 51061 --bind-grpc-port 51062`. Keep the scheduler and executors on a trusted private network. To bind the frontend to a non-loopback address, configure password login and TLS.

## Examples and feature details

### Connect and run SQL

The Rust client connects to `http://127.0.0.1:50060` by default. Use `FLIGHT_SQL_URI` to change it. Run queries directly, and use `--update` for statements that change data or metadata:

```sh
./target/debug/client-cli 'SELECT 1 AS value'
./target/debug/client-cli --update 'CREATE TABLE events (id BIGINT, kind VARCHAR)'
./target/debug/client-cli --update "INSERT INTO events VALUES (1, 'created'), (2, 'updated')"
./target/debug/client-cli 'SELECT kind, COUNT(*) FROM events GROUP BY kind'
```

To run multiple statements in one connection, use `client-cli --interactive`. Put any connection options before `--interactive`. Finish each SQL statement with `;` (multiline input is supported). The shell chooses query or update automatically. Type `\r` on its own line to clear unfinished input, or `\q` to quit. One-shot commands still work as shown above.

```text
erica:root> SELECT catalog_name, schema_name
      ...> FROM information_schema.schemata;
```

The remaining SQL examples use the same one-shot query/update distinction. Arrow Flight SQL clients, including the ADBC Flight SQL driver, can also connect. Use autocommit mode; general transactions are not supported.

### Username and password login

The default no-login loopback listener is for local development. For managed users, configure the PostgreSQL control database from [Installation](#installation) and bootstrap the first Flight SQL administrator from a trusted operator shell. For example, in Bash:

```bash
read -rs -p 'Password for alice: ' password; printf '\n' >&2
printf '%s\n' "$password" | ./target/debug/server users bootstrap alice
unset password
```

Add these options to the usual frontend command:

```sh
--auth-managed-users --tls-cert /path/to/server-chain.pem --tls-key /path/to/server-key.pem
```

The first account is an administrator regardless of its username. On an existing account database, no one is promoted automatically: run `server users grant-admin NAME` from the operator shell and reconnect as that account. The operator CLI can also list, create, disable, enable, and reset accounts. Create and reset read the password from stdin. Use the same `ERICA_CONTROL_DATABASE` and `PG_*` settings as the frontend. Accounts and admin privileges are shared by frontends using that control database, not scoped to a particular warehouse.

The older `--auth-users FILE` option is still available for static file-based login instead. It requires TLS and a private verifier file generated with `server --password-verifier`. File changes require a frontend restart. Managed and file-based login cannot be combined.

Use a certificate whose name matches `--uri`. The CLI checks the normal certificate trust store; add `--ca-cert` for a private CA. Pass `--password-file` a protected file, or `-` to read the password from standard input. Do not put the password itself in the URI or command arguments.

```bash
./target/debug/client-cli --uri https://localhost:50060 --user alice \
  --ca-cert /path/to/ca.pem --password-file /path/to/password \
  'SELECT 1 AS value'
```

To open a shell instead, replace the SQL argument with `--interactive`. Use a password file or the environment fallback; `--password-file -` is not supported in interactive mode because stdin is used for SQL. `ERICA_REQUEST_ID` remains a one-shot option; the shell never automatically retries writes.

The flags take precedence over the existing `FLIGHT_SQL_URI`, `FLIGHT_SQL_USER`, `FLIGHT_SQL_CA_CERT`, and `FLIGHT_SQL_PASSWORD` environment fallbacks.

Standard ADBC Flight SQL clients can use `grpc+tls://localhost:50060` and the driver options `username` and `password`. For a private CA, pass the PEM text as `adbc.flight.sql.client_option.tls_root_certs`. No custom driver is required.

**Connect, run your SQL, then close the connection.** You don't need to store or refresh a token yourself. For a short-lived or serverless invocation, open one connection, reuse it for all statements in that invocation, and close it when you're done. For example, use `with dbapi.connect(...) as conn:` with Python ADBC. The Erica CLI closes its session automatically; clients that implement Flight's standard `CloseSession` release the session immediately. If a process exits without closing, its session expires on its own.

Sessions last **15 minutes from login** by default. On an authentication error, open a new connection with the same credentials. The Erica CLI tries this once for a read, only before a result stream starts. Other drivers may require your app to reconnect. Do not automatically replay a write or resume a partial result stream. Closing or expiring a session blocks new calls; it doesn't cancel work the server already accepted.

Configure these on the frontend only, if needed:

| Option | Default | Controls |
|---|---:|---|
| `--auth-session-ttl-seconds` | 900 | Lifetime of a login session |
| `--auth-max-sessions` | 1024 | Active logins, not TCP connections |
| `--auth-max-password-checks` | 2 | Simultaneous password verifications |

Disabling a managed account or resetting its password blocks its existing sessions on their next RPC. Re-enabling it permits a fresh login, not reuse of old sessions. Requests already admitted may finish. Managed authentication checks PostgreSQL on each authenticated RPC and fails closed if the account store is unavailable; restart the frontend if its database connection has been lost.

Every authenticated account can query and modify warehouse data; there are no per-table permissions. Managed accounts keep a stable ID across reconnects, resets, disable/enable, and frontend restarts. Durable write-retry ownership follows that ID, not the username. Old anonymous or file-login request IDs do not transfer to managed accounts; use the ledger or offline recovery to check their outcome.

### Manage users from Flight SQL

Connect with your managed administrator username and password using the same TLS Flight SQL driver as for queries. Then run `SHOW USERS` as a query and account changes as updates, one statement at a time:

```sql
SHOW USERS;
CREATE USER reporting_app PASSWORD ?;
ALTER USER reporting_app PASSWORD ?;
ALTER USER reporting_app DISABLE;
ALTER USER reporting_app ENABLE;
DROP USER IF EXISTS reporting_app;
```

For `CREATE USER` and password reset, bind one nonempty UTF-8 password (up to 1024 bytes) to the prepared statement. Do not substitute a quoted SQL literal. For example, with a Python ADBC Flight SQL connection already authenticated as the administrator:

```python
import getpass
import pyarrow as pa

with conn.cursor() as cursor:
    cursor.adbc_prepare("CREATE USER reporting_app PASSWORD ?")
    password = getpass.getpass("Initial password: ")
    cursor.adbc_statement.bind(pa.record_batch([pa.array([password])], names=["password"]))
    cursor.adbc_statement.execute_update()
```

`SHOW USERS` returns IDs, usernames, enabled status, and admin status, never passwords or verifiers. A regular user gets permission denied. Granting administrator status and changing admin accounts stay in the trusted operator CLI. SQL admins manage regular users and cannot drop an administrator. Ordinary roles and grants are available only in the separate [authorization preview](docs/architecture/NAMESPACE_AUTHORIZATION.md).

Use `DISABLE` if you want to keep the account. `DROP USER` permanently removes it and rejects its sessions on their next request, without deleting warehouse data or write history. `IF EXISTS` makes a missing account a no-op. Creating the same username again gives it a new ID; it does not inherit the old account's sessions or write-retry ownership.

Account updates run on the frontend, outside the warehouse write ledger, and don't accept warehouse replay IDs. After an ambiguous network failure, check `SHOW USERS` or verify the password through a fresh login before deciding whether to repeat the command. Before retrying `DROP USER`, check the account ID as well as the name.

### Tables and optional namespaces

A fresh warehouse has an implicit root and **no prebuilt namespaces**. `orders` means a root table; `sales.orders` means a table inside `sales`. There is no namespace search or fallback.

```sql
CREATE NAMESPACE sales;
CREATE NAMESPACE sales.analytics;
CREATE TABLE sales.analytics.orders (id BIGINT, amount DECIMAL(12, 2));

INSERT INTO sales.analytics.orders VALUES (1, 19.50), (2, 42.00);
SELECT * FROM sales.analytics.orders ORDER BY id;

DROP TABLE sales.analytics.orders;
DROP NAMESPACE sales.analytics;
DROP NAMESPACE sales;
```

Create parents explicitly and empty a namespace before dropping it. Existing objects keep their paths. If you previously relied on the implicit `erica.public` default, qualify those names (for example, `erica.public.orders`). The explicit `CREATE DATABASE` and `CREATE SCHEMA` commands remain available for compatibility. Dropping a table unregisters it; it does not immediately reclaim its stored files. Upgrade the frontend, scheduler and executors together before using the new naming model.

### Insert, delete, join and aggregate

```sql
CREATE TABLE customers (id BIGINT, name VARCHAR);
CREATE TABLE orders (id BIGINT, customer_id BIGINT, amount DECIMAL(12, 2));

INSERT INTO customers VALUES (1, 'Ada'), (2, 'Lin');
INSERT INTO orders VALUES (10, 1, 25.00), (11, 1, 15.00), (12, 2, 30.00);

SELECT c.name, COUNT(*) AS orders, SUM(o.amount) AS total
FROM customers c JOIN orders o ON c.id = o.customer_id
GROUP BY c.name
HAVING SUM(o.amount) >= 30
ORDER BY total DESC;

CREATE TABLE selected_orders (id BIGINT, customer_id BIGINT, amount DECIMAL(12, 2));
INSERT INTO selected_orders SELECT * FROM orders WHERE amount >= 25;
DELETE FROM selected_orders WHERE id = 12;
```

Queries also support CTEs, subqueries, outer/semi/anti joins, window functions and grouping sets. Individual operations publish Lance snapshots; there is no general multi-statement transaction API.

### Persistent SQL views

```sql
CREATE VIEW customer_totals AS
SELECT customer_id, SUM(amount) AS total
FROM orders
GROUP BY customer_id;

SELECT * FROM customer_totals WHERE total > 100 ORDER BY total DESC;
DROP VIEW IF EXISTS customer_totals;
```

Run `CREATE VIEW` and `DROP VIEW` with `client-cli --update`. A view stores its definition, not query results. Unqualified names in new definitions resolve at the root, even when the view is in a named namespace. Existing views keep their original name bindings. Each new query uses current base-table snapshots. Views appear as `VIEW` in SQL and Flight SQL metadata. Drop a view before dropping its base tables. This release supports read-only views over ordinary Lance tables, including joins and aggregations; nested views, search table functions, and materialized views are not supported.

### Arrow ingestion and metadata

Create a table from an Arrow IPC **stream** file:

```sh
./target/debug/client-cli --ingest imported input.arrow
```

Ingestion is create-only, not append or upsert. Flight SQL exposes catalog, schema, table and column metadata. It represents the root as `__erica_root` / `__root`; these are not stored Lance namespaces. Deeper namespaces use the first component as the catalog and the remaining components as a dotted schema. SQL metadata is also available:

```sql
SELECT table_schema, table_name FROM information_schema.tables;
SELECT * FROM system.tables;
```

### Full-text search

```sql
CREATE TABLE articles (id BIGINT, body VARCHAR);
INSERT INTO articles VALUES (1, 'Rust database engine'), (2, 'Distributed SQL analytics');

CREATE INDEX articles_body_fts ON articles USING INVERTED (body);

SELECT id, body, _score
FROM fts_search('articles', 'body', 'database')
ORDER BY _score DESC
LIMIT 10;

SELECT id, _score FROM fts_search('articles', 'body', 'databse', 1);
SELECT * FROM fts_indexes('articles');

CALL optimize_fts_index('articles', 'articles_body_fts');
CALL drop_fts_index('articles', 'articles_body_fts');
```

`_score` is a BM25 score; higher is better. Optional fuzziness is `0`, `1` or `2`. Exact matching includes newly appended, unindexed rows. Fuzzy matching requires full inverted-index coverage on the current snapshot; optimize after appends before using it. Deletes are respected by fresh queries.

### Exact vector search

Store vectors as fixed-size arrays of `REAL` (`Float32`):

```sql
CREATE TABLE points (id BIGINT, category VARCHAR, embedding REAL[2]);
INSERT INTO points VALUES
  (1, 'science', [1.0, 0.0]),
  (2, 'science', [0.8, 0.2]),
  (3, 'art', [0.0, 1.0]);

SELECT id, _distance
FROM vector_search('points', 'embedding', [1.0, 0.0], 'l2')
WHERE category = 'science'
ORDER BY _distance ASC NULLS LAST
LIMIT 5;
```

This form exposes an exact scored relation: normal SQL filters, sorting and limits determine the result. Supported query shapes can use native Lance top-k execution without changing exact semantics. No vector index is required.

Metrics are `l2` (default, **squared** Euclidean distance), `cosine` (`1 − cosine similarity`) and `dot` (`1 − dot product`). Lower `_distance` is better. Query dimensions must match the column; use compatible embedding models for stored and query vectors.

### Approximate vector search and manual indexes

```sql
CREATE INDEX points_vector_idx ON points USING IVF_FLAT (embedding)
WITH (num_partitions = 1, metric = 'l2');

SELECT id, _distance
FROM vector_search_ann('points', 'embedding', [1.0, 0.0], 'l2', 1)
WHERE category = 'science'
ORDER BY _distance ASC NULLS LAST
LIMIT 5;

SELECT * FROM vector_indexes('points');
CALL optimize_vector_index('points', 'points_vector_idx');
CALL drop_vector_index('points', 'points_vector_idx');
```

The final argument is `nprobes`: how many IVF partitions to search. The one-partition example suits the tiny fixture; choose partition/probe counts for your real data. Fewer probes can reduce work but may miss closer neighbors.

The SQL-bounded ANN form requires a local ascending `_distance` ordering and literal `LIMIT` (up to 10,000 including offset). Unsupported shapes fail explicitly. To join ANN results, bound the search inside a subquery first. Only one vector index per column is supported; its metric must match the search. Appended rows remain searchable before manual optimization.

### Server-side embeddings

Embeddings are optional. Set `OPENAI_API_KEY` on every executor and configure the same profile on the frontend and executors:

```dotenv
EMBEDDING_PROVIDER=openai
EMBEDDING_MODEL=text-embedding-3-small
EMBEDDING_DIMENSIONS=1536
```

The executor embedding runtime also loads `.env`. Use the existing control database for the shared cache, or configure `EMBEDDING_CACHE_DATABASE` and optional `EMBEDDING_CACHE_PG_HOST`, `PORT`, `USER` and `PASSWORD` settings (each with the `EMBEDDING_CACHE_PG_` prefix).

```sql
CREATE TABLE documents (id BIGINT, body VARCHAR, embedding REAL[1536]);

INSERT INTO documents
SELECT id, body, embed('default', body) FROM articles;

SELECT id, body, _distance
FROM vector_search('documents', 'embedding', embed('default', 'database engine'), 'cosine')
ORDER BY _distance ASC NULLS LAST
LIMIT 5;
```

Document inputs are batched; inline query text is embedded once per search task execution. Matching cached inputs reuse stored vectors regardless of age. NULL input produces NULL. Provider requests can incur charges, and interrupted calls can be repeated on retries. Keep API keys out of SQL. Currently supported models are `text-embedding-3-small` and `text-embedding-3-large`.

### Write tracking and retry identity

Inspect durable operation outcomes:

```sql
SELECT operation_id, table_name, state, affected_rows
FROM system.write_operations;
```

For an intentional retry, send the same request UUID and identical statement or ingestion payload:

```sh
export ERICA_REQUEST_ID="$(python3 -c 'import uuid; print(uuid.uuid4())')"
./target/debug/client-cli --update "INSERT INTO events VALUES (3, 'created')"
# If the response is lost, repeat the exact command with the same ID.
unset ERICA_REQUEST_ID
```

Do not reuse an ID for a new operation. An uncertain write stays blocked until its commit or a safe fence is established; do not blindly resubmit it with a new ID. Recovery protects write outcomes, not resumption of a scheduler's lost job graph or a partially delivered query result.

### Manual table maintenance

```sql
CALL compact_table('orders', 1000000);
CALL rewrite_table('orders', 'id', 1000000);
```

Compaction merges eligible fragments and materializes deletions. Sorted rewrite rewrites the table in ascending, NULL-last order on one supported column. Both currently require unindexed tables without stable row IDs and run as one executor task. Physical layout does not guarantee SQL result ordering; use `ORDER BY` when needed.

Retention and orphan cleanup are **offline** operations. Stop the active frontend and quiesce all readers, writers and workers using that catalog before running them with the same storage and control settings:

```sh
# Preview only:
./target/debug/server --catalog-root s3://YOUR_BUCKET/warehouse \
  --cleanup-table orders --retain-days 30

# Execute after reviewing the preview:
./target/debug/server --catalog-root s3://YOUR_BUCKET/warehouse \
  --cleanup-table orders --retain-days 30 \
  --execute-cleanup --confirm-quiescent
```

Add `--orphans-only` to restrict cleanup to eligible orphan files. Retention must be at least seven days. Current, tagged and recovery-required history is protected. Cleanup is not automatic, does not garbage-collect dropped tables, and a failed or interrupted destructive cleanup retains a write barrier rather than assuming success.
