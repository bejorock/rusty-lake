# Query and load data

Start the services using [Setup](SETUP.md). The examples below assume a fresh warehouse. In [protected mode](ACCESS.md#warehouse-authorization-preview), use an administrator for root creation or run the examples in a namespace where your account has the necessary grants.

## Connect with the CLI

```sh
./target/debug/client-cli 'SELECT 1 AS value'
./target/debug/client-cli --update 'CREATE TABLE events (id BIGINT, kind VARCHAR)'
./target/debug/client-cli --interactive
```

Pass read SQL directly; use `--update` for commands that change data, accounts, or the catalog. The interactive shell chooses automatically. Finish each statement with `;`, including multiline statements. Use `\r` on its own line to clear unfinished input and `\q` to exit. There is no `USE` or namespace search path: qualify non-root names. For authenticated connections, see [Connect over TLS](ACCESS.md#connect-over-tls).

## Connect with Python ADBC

Install the standard Flight SQL driver and PyArrow (`pip install adbc-driver-flightsql pyarrow`). For a local plaintext listener:

```python
from adbc_driver_flightsql import dbapi

with dbapi.connect("grpc://127.0.0.1:50060", autocommit=True) as conn:
    with conn.cursor() as cursor:
        cursor.execute("SELECT 1 AS value")
        print(cursor.fetch_arrow_table())
```

Use `grpc+tls://` and the [TLS options](ACCESS.md#connect-over-tls) with an authenticated server. Close connections when done. Use `cursor.execute` for reads or `cursor.fetch_record_batch()` to consume large results batch by batch instead of collecting the full table. Use separate cursors for independent statements.

Send exactly one statement per request. To write, use Flight SQL `ExecuteUpdate`, or prepare an update and execute it as an update. For example, using the same connection and a fresh `events` table name:

```python
with conn.cursor() as cursor:
    cursor.adbc_prepare("CREATE TABLE events (id BIGINT, kind VARCHAR)")
    cursor.adbc_statement.execute_update()
with conn.cursor() as cursor:
    cursor.adbc_prepare("INSERT INTO events VALUES (1, 'created')")
    print(cursor.adbc_statement.execute_update())  # 1 affected row
```

General transactions are not supported; use autocommit. General parameter binding is not supported, even on prepared statements. The password parameter in [account administration](ACCESS.md#manage-users-over-flight-sql) is a specific exception. Use Arrow ingestion for bulk values rather than building large SQL strings or interpolating untrusted input.

### Prepared queries and result streams

Preparation of a read can pin table versions. Reprepare after changing data or indexes if you need a fresh snapshot. Flight result tickets are single-use, and prepared handles and pending tickets expire after five minutes; the authenticated connection that created them must consume them. Close prepared statements you no longer need and consume each result once. If a read fails partway through, discard partial results before starting a new read; do not reuse the ticket or assume a new query has the same snapshot. See [Flight SQL driver options](https://arrow.apache.org/adbc/current/driver/flight_sql.html) for client-side timeouts and message limits. rusty-lake is not a PostgreSQL-wire endpoint.

## Create namespaces, tables, and views

A fresh warehouse has an implicit root and no pre-created namespaces. `orders` is a root table; `sales.analytics.orders` is a different table. Create namespace parents explicitly. Run these statements in order, one per request or together in the interactive CLI:

```sql
CREATE NAMESPACE sales;
CREATE NAMESPACE sales.analytics;
CREATE TABLE sales.analytics.orders (id BIGINT, customer_id BIGINT, amount DECIMAL(12, 2));

INSERT INTO sales.analytics.orders VALUES (1, 10, 19.50), (2, 10, 42.00), (3, 20, 11.00);
CREATE VIEW sales.analytics.customer_totals AS
SELECT customer_id, SUM(amount) AS total
FROM sales.analytics.orders
GROUP BY customer_id;

SELECT * FROM sales.analytics.customer_totals ORDER BY total DESC;
```

Views store the query, not its results. New queries read current base-table snapshots. Unqualified table names in a new view resolve at the warehouse root, even if the view itself is nested. Qualify base tables explicitly. Views support ordinary Lance table scans, including joins and aggregates, but not nested views, search table functions, or materialization. Drop dependent views before dropping base tables; namespace drops require an empty namespace. Dropping a table unregisters it; it does not immediately reclaim its files.

Each catalog path component uses ASCII letters, digits, or underscores. Unquoted identifiers fold to lowercase; double-quote a component to keep its case. System schema names such as `system` and `information_schema` are reserved for namespaces. Use bare names at the root or explicit dotted paths; there is no session namespace switch.

| Object | Create | Remove |
|---|---|---|
| Namespace | `CREATE NAMESPACE [IF NOT EXISTS] path` | `DROP NAMESPACE [IF EXISTS] path` (empty only) |
| Table | `CREATE TABLE [IF NOT EXISTS] path (columns…)` | `DROP TABLE [IF EXISTS] path` (drop dependent views first) |
| View | `CREATE VIEW path AS SELECT …` | `DROP VIEW [IF EXISTS] path` |
| Compatibility database/schema | `CREATE DATABASE` and `CREATE SCHEMA` in ordinary mode only | `DROP DATABASE` and `DROP SCHEMA` in ordinary mode only |

Use `CREATE TABLE` with a column definition followed by `INSERT … SELECT`, not `CREATE TABLE AS SELECT` or `CREATE OR REPLACE VIEW`. Cascade and temporary tables are not supported. Compatibility commands are not prerequisites for using namespaced tables. `CREATE DATABASE name` creates the named namespace with a `public` child; follow the named path explicitly in SQL. To remove the example, drop `sales.analytics.customer_totals`, then `sales.analytics.orders`, then `sales.analytics` and `sales`, in that order. Only remove fixtures you own.

## Query and modify data

```sql
CREATE TABLE customers (id BIGINT, name VARCHAR);
INSERT INTO customers VALUES (10, 'Ada'), (20, 'Lin');

SELECT c.name, COUNT(*) AS orders, SUM(o.amount) AS total
FROM customers AS c JOIN sales.analytics.orders AS o ON c.id = o.customer_id
GROUP BY c.name
HAVING SUM(o.amount) >= 20
ORDER BY total DESC;

CREATE TABLE selected_orders (id BIGINT, customer_id BIGINT, amount DECIMAL(12, 2));
INSERT INTO selected_orders
SELECT id, customer_id, amount FROM sales.analytics.orders WHERE amount >= 20;
DELETE FROM selected_orders WHERE id = 2;
```

SQL supports CTEs, subqueries, inner and outer joins, semi/anti joins, grouping sets, and window functions. Use `ORDER BY` when the application depends on row order. Use `EXPLAIN SELECT …` to inspect a plan. For literal pattern characters in `LIKE`, use backslash; custom escape characters are not supported. A nullable `NOT IN` source is not equivalent to `NOT EXISTS`; unsupported distributed null-aware subquery shapes are rejected rather than silently treated as ordinary anti-joins.

`INSERT` supports `VALUES` and query results, including an explicit target column list. Supply values compatible with the target types and `NOT NULL` declarations. `DELETE` can be filtered or remove all rows. Start with a `SELECT` using the same predicate before deleting. General `UPDATE`, upsert, `RETURNING`, and general `ALTER TABLE` are not supported; protected owner transfers are a narrow exception. Direct `COPY` and external table DDL are not import paths. See [write recovery](OPERATIONS.md#track-and-retry-writes) for uncertain outcomes.

## Ingest Arrow data

Use ingestion when you already have Arrow data, or use SQL `INSERT` for values and results from existing warehouse tables. To build a small Arrow IPC **stream** file (not a Parquet or Arrow IPC file-format container):

```python
import pyarrow as pa

batch = pa.record_batch({"id": [1, 2], "label": ["one", "two"]})
with pa.OSFile("input.arrow", "wb") as output:
    with pa.ipc.new_stream(output, batch.schema) as writer:
        writer.write_batch(batch)
```

```sh
./target/debug/client-cli --ingest imported input.arrow
./target/debug/client-cli 'SELECT id, label FROM imported ORDER BY id'
```

The ingest reports two affected rows. An optional trailing integer sets `max_rows_per_file`. At the Flight SQL protocol level, ingest options `max_rows_per_file` and `max_bytes_per_file` accept positive integer strings. They tune file layout, not upload size. Ingestion is create-only: it cannot overwrite or append to an existing table. The server receives and validates the entire upload before it can publish the table. A disconnect during upload leaves no partial registration; after publication starts a lost reply requires [outcome recovery](OPERATIONS.md#track-and-retry-writes), not an assumption that nothing happened. See [upload limits](CONFIGURATION.md#flight-sql-server). Compatible ADBC Flight SQL versions can also stream Arrow data:

```python
import pyarrow as pa

with conn.cursor() as cursor:
    batch = pa.record_batch({"id": [1, 2], "label": ["one", "two"]})
    cursor.adbc_ingest("imported", batch, mode="create")
```

These are alternatives on a fresh target. For a namespaced ADBC target such as `sales.analytics.imported`, create its parents first, then pass `"imported"` as the table name, `catalog_name="sales"`, and `db_schema_name="analytics"`. For a single-level namespace use `catalog_name="__erica_root"` and the namespace name as `db_schema_name`; use the dotted remainder for deeper namespaces. In protected mode the uploader needs the same namespace access as for `CREATE TABLE` and becomes the table owner. After ingestion, use `INSERT` to append data.

## Discover tables and columns

```sql
SELECT catalog_name, schema_name FROM information_schema.schemata;
SELECT table_catalog, table_schema, table_name, table_type FROM information_schema.tables;
SELECT column_name, data_type, is_nullable
FROM information_schema.columns
WHERE table_catalog = 'sales' AND table_schema = 'analytics' AND table_name = 'orders';
```

Apps can use standard Flight SQL discovery (`conn.adbc_get_objects(depth="db_schemas")` for namespaces, or `depth="all"` including columns). It includes empty visible namespaces. Flight SQL presents the implicit root as `__erica_root` / `__root`, and a single-level namespace such as `sales` as `__erica_root` / `sales`. Deeper paths use the first component as the catalog and the remainder as a dotted schema. Use the original path in SQL. Prefer Flight metadata for readable names of deep namespaces; SQL `information_schema` may show an internal encoded schema name.

Protected mode filters discovery by access and hides stored view definitions. It does not expose unfiltered `system.*` views. In ordinary mode, `system.tables` shows table versions and fragment counts.
