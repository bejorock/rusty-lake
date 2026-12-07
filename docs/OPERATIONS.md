# Operate the warehouse

Use matching binaries and preserve the catalog root and control state across restarts. You can use PostgreSQL control state or a durable local journal for a single-host deployment. See [Setup](SETUP.md#set-up-durable-postgresql-control-state).

## Track and retry writes

In ordinary mode, inspect durable write records with:

```sql
SELECT operation_id, table_schema, table_name, state, affected_rows
FROM system.write_operations;
```

Protected mode does not expose this unfiltered view. A trusted operator can stop the protected server and run `server --catalog-root "$ROOT" --control-database "$CONTROL_DB" --access-inventory` against the same bound warehouse to check access and the pending-operation count. The inventory is not an end-user privilege listing.

An [embedded scoped frontend](architecture/EMBEDDING_FRONTEND.md#opt-in-to-write-journal-inspection) can instead opt in to `SHOW WRITE OPERATIONS` for explicitly authorized warehouse sessions. This lists pending operation IDs from the journal selected at login; it does not verify or unblock any operation.

For an intentional retry, generate and save the UUID **before** the first attempt. The one-shot CLI uses `ERICA_REQUEST_ID`; Flight SQL clients can send the lowercase `erica-request-id` RPC header on the write. Repeat the *same* statement or ingestion payload, as the same account, to the same destination. Do not reuse an ID for another operation.

```sh
# events is the table from the README quickstart.
request_id="$(python3 -c 'import uuid; print(uuid.uuid4())')"
ERICA_REQUEST_ID="$request_id" ./target/debug/client-cli \
  --update "INSERT INTO events VALUES (3, 'created')"
# If you lose the reply, use the saved request_id and exactly the same statement.
```

For Python ADBC, set the header on the write statement rather than on a connection shared by different operations. Here `conn` is the connection from [SQL](SQL.md#connect-with-python-adbc) and `request_id` is the previously saved UUID:

```python
with conn.cursor() as cur:
    stmt = cur.adbc_statement
    stmt.set_options(**{"adbc.flight.sql.rpc.call_header.erica-request-id": request_id})
    stmt.set_sql_query("INSERT INTO events VALUES (3, 'created')")
    affected_rows = stmt.execute_update()
```

A matching committed retry returns the recorded outcome rather than writing again. A pending write must be reconciled before a conflicting write can proceed; a fenced write did not publish and its ID cannot be reused. Do not change the ID to work around an uncertain outcome. Managed accounts retain retry ownership across reconnects and password resets, but dropping and recreating a username does not preserve it. Account and grant administration commands are not warehouse writes and do not accept these IDs.

When a write returns `UNKNOWN` or the connection drops, retain the original request UUID, exact statement or Arrow payload, destination, and account. If the response supplies `erica-operation-id`, save it for the operator; `erica-write-outcome: unknown` is not evidence that the write failed. If you never supplied a request UUID, do not issue the statement again to find out what happened. Inspect the ledger or ask the warehouse operator to reconcile it.

Scoped [`DELETE`](architecture/EMBEDDING_FRONTEND.md#opt-in-to-filtered-row-deletion), [`DROP VIEW`](architecture/EMBEDDING_FRONTEND.md#opt-in-to-view-deletion), [`DROP TABLE`](architecture/EMBEDDING_FRONTEND.md#opt-in-to-table-deletion), and [`DROP NAMESPACE`](architecture/EMBEDDING_FRONTEND.md#opt-in-to-namespace-deletion) require a client request UUID. Reuse it with the exact statement in the same warehouse. A `DELETE` retry does not evaluate the predicate again, even if rows were added later. A drop retry confirms only the original drop; it never drops a replacement or infers success from absence. `DROP TABLE` leaves its data files intact. `DROP NAMESPACE` only removes an empty namespace; it never cascades.

Scoped [table ownership transfer](architecture/EMBEDDING_FRONTEND.md#opt-in-to-table-ownership-transfer) also requires a client request UUID. An authorized retry of the exact statement retrieves only the original transfer receipt. It never changes the current owner or re-resolves the target user.

Scoped [FTS index optimization](architecture/EMBEDDING_FRONTEND.md#opt-in-to-full-text-index-optimization) and [FTS index deletion](architecture/EMBEDDING_FRONTEND.md#opt-in-to-full-text-index-deletion) also require a request UUID. Retrying the exact call retrieves the original result without rebuilding an index or removing a same-name replacement. Index deletion removes only the manifest entries, not the index files. Use a new UUID only for a new operation, not to get past an unresolved write.

## Recover an interrupted write

For a scoped warehouse with [manual recovery enabled](architecture/EMBEDDING_FRONTEND.md#opt-in-to-write-operation-recovery), an authorized operator sends `RECOVER WRITE OPERATION '<operation-uuid>'` as a statement update on that warehouse’s connection. It only records an exact, already-published commit in the bound journal. If the evidence is inconclusive, leave the barrier in place and investigate. Do not resend the original write under a different request ID or use the fixed-warehouse recovery command on a scoped journal.

For a fixed warehouse, keep the exact catalog root and journal or PostgreSQL database used by the original server. Prefer the recorded operation UUID when troubleshooting; it is not the client request UUID. With the server stopped and activity against the warehouse quiescent, use:

```sh
./target/debug/server --catalog-root "$ROOT" \
  --control-database "$CONTROL_DB" --recover-write "$OPERATION_ID"
```

For a local journal, omit `--control-database` and use the original `--state-dir` with no PostgreSQL control database configured. Recovery checks Lance history for a committed result or safely fences a late publication when supported. Read the returned state before resuming work:

| Recovery result | What to do |
|---|---|
| Committed | Use the recorded result. A matching client retry can retrieve it without repeating the mutation. |
| Fenced | The original operation cannot publish. Recheck data and permissions before intentionally submitting a new operation with a new request ID. |
| Pending or command failed without resolving it | Keep the affected scope blocked. Check storage and database connectivity, the configured root and generation, and any surviving workers before retrying recovery. |

Do not clear or replace durable state to unblock serving. Recovering a write outcome does not resume a scheduler job graph or a partially delivered read stream. A failed destructive cleanup is different from a journaled Lance publication: it does not have a single commit slot that can be fenced.

## Compact or sort a table

```sql
CALL compact_table('sales.analytics.orders', 1000000);
CALL rewrite_table('sales.analytics.orders', 'id', 1000000);
```

Compaction merges eligible fragments and materializes deletions. Sorted rewrite writes rows in ascending, NULL-last order on one supported column (integer, floating-point, text, or Boolean types supported by the command). Physical layout is not SQL ordering; keep using `ORDER BY` in queries. The row target is optional and defaults to 1,000,000. The allowed target is 1–100,000,000 rows. Both operations currently require unindexed tables without stable row IDs and run on one executor. The sorted rewrite can be expensive for a large table. Schedule the rewrite during a maintenance window, verify rows and layout afterward, and create or rebuild search indexes separately if needed. In protected mode only the table owner or a member of the owning role can run them, and namespace `USAGE` still applies. Index optimization is a separate [manual search operation](SEARCH.md).

## Preview and execute offline cleanup

Stop the server and quiesce **all** readers, writers, and workers using the catalog before cleanup, including direct Lance clients. Use the same catalog root, storage credentials, and control settings as the server. With PostgreSQL configuration already in the environment or `.env`, preview first:

```sh
./target/debug/server --catalog-root "$ROOT" \
  --cleanup-table sales.analytics.orders --retain-days 30
```

After reviewing the candidates and confirming quiescence, add `--execute-cleanup --confirm-quiescent` to delete them. Add `--orphans-only` to restrict either command to eligible orphan files. Retention must be at least seven days. Cleanup protects current, tagged, and recovery-required history. It does not garbage-collect dropped tables. A failed or interrupted destructive cleanup keeps a write barrier for operator investigation rather than assuming success. In protected mode use the same bound database and read the [operator guidance](architecture/NAMESPACE_AUTHORIZATION.md) before attempting recovery or cleanup. `--orphans-only` does not remove manifest versions and does not force deletion of recent unverified files. Save the preview and result to your operational records; the result includes removed bytes and failed deletions. Reopen with the same control state and verify the table is readable before returning it to use.

## Diagnose a problem

| Symptom | First check |
|---|---|
| Server will not start or refuses ownership | Check for another owner of the same root. Verify the original journal or PostgreSQL database and mode. Do not start with an empty replacement ledger. |
| `SELECT 1` works but table queries time out | Check executor registration, advertised addresses, worker logs and storage access from the worker. A source-free query does not prove distributed scans work. |
| Unauthenticated or expired result handle | Reconnect if the session ended; submit a fresh read or reprepare. Do not automatically repeat an uncertain write. |
| Table is missing for one user | Check the fully qualified path, ancestor `USAGE`, table or view `SELECT`, and required view dependencies. Compare metadata as that user. |
| Ingestion reports a size limit | Distinguish a single Arrow message from the cumulative upload. Adjust batch size or [upload settings](CONFIGURATION.md#flight-sql-server) as appropriate. |
| Fuzzy search rejects appended rows or ANN finds no usable index | Inspect coverage and index metric, optimize or build the appropriate index, and use a fresh query snapshot. Use exact vector search when approximation is not acceptable. |
| Write timed out or returned an operation ID | Use [write recovery](#recover-an-interrupted-write); scheduler status alone cannot prove the write did not publish. |
