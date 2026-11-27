# Warehouse authorization preview

The single-warehouse preview enforces ordinary roles and user grants on namespaces, tables, and views. Use it on a disposable warehouse only. Normal serving mode does not enforce these grants.

## Try it on a disposable warehouse

Use a dedicated PostgreSQL control database, a disposable Lance catalog root, and managed Flight SQL accounts with TLS. Bootstrap the first administrator with `server users bootstrap NAME --control-database DB`, then start:

```sh
target/debug/server --catalog-root /path/to/disposable/catalog \
  --control-database DB --auth-managed-users --namespace-authorization-preview \
  --scheduler df://127.0.0.1:51050 \
  --tls-cert server.pem --tls-key server.key --flight-bind 127.0.0.1:59860
```

Use a standard Flight SQL client; send the examples below as updates, one statement per request. Account creation still uses `CREATE USER name PASSWORD ?` with an Arrow password parameter. `SHOW USERS` stays available to administrators. Role, grant, and catalog commands work without workers; start a matching scheduler and executor for queries, search, `INSERT`, and `DELETE`.

The first preview startup binds the control database to that catalog root. A current server will reject ordinary startup with the same control database or preview startup against another root. This is not a storage firewall: do not point another controller, an old binary, or a direct Lance writer at a protected catalog. Administrative offline recovery still uses the same control database and root.

## Example

As a managed administrator, assuming Alice already has an account:

```sql
CREATE ROLE analysts;
GRANT ROLE analysts TO USER alice;
CREATE NAMESPACE sales;
GRANT USAGE, CREATE ON NAMESPACE sales TO ROLE analysts;
```

As Alice:

```sql
CREATE NAMESPACE sales.archive;
GRANT USAGE ON NAMESPACE sales.archive TO USER bob;
ALTER NAMESPACE sales.archive OWNER TO ROLE analysts;
```

The grant on `sales.archive` does not give Bob `USAGE` on `sales`. If the owner of `sales` also grants Bob `USAGE` there, he can reach the child. He still needs `CREATE` on `sales.archive` to create under it, or must become a member of its owning role.

```sql
REVOKE CREATE ON NAMESPACE sales FROM ROLE analysts;
REVOKE ROLE analysts FROM USER alice;
DROP ROLE analysts;
```

The last statement is denied until `sales.archive` is reassigned or dropped. An administrator can explicitly reassign it with `ALTER NAMESPACE sales.archive OWNER TO USER another_user`. An existing namespace without recorded ownership can be adopted with the same statement; no owner is inferred. Adopt ancestors explicitly as well if they need to be traversed.

## Give someone access to a table or view

As the owner of `sales.archive` (or a member of its owning role):

```sql
CREATE TABLE sales.archive.orders (id BIGINT);
CREATE VIEW sales.archive.order_ids AS SELECT id FROM sales.archive.orders;
GRANT SELECT ON TABLE sales.archive.orders TO USER bob;
GRANT SELECT ON VIEW sales.archive.order_ids TO USER bob;
GRANT INSERT, DELETE ON TABLE sales.archive.orders TO USER bob;
```

Bob needs `USAGE` along both `sales` and `sales.archive`. A view runs with **Bob's** permissions: access to the view alone cannot reveal rows from an unreadable table. FTS and vector search also require `SELECT` on the searched table. In this preview, `INSERT` and `DELETE` additionally require `SELECT` on their target, and any tables read by the statement must be readable. Flight SQL discovery lists only readable relations; unreachable namespaces and unreadable views are omitted.

Relations belong to their creator. An administrator can explicitly adopt existing unowned objects or transfer ownership using `ALTER TABLE name OWNER TO USER name` or `ALTER VIEW name OWNER TO ROLE name`. Admin status alone does not grant data access. Owners can grant privileges and drop their own objects, and can transfer ownership to a role they belong to. Dropping and recreating a table or view does not restore old grants.

SQL embedding generation, legacy database/schema DDL, and unfiltered operational system tables remain disabled in protected sessions. Destructive cleanup is not a SQL user operation. Previously prepared reads and unconsumed tickets are rechecked before use. Revoking access does not cancel a result stream whose execution was already admitted.

## Manage search indexes

The table owner (or a current member of the owning role) may create, optimize, and drop FTS and vector indexes. `USAGE` is still required along the namespace path. `SELECT` allows search and index inspection, not index changes. Administrator status alone does not grant index maintenance.

For an owned table `sales.archive.documents` with `body VARCHAR` and `embedding REAL[2]`:

```sql
CREATE INDEX body_fts ON sales.archive.documents USING INVERTED (body);
CREATE INDEX embedding_ann ON sales.archive.documents USING IVF_FLAT (embedding)
  WITH (num_partitions = 1, metric = 'l2');
CALL optimize_fts_index('sales.archive.documents', 'body_fts');
CALL optimize_vector_index('sales.archive.documents', 'embedding_ann');
CALL drop_fts_index('sales.archive.documents', 'body_fts');
CALL drop_vector_index('sales.archive.documents', 'embedding_ann');
```

Ownership is checked when the update executes, not when it is prepared. An admitted update uses the existing protected write gate and index recovery journal. If its reply is lost, the original active account can retry the same request ID to retrieve the committed result without publishing again, even after a transfer. A new update requires current ownership. The new owner cannot claim the old owner's request ID.

## Compact or rewrite a table

The same ownership and namespace rules apply to compaction and sorted rewrites. `SELECT`, `INSERT`, and `DELETE` grants are not sufficient, and administrators must own the table or belong to its owning role. The table must have no indexes and must not use stable row IDs.

```sql
CALL compact_table('sales.archive.documents');
CALL rewrite_table('sales.archive.documents', 'body', 1000000);
```

These commands use the existing Ballista maintenance and recovery paths. They preserve live rows and table identity; sorting the stored data does not guarantee SQL result order without `ORDER BY`. Ownership is checked at execution. As with index updates, only the original active account can retrieve a committed result using the same request ID, and a replay does not publish again. Historical version and orphan cleanup remain separate offline operator actions.

## Create a table from Arrow

Standard Flight SQL bulk ingestion supports **create only** in protected mode. With a managed ADBC connection and an Arrow `batch`, an account with `USAGE` along the path and `CREATE` on `sales.archive` can run:

```python
with connection.cursor() as cursor:
    rows = cursor.adbc_ingest(
        "uploaded_orders", batch, mode="create",
        catalog_name="sales", db_schema_name="archive",
    )
```

Supply namespace components in the catalog/schema options, not in the table name. The uploader owns the new table and can grant access as with SQL `CREATE TABLE`. Only administrators can create at the implicit root. Existing tables are never overwritten; use a separately authorized SQL `INSERT` for additions.

The server spools the upload before taking the catalog gate. An interrupted transfer publishes nothing. After upload, it checks the current account and grants before recording the recoverable write, so permission revoked during the transfer cannot authorize publication. A committed retry with the original request ID, same payload and destination returns the stored row count only to the same active account; it does not publish again. Older ownerless records still replay without authentication in normal mode, but are not claimed by named accounts after authentication is enabled. If a retry straddles that change, an operator must inspect the original outcome rather than resubmit blindly.

## Enforcement and recovery

- The implicit root is not owned or grantable. Only administrators can create immediate children there. A new named namespace is owned by its creator.
- `USAGE` must hold along the path. `CREATE` applies to immediate children of its target. Owners have implicit `USAGE` and `CREATE` on that namespace, not on independently owned children. Drop is non-cascading and requires ownership. Admin status does not grant implicit namespace access.
- Users inherit the union of their direct grants and all ordinary role grants. There are no nested roles, `SET ROLE`, `PUBLIC` grants, or grant options. The administrator bit represents the operator-controlled `lakehouse_admin` role; SQL role commands cannot grant or revoke it.
- Owners may transfer a namespace to a role they belong to. Administrators can adopt or transfer namespaces explicitly. Account disable does not affect ownership. A user or role that still owns a namespace, table, or view cannot be dropped. Permission checks happen at execution, including for already-prepared statements.
- Resource identity and owner are part of the Lance catalog mutation. PostgreSQL grants reference that identity, not the name. Dormant grants on dropped identities are not reclaimed by this preview.
- Namespace, table, and view creation, drop, and ownership changes use the existing recoverable catalog journal and accept existing warehouse request IDs. Role, membership, and grant changes are PostgreSQL updates outside that ledger and do not accept warehouse request IDs. An unresolved catalog publication blocks protected reads and conflicting writes until reconciled or fenced; it cannot leave a separately committed owner for an object that never appeared.

## Adopt an existing warehouse in a disposable pilot

Pause serving before taking an operator inventory. Use the dedicated control database and the exact catalog root already bound by protected startup:

```bash
target/debug/server --catalog-root "$ROOT" --control-database "$CONTROL_DB" --access-inventory
```

The JSON reports a pinned catalog version, all named namespaces, tables and views (including unowned objects), account IDs and status, roles, memberships, and explicit grants. It leaves ordinary Flight discovery caller-scoped and contains no passwords, verifiers, or tokens. Join entries by ID; grants for dropped identities may still be listed. Stop other writers as well: the owner lock and PostgreSQL snapshot do not police direct SDK writers or direct database administration. The implicit root is not an ownable resource.

Compare the initial inventory with the intended mapping. Start protected service and explicitly assign owners with `ALTER NAMESPACE`, `ALTER TABLE`, and `ALTER VIEW … OWNER TO …`. Grant the required namespace and relation privileges, then confirm allowed reads and denied reads with real client accounts. A view grant does not replace SELECT on its underlying tables. Pause protected service again to check the resulting inventory.

The safe fallback is a **service pause**, not ordinary serving. Keep the root, control database, and binding intact. With shared writers quiescent, use the same root and database for offline `--recover-write` if needed, and `--cleanup-table` **without** `--execute-cleanup` to preview cleanup. Resume the protected server with the same binding and recheck allowed and denied accounts. Neither another control database nor an older unprotected binary is a safe fallback.

## Verification

`crates/server/tests/authorization_adoption.py` seeds a legacy table and invoker view in ordinary mode, then verifies explicit adoption, exact before/after inventory, and allowed and denied TLS Flight reads and discovery after protected restart. The disposable pilot repeated both protected index interruption cases, verified offline cleanup preview without changing catalog files, and confirmed that the bound database rejects ordinary serving and a mismatched root. The replay regression checks the same account after ownership transfer, denies another account, and rejects the original account when disabled while waiting for admission without publishing another catalog version.

`crates/server/tests/namespace_authorization.py` exercises stock ADBC with a disposable TLS server and PostgreSQL before and after a restart. Create two unowned namespaces (`legacy` and `legacy.old`) before enabling preview; bootstrap an `operator` account with the disposable password used by the script. Run it with `--phase before` and then, after restarting the same preview, with `--phase after`. The tests check inherited and direct grants, ancestor traversal, revocation after preparation, ownership and drop restrictions, session invalidation, stale-grant isolation, and rejected data operations. The Rust test `namespace_owner_is_atomic_with_creation_and_transfer_recovery` covers fencing a delayed create, recovery of a transfer after its reply is lost, and replay without a second commit.

`crates/server/tests/relation_authorization.py` uses the same managed TLS login setup and a matching disposable Ballista cluster. Run its `before` and `after` phases around a server restart. It checks query, mutation, metadata, FTS, vector, invoker view, prepared statement and ticket boundaries, ownership transfer, and recreation without stale grants. The Rust test `relation_owner_publication_is_atomic_and_preserves_identity_on_transfer` verifies a fenced table create and a lost reply during a view ownership transfer. `protected_reads_wait_for_catalog_recovery` is opt-in and uses a fresh disposable PostgreSQL database and local scheduler to verify read admission before, during, and after an unresolved ownership transfer. `crates/server/tests/protected_ingest.py` covers create ingestion, ownership and grants, a revocation during upload, and account-scoped request replay against a disposable preview.

`crates/server/tests/protected_indexes.py` verifies both index lifecycles with stock ADBC, including a prepared update spanning an ownership transfer and loss of owning-role membership. Its recovery phases use a disposable PostgreSQL database and local Lance catalog, with the existing feature-gated publication fixture on the executor. A controller interruption before FTS publication was fenced; an interruption after vector publication recovered as committed. The restarted server verified stable request replay, including after transfer, and the new owner's ability to maintain the table's indexes.

`crates/server/tests/protected_maintenance.py` verifies protected compaction and sorted rewrites using a fresh disposable TLS preview. It covers equivalent nested path spellings, denial for non-owners, indexed-table rejection, ownership changes between prepare and execute, role and ancestor grants, live-row preservation, and request replay after transfer. The disposable ledger records exactly one compaction and one sorted rewrite. The workspace recovery tests separately exercise fencing and lost publication replies for both operations.
