# Nested write recovery and ingest admission

The audit follow-up uses separate namespace and relation validators. Names such as `system` are reserved in a namespace slot, not a table or view slot. It does not migrate or delete existing warehouse data.

Ingest decodes, validates, spools and hashes the complete upload without holding a catalog or destination lock. The guarded publication phase checks the request ID, current catalog and write barriers before recording intent. Once journaled, publication can finish even if the client disconnects; an incomplete upload never enters this phase.

## Offline regressions

Both tests below failed for the reported reasons before the respective fixes, and passed afterward:

```sh
cargo test --locked -p frontend --bin frontend namespace_reservations_do_not_apply_to_relation_names
cargo test --locked -p frontend --bin frontend stalled_upload_leaves_catalog_free_and_rechecks_destination
```

The second test parks an upload after a valid batch and before EOF. Metadata can still return and a competing catalog write can create the destination. Finishing the upload then fails without an ingest ledger entry or replacement table.

## Reproduce the interruption through Flight SQL

Use only a disposable local catalog and local state directory. Do not run these steps on an existing cluster or from a directory that loads the production `.env`.

1. Build with `cargo build --locked --workspace --features lance/recovery-test-hooks`. Start an isolated loopback scheduler, executor (at least two concurrent slots), and frontend. Use `<temp>/catalog` and `<temp>/state` for the frontend and set `ERICA_INDEX_TEST_CONTROL=<temp>/control` on the executor. Do not set `ERICA_CONTROL_DATABASE`.
2. Run `crates/frontend/tests/nested_write_recovery.py prepare --directory <temp> --uri grpc://127.0.0.1:<port> --client <absolute-path-to-client-cli>` with `adbc-driver-flightsql` and `pyarrow` installed. Run the `submit` phase in a separate task with the same arguments. It must be interrupted rather than complete successfully.
3. Wait for `<temp>/control/arrived-0`. Verify the PID is the isolated frontend, then send `SIGKILL` to that process only. Leave the executor paused. Restart the frontend with the same catalog and state, then run `blocked`.
4. Stop the restarted frontend. From the same disposable working directory, run `frontend --catalog-root <temp>/catalog --state-dir <temp>/state --recover-write <operation-id>` using the ID written in `<temp>/operation-id`. The expected state is `fenced`. This is a deliberate fault test with a stale worker paused at the publication boundary; it is not a recipe for maintenance on a shared cluster.
5. Create `<temp>/control/release`, restart the isolated frontend again, and run `recovered`. Stop the isolated services and delete only the disposable directory. Restore ordinary build artifacts with `cargo build --locked --workspace`.

In the recorded run, `north.sales.archive.orders` and `north."sales.archive".orders` were blocked by the **same** pending ID after restart. The root `orders` remained writable. Recovery fenced that ID; the resumed worker's attempted publication failed with a commit conflict, the original request ID remained fenced, and both nested spellings accepted new writes. No pending records remained. This proves the path and recovery behavior through Flight SQL, Ballista, local Lance storage and the local journal. It does not reverify the PostgreSQL backend or MinIO on this change.

Local evidence: `.recovery-verification/audit-fixes/` (RED/GREEN logs, isolated scheduler jobs and journal, client results, and binary hashes). The standard request-ID test and Flight SQL suite also passed on the disposable cluster, including ingest retries, payload mismatch rejection, and an upload larger than 16 MiB.
