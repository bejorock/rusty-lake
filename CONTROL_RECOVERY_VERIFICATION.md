# Control/retry/scheduler recovery verification

Scope: the three follow-up gaps after PostgreSQL control state—recoverable DDL/create ingestion, client retry identity, and scheduler-loss write outcomes. PostgreSQL security hardening was explicitly deferred.

## Implemented boundaries

1. **DDL/create ingestion:** persist a catalog `WriteIntent` before side effects; privately stage unique table data, then publish one tagged, fixed-slot overwrite of the official V2 `__manifest`. Atomic database/public changes, unregister-only drops, positive transaction reconciliation and same-slot fencing. Unknown catalog feature flags are refused. Failed staging can leave invisible objects; physical garbage collection is not implemented.
2. **Optional retry identity:** UUID `erica-request-id` metadata (`ERICA_REQUEST_ID` in `client-cli`), unique per root ledger. Exact SQL or destination/options + SHA-256 of validated IPC bytes must match. A committed retry returns its stored count, pending stays blocked, fenced returns ABORTED. No header means a new submission; not a universal exactly-once execution guarantee.
3. **Scheduler loss:** a configured remote execution deadline bounds waiting. DML/index failures trigger transaction reconciliation/fencing, independent of lost scheduler job state. No SQL resubmission, job-graph persistence, partial-result replay or automatic scheduler restart.

## Checks

- **54 Rust tests passed**, including local catalog publication/fencing/lost-reply tests, unknown-feature refusal, request-ID restart/mismatch checks and earlier DML/index recovery tests. Eight PostgreSQL and two MinIO tests are opt-in, not silently counted in this total.
- **Eight real PostgreSQL tests passed**, covering ownership/session loss, admission, immutable outcomes, import, positive DML/index/catalog recovery, and request uniqueness/mismatch handling.
- `cargo fmt --all -- --check`, workspace Clippy with `-D warnings`, normal workspace build, Python test syntax and `git diff --check` passed.
- Live `request_identity.py`: repeated CREATE/INSERT/DELETE/create ingestion returned original counts; changed SQL and changed Arrow payload were rejected without duplicate data.
- Live Flight SQL ingestion/metadata/query, database and namespace tests passed before final rollout.
- After final normal-binary rollout: request-ID tests, FTS lifecycle/coverage (12 worker operations), 22 concurrent write-coordination operations and distributed mutations passed. INSERT SELECT job **Oypbln7** processed **8,500 rows** using workers **2817777** and **2817850**.

## Actual scheduler-kill test

Disposable root:

`s3://<verification-bucket>/scheduler-verification/run-18c45cf7-f20f-4b77-82fb-8269c7afe7db`

A separate scheduler (`:54050`), four-slot executor and PostgreSQL-backed frontend (`:54060`, execution timeout 45 seconds) used `recovery-test-hooks` binaries. The test hook is compiled out of normal builds. It pauses only explicitly armed dataset URIs at the actual publication handler boundary.

Four requests ran concurrently. After all four reached their publication boundary, scheduler process **2807064** was killed with SIGKILL while the executor remained alive. Before-publication workers remained paused until the frontend recovered their outcomes; after-publication workers had already committed but had not reported completion.

| Operation | Paused | Recovered outcome | Stable retry / later verification |
|---|---|---|---|
| INSERT | Before publication | Fenced; ABORTED, no inserted row | Same ID refused; original IDs 1,2 preserved |
| DELETE | After publication | Committed; affected rows 1 | Same ID returned original count; only ID 2 remained |
| CREATE INDEX | Before publication | Fenced; ABORTED, no index | Same ID refused; index list empty |
| OPTIMIZE INDEX | After publication | Committed; affected rows 0 | Same ID returned original count; unindexed rows 0 |

Old workers were released after recovery. The scheduler was restarted. An initial verification read hit its deadline while the executor was re-registering/recovering schedulable slots; a later fresh read succeeded. The test verified all four outcomes, same-ID retries, expected rows/index coverage, new INSERTs and cleanup after restart. This is **write-outcome recovery**, not restoration of old Ballista jobs. The old executor logged failed task-status delivery while the scheduler was unavailable, as expected.

Reproduction harness: `crates/server/tests/scheduler_recovery.py` phases `prepare`, `submit`, `verify`. Services must be run separately; use only a disposable root and isolated ports. Capture the `FOUR_WORKERS_PAUSED_KILL_TEST_SCHEDULER_NOW` marker, kill only the isolated scheduler, await resolved outcomes, release workers, restart the scheduler and wait for workers to become schedulable before verification. Do not run against a user's cluster.

Ignored local evidence: `.recovery-verification/scheduler/{cases.json,results.json,control-evidence.json,bg-*.log}`. The exact isolated root's **92 objects** and **22 control records** were removed after archiving; the prefix was verified empty. Test services were stopped. Feature-test binaries and shuffle files were removed; source, logs and evidence retained.

## Final development instance

The explicitly requested fresh start cleared prior development catalog/data prefixes; no local-journal migration was performed. The final normal binaries run with:

- scheduler `:51050`;
- two executors, Flight `:51061` and `:51051`;
- frontend Flight SQL `:50060`, default execution deadline 60 seconds;
- catalog `s3://<verification-bucket>/warehouse`, PostgreSQL database `erica_control`;
- default database/schema `erica.public`.

Temporary validation tables were removed. A final query found **zero registered user tables**, **99 committed control records**, and **zero pending records**. The ledger intentionally retains completed validation operations; a fresh SQL catalog does not require deleting its recovery history. No credentials are included here. No Git commit was made.

## Remaining limits

One active frontend per exact root, not active-active; all writers must participate. PostgreSQL/MinIO durability and retained transaction evidence remain dependencies. Legacy unidentified/opaque records, foreign publications, replaced generations or unreadable evidence can remain blocked. No general external-writer fencing, arbitrary partition/power-loss certification, job/result reconstruction, automatic indexing, ledger compaction or orphan-file cleanup. PostgreSQL TLS/least-privilege hardening remains deferred as requested.
