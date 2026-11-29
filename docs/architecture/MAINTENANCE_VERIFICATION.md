# Manual maintenance verification

Date: 25 November 2026. Source implementation only; **not rolled out to the main cluster**.

## Implemented surface

- `CALL compact_table('database.schema.table'[, target_rows])`: native uncommitted compaction tasks, one fixed-slot tagged Rewrite publication.
- `CALL rewrite_table('database.schema.table', 'column'[, target_rows])`: native whole-table ascending/NULL-last sort, staged replacement fragments, one fixed-slot tagged Rewrite publication. No persistent clustering declaration.
- Offline `server --cleanup-table database.schema.table`: read-only preview; `--execute-cleanup --confirm-quiescent` enables irreversible native cleanup. `--orphans-only` retains all versions. Same catalog/control configuration is required; the regular frontend cannot hold ownership simultaneously.

Compaction and sorting reject indexed tables and stable row IDs. Both preserve the existing durable intent, codecs, executor lane, fixed-slot commit/replay/fence protocol. Sorting supports one Int32/Int64/Float32/Float64/Utf8/Boolean column and row targets 1–100000000 (default 1000000). Maintenance update count is 0.

Cleanup preserves dataset generation version 1, latest, native tags, and every Erica-tagged transaction/version plus its read version. Missing history fails closed. This can retain most lakehouse-written history; the implementation does not promise large storage savings. Orphan deletion keeps the native unverified-file safety window. It does not sweep unregistered datasets or force-remove recent staged files.

A cleanup execution persists an opaque global barrier before deletion. Partial error, crash, or failure to persist the successful terminal record keeps the barrier pending. This requires operator investigation after establishing quiescence, not automatic retry/fencing or manual journal deletion. Root ownership is not a fence against old workers or external clients; operator confirmation explicitly assumes they have been stopped.

## Evidence

Frozen local evidence: `.recovery-verification/maintenance/`:

- `workspace-tests.log`: **109 tests passed**, 13 external opt-ins ignored.
- `clippy.log`, `build.log`: strict workspace Clippy and workspace build passed.
- `binary-hashes.json`: exact binaries used by the isolated test.
- `prepare.log`: Flight SQL sorted rewrite, row/deletion preservation, bad-column and indexed-table rejection without a pending barrier, subsequent successful INSERT.
- `owner-refusal.log`: cleanup refused while the isolated frontend owned its journal.
- `preview.log`, `cleanup.log`, `orphans.log`: actual offline CLI preview and execution after stopping the isolated frontend/executor.
- `verify.log`: after reopening, expected rows remain, another INSERT succeeds, no pending writes, fixture unregistered.
- `jobs.json`: **20 completed, zero failed jobs**, including a first harness attempt subsequently corrected: a SELECT without ORDER BY was incorrectly expected to preserve physical fragment order. The product correctly makes no such SQL ordering guarantee.
- `bg-165.log` through `bg-169.log`: isolated scheduler/executor/frontend logs before and after cleanup.
- `summary.json`: final test-service shutdown and temporary-storage removal.

Local destructive Rust tests use disposable filesystems and aged manifest/file fixtures. They actually remove an unprotected old version and an aged orphan, preserve recent unverified data and native tags, preserve transaction evidence, reject a recreated dataset at the same URI/version, and verify idempotent subsequent cleanup. Frontend tests verify CLI confirmation requirements and a pending cleanup barrier surviving restart and blocking other tables. Native sorted-rewrite tests cover physical row order, nulls, deletions, empty tables and replay; publication fault tests cover fence race orders and lost replies. An independent read-only reviewer approved the corrected safety paths and reran the four native cleanup tests.

The local test above did not use MinIO/PostgreSQL. The subsequent authorized isolated external verification is recorded below. Matching main-cluster deployment remains a separate step.

## Isolated MinIO / PostgreSQL verification

Approved follow-up: 25 November 2026. **PASS** against a unique temporary root, `s3://<verification-bucket>/maintenance-verification/run-3532eb7b-5ce1-4cb4-b49f-a40b040a24c4` (the exact generated value in `.recovery-verification/maintenance-live/config.json` is authoritative).

Evidence: `.recovery-verification/maintenance-live/`, with frozen binary hashes, before/after main control state, archived isolated control payloads, actual cleanup JSON, job list and service logs. The retained `manage.py` documents startup/configuration and exact-prefix cleanup; it reads credentials from the existing processes / normal dotenv loader and never writes credential values into evidence.

- `maintenance.py prepare`: real Flight SQL → Ballista executor → MinIO compaction and sorted rewrite, deleted-row exclusion, missing-column rejection, indexed-table rejection without a pending barrier, subsequent INSERT. `worker-maintenance.log` proves compaction job `UbpxBUt` at read version 4 and sorted rewrite job `hhw02sH` at read version 5, both executing on worker PID 231275.
- `owner-refusal.log`: PostgreSQL ownership refused a concurrent offline cleanup process.
- After stopping the isolated frontend and executor, real `--cleanup-table` preview, retention execution and orphan-only execution succeeded using the same PostgreSQL root ownership. Both cleanup operations persisted committed global-barrier records.
- `verify.log`: reopened frontend and executor read the expected five rows, accepted another INSERT, reported zero pending operations and unregistered only the fixture table.
- **16 completed jobs, zero failed**. All **13 isolated control operations committed**. Nine pre-cleanup operation payloads remained identical afterward; two cleanup records and two final operations were added.
- **Limit of this first run:** the fresh table's versions 1–9 were all protected by creation/recovery evidence. Live cleanup correctly deleted **zero bytes / zero versions**. This verified the remote execution/control path, not aged-object deletion. A separately approved destructive MinIO fixture below subsequently verified real retention deletion.
- Startup correction: the first isolated frontend launch from `/tmp` could not find its normal `.env` and exited before serving or writing. The launcher was corrected to use the workspace working directory; the successful run used normal configuration loading.
- All test services stopped, temporary shuffle removed. Exactly **44 objects** under the unique test prefix were deleted during final fixture teardown (separate from the maintenance command), prefix verified empty; exactly **13 control records** and their isolated root row removed after archiving.
- Main root epoch and all **223 main control payloads remained identical**, and original main service PIDs 152553 / 152586 / 152635 / 152666 remained running. No paid provider calls, main restart, deployment or Git commit occurred.


## Actual deletion on MinIO — separately approved

**PASS**, 25 November 2026. New opt-in test `crates/lance/src/minio_cleanup_tests.rs::minio_retention_deletes_only_unprotected_history` uses a disposable native Lance dataset; it calls the **unchanged production cleanup implementation** directly, not a mocked delete or forced test-only policy. No main services or PostgreSQL records are created by this test.

Fixture: `s3://<verification-bucket>/cleanup-deletion-verification/run-6bef34d1-dd96-45e0-bb89-fd39dda9bc28/dataset`. A native commit-handler adapter sets **manifest timestamps for versions 1 and 2** to January 2000 when publishing synthetic test data. It delegates actual atomic publication to `ConditionalPutCommitHandler`. Version 1 remains protected. Version 2 appends a unique row/data file; version 3 overwrites it, and version 4 publishes a protected Erica operation proof. The latest version also has a native tag.

This is explicitly a **synthetic aged fixture**, not seven days of elapsed real time. S3 object LastModified values, production retention threshold (seven days), `delete_unverified=false`, recovery protection and cleanup implementation are **not modified**. This test proves deletion of files **verified as belonging to an expired manifest**; it does not prove deletion of unverified aged orphan objects on MinIO (local aged-orphan tests cover that separately).

Evidence `.recovery-verification/minio-deletion/`:

- `prepare.log`, `before.json`: 12 actual MinIO objects before cleanup.
- `execute.log`: read-only preview selects version 2 only, protected versions `[1,3,4]`; actual cleanup reports **739 bytes removed, zero failed deletes**.
- `after.json`, `deletions.json`: independent S3 before/after listing proves exactly **three objects deleted**: version-2 manifest, its transaction file and its obsolete `.lance` data file. The **nine surviving objects are byte/ETag/LastModified-identical**, with no newly created objects.
- Fresh native SDK loads verify surviving versions `[1,3,4]`, version 2 unavailable, current row `id=3`, old protected row `id=1`, preserved version-1 identity and version-4 operation transaction, native tag intact. A second cleanup removes zero bytes.
- `source-hashes.json`, `clippy.log`, retained `run.py`: reproducible source identity and exact opt-in command / independent object-list procedure. Test compiled and strict workspace Clippy passed.
- `teardown.json`: the remaining nine fixture objects were removed **after** evidence capture and test success; the exact disposable prefix is empty. This teardown is separate from the three-object cleanup result.

Main service PIDs remained 152553 / 152586 / 152635 / 152666 and the exact main root epoch + 223 control payloads still matched the earlier snapshot. No paid calls, main-cluster restart, deployment or commit.


## Broader multi-table live regression

**PASS**, 25 November 2026. User requested more tables/data, queries, deletes and optimization. Test source: `crates/server/tests/maintenance_stress.py`, with explicit before/after/cleanup phases. Isolated MinIO root `s3://<verification-bucket>/maintenance-verification/run-3ae60156-8bd0-4cb7-baec-398c19d05d74`, PostgreSQL control, two executor processes; no paid API calls. Frozen binary hashes and exact SQL/stdout/stderr/exit codes are retained in `.recovery-verification/maintenance-multitable/`.

- Five persistent fixtures: customers (200), orders (6000), events (4000), documents (1000) and vectors (128): **11328 initial rows**. Indexed append added 200 documents and 32 vectors, reaching **11560 rows**. Deterministic deletes left **10354 rows**.
- **84 result-check executions**, including repeated full independent Python row-oracle comparisons before/after layout operations and after cleanup/restart. Checks cover exact row content, sums/count/min/max, joins/grouping, semi/correlated predicates, NULL counts, empty aggregate, ORDER/LIMIT/OFFSET, FTS keyword membership and joins, exact vector results, all-partition ANN equivalence on this known fixture, and SQL-bounded ANN prefiltering. This is not a general ANN recall benchmark.
- Concurrent DELETE requests on four independent tables, additional predicate/no-match DELETE, indexed append visibility, FTS/vector index optimization and recoverable no-op optimization passed. Coverage changed from indexed/unindexed 128/32 to full coverage after native optimization (deleted rows excluded).
- Compacted orders/events and sorted-rewrote them by amount/id; **every surviving order/event row** remained equal to the independent oracle. Indexed-table and missing-column maintenance preflight failures did not create pending barriers.
- Stopped isolated frontend and both executors. Previewed and executed offline cleanup separately on **all five datasets**, including indexed FTS/vector tables. No retention bypass: these fresh protected versions were retained. Reopened frontend and both executors, repeated exact data/search checks, then ran INSERT SELECT into a sixth temporary copy, DELETE and compaction with independent expected contents.
- **140 jobs Completed, zero failed**. Native records: 382 fragment scan completions, 45 mutation completions, 23 FTS/index/maintenance completions and 16 vector completions. Scan PIDs 259262/259332 before restart and 261776/261809 after restart prove both executors were used; not every operation is distributed (search and final maintenance commit are intentionally single-task).
- **74 committed control operations, zero pending**. All 58 pre-cleanup operation payloads were unchanged after cleanup/restart. Exact main root epoch and all **223 main control payloads stayed unchanged**.
- All fixtures unregistered, test services stopped, shuffle removed. Archived then deleted exactly **74 isolated control records** and their root row; removed **287 objects** only from this test prefix, verified empty. Final teardown deletion is not claimed as retention-cleanup reclamation.
- Main services PIDs 152553 / 152586 / 152635 / 152666 remained running. No deployment, main restart or Git commit.

Reproducibility: `before-trace.json`, `after-trace.json`, `cleanup-trace.json` capture all commands and outputs; `expected.json` captures row-oracle digest/counts; `worker-records.json` and `jobs-final.json` prove execution; `control-before-cleanup.json`, `control-after-restart.json`, `isolated-control.json` and main snapshots prove durable-state preservation; per-table `*.preview.log` / `*.cleanup.log` show actual offline commands. `summary.json` and `cleanup.json` record final outcomes. This strengthens correctness evidence but is neither long-duration soak testing nor arbitrary network/crash fault certification.


## Live maintenance interruption and partial-cleanup failures

**PASS**, 25 November 2026. Approved follow-up covers the two previously local-only failure paths, using a dedicated MinIO root under `maintenance-fault-verification/run-95fa7e0c-8fea-42af-89f1-b682af4851b7` and isolated PostgreSQL root rows. Main services were not restarted or modified. Evidence: `.recovery-verification/maintenance-faults/`.

### Compaction / sorted rewrite publication

Four real Flight SQL → Ballista worker → MinIO cases: compaction and sorted rewrite each paused before atomic manifest publication and after publication but before its reply. All four workers reached their recorded boundaries; the actual isolated frontend process was SIGKILLed while workers stayed alive. Fresh offline frontend processes acquired PostgreSQL ownership and recovered each operation before releasing old workers:

- Before publication: the recovery fence occupied the same fixed version slot. Both old workers failed their stale publication; operations resolved **fenced**, without data changes.
- After publication: recovery recognized the matching operation transaction and persisted **committed, affected_rows=0**, without executing the SQL again. Releasing the workers injected a lost-reply error.
- Fresh online frontend checks verified all expected surviving rows (deleted row remained absent), exactly one version advance (commit or fence), stable request-ID retry without another publication, and successful subsequent INSERT. Four-case ledger had no pending operations.

`cases.json`, `frontend-kill.json`, `offline-publication-recovery.json`, `publication-results.json` and exact `publication-*-trace.json` capture inputs/outcomes. First harness lookup mistakenly selected catalog manifest URIs for three gates; that attempt was safely released and excluded (`harness-first-*`). Corrected cases explicitly exclude the catalog manifest. The scheduler archive also contains two additional injected lost-reply failures during verification while gates remained armed. All six failed jobs have either the injected reply-error message or the expected fixed-slot conflict. The assertions separately prove successful saved outcomes and no extra table-version publication; the archive is not presented as a one-job-per-case count.

### Actual partial deletion, followed by restart

Two separate catalog-registered native fixtures had versions 1–5. Synthetic old manifest timestamps made versions 2/3 eligible under the unchanged seven-day policy; versions **1/4/5**, the creation identity, current data, operation proof and tag remained protected. The feature-gated object-store wrapper intercepts native cleanup's actual DELETE stream. Its gate occurs **after** delegating the first successful DELETE to MinIO; it is not a simulated pre-delete.

- **Process crash:** native cleanup deleted one expired manifest, then the real offline cleanup frontend was SIGKILLed while paused.
- **Storage failure:** one expired manifest was genuinely deleted; subsequent native deletes received injected errors. The CLI exited with `Some deletes failed; cleanup barrier retained as ...`.
- Independent object listings show **16 → 15 objects in each fixture**, exactly the recorded expired manifest removed; all surviving object sizes and ETags unchanged, including after reopening. This is deliberately incomplete cleanup, not successful reclamation.
- Restarted online frontends read the expected current row. INSERT, DELETE, compaction and unrelated CREATE were refused. Both cleanup records remained **pending**, preserving the global barrier; no journal edit, force-clear or automatic retry was used.
- Fresh native SDK checks read versions **1/4/5**, creation and operation transaction evidence and the native tag successfully after both failures. `cleanup-*-protected.log`, `cleanup-barrier-results.json`, `cleanup-*-control.json`, before/after listings and `arrived.json` capture proof.

The initial one-expired fixture could finish after its only eligible delete, so it was not counted as a deletion-error test. Final tests used two expired manifests. Earlier fixture print labels were hard-coded `[1,2,3,4]`; raw logs are retained as `*-prepare-original-labels.log` rather than altered. Per-fixture provenance JSON, independent 5-manifest listings, native CLI preview (eligible `[2,3]`, protected `[1,4,5]`) and fresh corrected protected-version checks document the actual final fixtures.

### Validation and cleanup

- **109 local Rust tests passed**, 14 opt-ins ignored; strict default/feature Clippy, default workspace build, formatting, Python compilation and diff checks passed. Normal default binaries restored; hooks compile only with `lance/recovery-test-hooks` and require an exact disposable URI plus explicit environment control. No production cleanup algorithm or barrier policy was weakened.
- Scheduler archive contains **79 Completed / 6 expected injected Failed** jobs. Two failures are stale fence conflicts; four carry the explicitly injected lost-reply message (including two additional jobs during verification). A failure-injection run is not claimed as zero failed jobs.
- Main PostgreSQL root epoch and all **223 payloads remained identical**; original PIDs 152553/152586/152635/152666 remained running. No paid API calls, main deployment/restart or commit.
- All test services stopped, test ports closed, shuffle and feature binaries removed. Archived then removed **60 isolated control records** across five exact test roots. Removed **276 remaining objects** from the unique test prefix, verified empty. This final fixture teardown is separate from the two one-object partial cleanup deletions. Pending barriers were retained and inspected until whole isolated fixtures were torn down, never cleared to resume them.

These tests establish bounded live failure-path evidence, not arbitrary network timing certification, large-scale soak testing, or aged unverified-orphan deletion on MinIO.
