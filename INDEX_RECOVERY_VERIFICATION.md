# Index recovery verification — 2026-11-21

## Decision

**Pass for the bounded, single-frontend fixed-slot protocol tested here.** This is not shared ownership, replicated-journal recovery, general network-partition certification, or client exactly-once execution. The existing user services were not upgraded or restarted.

## Coverage and outcomes

| Layer | Coverage | Result |
|---|---|---|
| Local workspace | 49 tests; 2 cloud opt-in tests ignored in normal run | Pass |
| Native Lance / actual MinIO conditional publication | Create, drop, optimize, already-covered optimize × fence wins, worker wins, lost worker reply, lost fence reply, never-published fence | 20 scenarios passed |
| Flight SQL → Ballista → executor → MinIO | All four actions: worker paused after fixed-slot guard but before publication; actual frontend SIGKILL; offline recovery publishes fence; old worker resumes | Four fenced; old tasks fail; index/data/version checks pass; later writes admitted |
| Same live path | All four actions: actual publish completed, response held; actual frontend SIGKILL; fresh CLI reconciles; injected error after release | Four committed with zero affected rows; no index SQL resubmission; index/data/version checks pass; later writes admitted |
| Missing storage evidence | Recovery with endpoint `http://127.0.0.1:9`, after confirming real frontend was dead | Nonzero recovery exit; all four pending records retained |

The isolated scheduler finally contained **eight expected failed jobs**, not four: four rejected old publications plus four deliberately injected lost-reply errors. All jobs had terminated. A failed Ballista job is not proof of an uncommitted sink: the latter four were independently proved committed from Lance history.

- Fenced-worker jobs: `J8hlvfA`, `62WHpfS`, `VjSAqu9`, `VVgmHpM`.
- Lost-reply jobs: `zZ96E0c`, `CulLoHR`, `hlh0jVc`, `I8XEO6q`.
- Recovered committed operation IDs: `0749ece3-4d6b-4e32-9c23-f4f9d750469b`, `b31f6d3d-115a-4147-80f1-a820fe856b4b`, `fa6d5f91-aa88-4c2e-8a8d-7412324d025b`, `46d6c9c4-79c3-4de5-863b-45456336606b`.
- Recovered fenced IDs: `aea8b202-0ce2-44e8-b657-085da1f7f91e`, `9b557b86-8165-4a12-a8ae-9e1afbb718e7`, `1ed5aa4d-479f-41c0-b5d6-83919d04ea4c`, `dde56f90-eacc-47ec-b667-8e33d2e25e83`.

## Test implementation and reproduction

Native MinIO test: `crates/lance/src/index_recovery_tests.rs`.

```sh
cargo build -p server
# Set the documented S3_* environment first. No credentials enter test files.
ERICA_MINIO_TEST_ROOT=s3://your-test-bucket/index-recovery-verification \
ERICA_FRONTEND_BIN="$PWD/target/debug/server" \
cargo test --manifest-path crates/lance/Cargo.toml --lib minio_index_recovery -- --ignored --nocapture
```

Live harness: `crates/server/tests/index_recovery.py`. Publication control: `crates/lance/src/recovery_test_hooks.rs`. Hooks compile **only** with `--features lance/recovery-test-hooks`; normal service builds do not contain them. Do not run a test-feature binary as a user service. Build/copy test binaries, then restore normal build outputs:

```sh
cargo build --workspace --features lance/recovery-test-hooks
mkdir -p .recovery-verification/bin
cp target/debug/{server,executor,scheduler} .recovery-verification/bin/
cargo build --workspace
```

Create a private test directory with `config.json` containing `flight`, a unique `root`, and absolute `frontend_bin`; optional `scheduler_api` defaults to `http://127.0.0.1:52050`. Launch isolated scheduler/executor/frontend using bg_task. This run used scheduler 52050, executor Flight 52051 / gRPC 52052 with four slots, frontend 52060, and `--state-dir .recovery-verification/state`. Set `ERICA_INDEX_TEST_CONTROL` **on the test executor only** to the absolute test `control` directory. Each hook requires both an exact dataset URI and mode match; it times out after 300 seconds.

For each mode `before`, then `after`:

1. Run harness `prepare --directory .recovery-verification --mode MODE` via `uv run --no-project --with adbc-driver-flightsql --with pyarrow python crates/server/tests/index_recovery.py ...`.
2. Spawn harness `submit` with bg_task and wait for its `ALL_FOUR_WORKERS_AT_PUBLICATION_BOUNDARY` notification. Four tasks occupy the executor's four slots.
3. SIGKILL the actual test frontend PID, **not merely its parent shell**. Confirm its journal owner lock is no longer held. For `before`, verify unavailable-evidence recovery does not modify pending records.
4. Run harness `recover` with the normal S3 environment. It launches real offline CLI processes with the same journal/root and releases the worker gate only after all outcomes are checked. CLI startup may reconcile all committed records at once; the harness supports that.
5. Restart the isolated frontend against the same journal/root, then run `verify`. It checks terminal state, index presence/coverage, table versions where available, unchanged row counts, and successful later writes.
6. After both modes, run `jobs` to check all eight expected failures and no running jobs, then `cleanup` to drop only test tables. Stop all test processes with bg_task and delete/verify only that run's unique S3 prefix.

The hook deliberately preserves conservative handler outcome reporting so a post-publication injected error remains an ambiguous remote result; journal reconciliation, not a successful task reply, proves the commit. It is a deterministic publication-boundary simulation, not packet-level network fault injection.

## Evidence and cleanup

- Native MinIO run: `s3://<verification-bucket>/index-recovery-verification/index-run-48ba0458-15e1-44d5-bb87-f9e6166e8b19`; cleanup verified empty.
- Isolated cluster root: `s3://<verification-bucket>/index-ballista-verification/run-d0900a6d-9705-4bed-9dfd-09c464dfb465`; cleanup deleted 38 remaining metadata/staged objects and verified the prefix empty after test-table drops.
- Local raw evidence (ignored, not committed): `.recovery-verification/minio-index.log`, `.recovery-verification/jobs-final.json`, `.recovery-verification/unavailable.log`, copied `bg-52`–`bg-58` logs, `.recovery-verification/state/operations.json`, `.recovery-verification/source-sha256.json`.
- Final test journal: 4 fenced, 28 committed, 0 pending. Original user journal byte-identical: SHA-256 `6158bf242fdf9aac9da5692bd4b8055ddad30ad0c9471afbf5b8c5c8802e90b0`.
- Existing scheduler/executors/frontend PIDs `2732094`, `2732144`, `2732200`, `2732816` remained running. Test services bg-52/53/58 stopped; bg-54/56 were intentionally crash-killed; submit tasks completed.
- `cargo test --workspace`, feature-enabled Clippy with `-D warnings`, normal workspace build, fmt, Python compilation and `git diff --check` passed.

Harness-only corrections during verification: missing S3 options in a dataset assertion; killing a wrapper shell instead of its child frontend; expecting all CLI targets to remain pending after startup had already reconciled all four; initially counting only fenced failures instead of both fenced and injected-reply failures. None required a recovery-protocol change. The unavailable-evidence assertion was rerun after confirming the real frontend was dead, excluding owner-lock refusal as a false pass.

## Still unresolved

Shared durable state and enforced cross-host ownership/takeover remain the next architectural increment. Loss of the local journal volume is not recovered by these tests. Legacy unidentified index intents stay blocked. Scheduler restart recovery, request deduplication, general external-writer fencing, DDL/ingest durable journaling and arbitrary power-loss/network-partition behavior remain outside this evidence. Deploy matching normal binaries together before relying on new index recovery; this verification did not roll out the user cluster.
