# Coordinated foundation: isolated distributed verification

## Current verdict: PASS for isolated local distributed verification

The EXPLAIN blocker described below is now fixed for this pinned development/test
build. `Cargo.toml` optimizes **only `datafusion-proto`** at level 1 in the dev
profile (inherited by test). No thread-stack setting, query-planner replacement,
serializer fork, wire-format change or global release-profile change was added.

Disassembly of the tested x86-64 binaries explains the failure: the unoptimized
`try_from_logical_plan` frame reserved `0x304d8` bytes (~193 KiB) per recursive
call. The optimized frame reserves `0x3b28` bytes (~15 KiB), plus saved registers.
This removes the reproduced modest-depth debug-build overflow; it is **not** a
claim of arbitrary-depth query safety or a fix to upstream recursive algorithms.

### Regression and rerun evidence

- New `crates/lance/tests/serialization_stack.rs`: subprocess containing a real
  24-level logical-plan wire roundtrip on an explicitly **2 MiB** thread, removing
  `RUST_MIN_STACK`. Original build setting: SIGABRT. Dependency override: PASS,
  decoded logical plan unchanged and byte-identical protobuf re-encoding.
- Independent reviewer repeated RED with
  `cargo --config 'profile.test.package."datafusion-proto".opt-level=0' test -p lance@0.1.0 --test serialization_stack`
  and GREEN with the normal manifest. Verdict: PASS.
- Updated distributed test now **requires** successful two-ANN and mixed
  ANN + FTS + ordinary-table EXPLAIN, not a separate waived failure. Both returned
  logical, physical and distributed plans on normal-stack frontend workers.
- Twelve before-restart checks and one after-restart check passed against two
  executor processes (PIDs **136746**, **136785**), preserving FTS score bits,
  independent ANN bounds, outer SQL semantics, and terminal write records.
- Flight SQL ingestion/streaming regression passed; job **6kQN7mY** read **8,500
  rows across nine fragments** using both workers.
- **101 local Rust tests passed**, 13 explicitly external opt-in tests ignored;
  strict workspace clippy, build, formatting and diff checks passed.

New frozen evidence: `.recovery-verification/serialization-stack/`, including
RED/GREEN logs, original/optimized frame disassembly, binary/source hashes,
EXPLAIN results in `before-checks.json`, scheduler jobs, worker diagnostics and
restart records. No cloud, PostgreSQL or provider calls were made. Main services
remained stopped; all temporary services were stopped and local test datasets and
shuffle deleted. Journal and evidence retained. No commit was made.

## Historical run: result checks passed; acceptance was blocked

The current source was built with `cargo build --workspace --locked` and tested
through a real Flight SQL frontend, scheduler and **two executor processes**.
All storage was temporary local Lance storage. No MinIO, PostgreSQL or external
embedding API was accessed. Existing main services remained stopped.

A reproducible **frontend process abort** prevents a clean acceptance:
`EXPLAIN` of the mixed ANN + FTS + ordinary-table join exhausts the default
Tokio worker stack during logical-plan serialization.

## Verified results

- Two independently bounded ANN branches joined correctly. Job `Om4pY29` ran
  native bound **2** on worker PID **4151158** and bound **3** on worker PID
  **4151201**, with independent prefilters. Output IDs were `[2,3]`.
- ANN results joined FTS results and an ordinary label table correctly; FTS
  Float32 score bits matched a standalone FTS query.
- Filters and aggregation above a bounded relation stayed outside that bound.
- Independent union branches retained their local bounds.
- Exact native top-k fusion and full-relation fallback produced expected results.
- An outer join LIMIT did not legalize an unbounded ANN input: planning rejected
  it before job submission.
- Append, delete and manual vector-index optimization were visible to fresh reads.
- Existing Flight SQL interoperability suite passed: standard DDL and ingestion,
  >16 MiB upload, metadata, typed streaming, joins and unsafe-operation rejection.
- Ordinary aggregate job `hgSiIIo` read **9 unique fragments / 8,500 rows** across
  both workers, with correct distinct-count and sum.
- After restarting only the frontend with the same local journal, write IDs,
  terminal states and counts were unchanged; row 42 remained visible, a new write
  succeeded, cleanup left no registered tables or pending operations.

This restart check covers retained terminal write records, not newly injected
ambiguous-write recovery, scheduler-failure recovery or PostgreSQL ownership.

## Reproducible blocker

The initial run completed the result checks but aborted while obtaining the mixed
query's EXPLAIN output. Reproduced with the Rust Flight SQL client and a smaller
fixture under GDB. The same two-ANN query's EXPLAIN succeeded.

Normal frontend log:

```text
thread 'tokio-rt-worker' (...) has overflowed its stack
fatal runtime error: stack overflow, aborting
```

GDB stopped at SIGSEGV in the frontend, showing approximately ten recursive frames
of `datafusion_proto::logical_plan::AsLogicalPlan::try_from_logical_plan`, called
by `DistributedQueryExec::execute`, then `DataFrame::execute_stream` and frontend
Flight SQL output. This is concrete evidence of the failing serialization path;
it does **not** establish an infinite loop in our search analyzer.

Launching the same binary with `RUST_MIN_STACK=16777216` allowed the exact same
EXPLAIN to finish. That was a controlled diagnostic only, **not a source fix or
an accepted deployment setting**. Root-cause correction and a default-stack
regression were required before accepting the run. They have now been completed
as recorded in the current verdict above.

## Reproduction and evidence

New test: `crates/frontend/tests/coordinated_foundation.py`.
Run from the workspace with explicit isolated Flight and scheduler URLs:

```sh
uv run --no-project --with adbc-driver-flightsql --with pyarrow python \
  crates/frontend/tests/coordinated_foundation.py before \
  --flight grpc://127.0.0.1:59460 --scheduler http://127.0.0.1:59450 \
  --executor-log EXECUTOR_A_LOG --executor-log EXECUTOR_B_LOG \
  --evidence .recovery-verification/coordinated-foundation
# Restart only the frontend with the SAME local catalog and journal, then run
# the same command with `after` instead of `before`.
```

The original Python result test separated the then-known EXPLAIN failure. The
updated test now asserts EXPLAIN success in its normal run. For the historical
failure only, execute the generated
`explain-repro.sql` separately while its named fixture still exists, or recreate
its points/docs/labels fixture before reproducing the abort.

Ignored evidence directory:
`.recovery-verification/coordinated-foundation/`

- `binary-hashes.json`, `source-hashes.json`, `source-status.txt`: frozen tested build/source.
- `before-checks.json`, `after-checks.json`, `restart-before.json`: actual assertions/results.
- `jobs.json`, `executors.json`, `worker-scans.json`, `*.dot`: scheduler/task evidence.
- `explain-repro.sql`, `explain-repro-result.json`, `explain-large-stack-result.json`.
- `frontend-crash.log`, `gdb-backtrace.log`, scheduler and worker logs.
- `summary.json`, `cleanup.json`: bounded verdict and cleanup checks.

All temporary services were stopped and ports checked closed. Generated local
catalog/data and shuffle directories were deleted; local journal and diagnostic
evidence were retained. No production application source, runtime configuration,
cloud data or commit was changed by this test increment.
