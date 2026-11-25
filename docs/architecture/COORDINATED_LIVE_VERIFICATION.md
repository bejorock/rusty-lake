# Coordinated foundation: MinIO + PostgreSQL verification

## Verdict: PASS for the agreed isolated live scope

Tested the current refactored source through a real Arrow Flight SQL frontend,
Ballista scheduler and **two executor processes**, backed by development MinIO and
PostgreSQL. The existing main services stayed stopped throughout. No paid
embedding calls, application changes, commits or production rollout were made.

## Frozen test setup

- Catalog: `s3://erica-lake/coordinated-verification/run-2843ccdc-8524-4cbd-9e0c-ff71c7912a0c`
- Control: existing `erica_control` database, **unique catalog-root ledger**.
- Scheduler PID **147556**, port **59450**, round-robin distribution.
- Executor A PID **147606**, Flight **59461**, gRPC **59462**, one slot.
- Executor B PID **147639**, Flight **59471**, gRPC **59472**, one slot.
- Frontend PID **147699**, restarted as **149041**, Flight SQL **59460**.
- Normal thread stacks: no `RUST_MIN_STACK` override or fault-test hooks.
- Source/binary hashes and initial Git status frozen before starting.
- Credentials loaded privately; no secrets in this report or source changes.

## Checks and concrete evidence

| Check | Result |
| --- | --- |
| Independently bounded ANN join | Job **JDOhRDQ**: native bound **2** executed on **147606**, bound **3** on **147639**; independent prefilters; correct IDs `[2,3]`. |
| ANN + FTS + ordinary-table join | Correct labels and identical Float32 BM25 score bits compared with standalone FTS. |
| Formerly crashing EXPLAIN | Both two-ANN and mixed joins returned logical, physical and distributed plans; frontend remained healthy. |
| SQL scope boundaries | Outer filters/aggregation, union branches, exact native fusion and full-relation fallback passed; outer join LIMIT could not legalize an unbounded ANN branch. |
| Fresh reads after writes | Append, delete, manual vector optimization and subsequent reads passed against MinIO. |
| Ordinary distributed scan | Job **QNrBdiw**: **8,500 rows / nine fragments**, both workers, correct count/distinct/sum. |
| Standard Flight SQL | Metadata, typed streaming, joins, >16 MiB ingestion, standard ADBC ingestion/options and unsafe-operation rejection passed. |
| Distributed INSERT SELECT | Job **8Bce9BR**: 8,500 source rows processed on both workers, one worker committed the result. |
| Other DML | INSERT VALUES count 3; predicate DELETE 2; empty insert/no-match delete 0; delete-all 8,501; partial-column insert 1. |
| Concurrent writes | 22-operation test passed: no lost deletes, duplicate inserts or commit conflicts; qualified aliases and fresh prepared plans retained. |
| Request-ID retries | CREATE, INSERT, DELETE and ingestion retries reused outcomes; changed SQL and changed ingestion payload rejected. |
| Frontend restart | **76 committed PostgreSQL operation payloads unchanged**; same root owner epoch **1 → 2**. Row 42 remained, new write 43 succeeded, cleanup left no registered tables or pending operations. |
| Catalog operations | Real namespace/database DDL, defaults, metadata, qualified ingestion, cross-database joins/DML, restrictive drops and isolation passed. |

Scheduler evidence contains **104 jobs, all Completed**. Expected invalid-query
checks failed during frontend planning and therefore did not submit failed jobs.
After all suites, the isolated root contained **115 committed operations and zero
pending operations**; these were archived before removal.

## Test commands

All commands targeted `grpc://127.0.0.1:59460`, not the main service. Python tests
were run with `uv run --no-project --with adbc-driver-flightsql --with pyarrow`.

- `crates/frontend/tests/coordinated_foundation.py before`, with both executor
  log arguments and explicit isolated scheduler/evidence paths.
- `crates/frontend/tests/flight_sql.py` with both executor log arguments.
- `crates/frontend/tests/mutations.py` with isolated scheduler and worker logs.
- `crates/frontend/tests/write_coordination.py`.
- `crates/frontend/tests/request_identity.py`.
- Stop and restart **only** the frontend against the same MinIO root and control
  database; compare the complete PostgreSQL operation payloads and owner epoch.
- `crates/frontend/tests/coordinated_foundation.py after`.
- `crates/frontend/tests/namespaces.py` and `databases.py`.

## Evidence and cleanup

Ignored evidence directory: `.recovery-verification/coordinated-live/`.

- `config.json`, `source-hashes.json`, `binary-hashes.json`, `source-status.txt`.
- `before-checks.json`, `after-checks.json`, `restart-before.json`.
- `jobs.json`, `executors.json`, `worker-scans.json`, scheduler/frontend/worker logs.
- `control-before-restart.json`, `control-after-restart.json`, `control-final.json`.
- `preflight.json`, `cleanup.json`, `summary.json`.

All isolated services were stopped. Test and main ports were checked closed.
Deleted **424 objects only under the unique test prefix** and verified it empty.
Archived then removed **115 operations and the one isolated PostgreSQL root**;
original control-root records, epochs and operation counts matched the preflight
baseline. Temporary storage-credential file and shuffle directories were removed.
Evidence remains; no bucket, shared schema, main catalog or unrelated data was
removed.

## Limits of this verdict

This verifies current query composition, ordinary distributed work, standard
writes/ingestion, retry identity and a normal frontend restart with PostgreSQL
ownership reacquisition. It is **not** new evidence for ambiguous network-failure
injection, concurrent frontend takeover, killed scheduler/worker recovery, paid
embedding execution, production hardening or arbitrary-depth query safety.
Earlier fault-injection evidence remains separate. The main cluster has not been
started or rolled out by this verification.
