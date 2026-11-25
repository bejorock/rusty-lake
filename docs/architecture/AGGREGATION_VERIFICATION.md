# Main-cluster aggregation verification

**Result: PASS — 26 checks, 25 November 2026.**

Ran `crates/frontend/tests/aggregations.py` on the existing main Flight SQL endpoint
`grpc://127.0.0.1:50060`, scheduler `http://127.0.0.1:51050`, backed by MinIO
and PostgreSQL. Application commit: `b8b55285119d9ee26a71f155a0c67c828a7b1dba`.
No application changes, restart, embedding calls, or reset were required.

## Coverage

- 12,000 deterministic fact rows in 12 separate inserts/fragments, five dimension
  rows, duplicate grouping keys, nullable values and dimensions, signed integers,
  exact `DECIMAL(18,2)` values and Boolean flags.
- Global and grouped COUNT/SUM/MIN/MAX/AVG; multiple keys; WHERE versus HAVING;
  grouped/global DISTINCT; aggregate FILTER and CASE; empty/all-NULL inputs.
- Exact decimal totals, population/sample variance and standard deviation;
  aggregate sorting with LIMIT/OFFSET; join then grouping; aggregate subqueries.
- GROUPING SETS, ROLLUP and CUBE, including distinguishing real NULL keys from
  subtotal placeholders via GROUPING().
- Rechecked aggregates after deleting IDs divisible by seven and appending 250
  rows: final fixture count 10,535.

Expected results use independently generated Python groups/sets and Decimal
arithmetic, not another SQL query. Floating-point comparisons use documented
relative/absolute tolerances of 1e-10; decimals compare exactly.

## Actual distributed execution

Captured EXPLAIN shows `LanceScan: version=13, fragments=12`, partial
`AggregateExec`, hash repartition by region into four partitions, then
`AggregateExec: mode=FinalPartitioned`. The distributed plan splits this across
partial/shuffle and final stages. Actual global-aggregate job worker records
confirm both executors, PIDs 313871 and 313913, scanned its fragments.
All 26 separately checked aggregate query jobs completed successfully.

## Preservation and cleanup

Both UUID fixture tables were unregistered; registered catalog equals its
pre-test baseline. DROP does not physically garbage-collect retained files.
All 260 pre-existing PostgreSQL operation payloads and the ownership epoch are
unchanged. Final ledger: 279 committed records, zero pending. Main scheduler,
executors and frontend PIDs remained unchanged and all were left running.

## Reproduction and evidence

```sh
uv run --no-project --with adbc-driver-flightsql --with pyarrow \
  python crates/frontend/tests/aggregations.py \
  --evidence .recovery-verification/main-aggregation \
  --executor-log /path/to/executor-a.log \
  --executor-log /path/to/executor-b.log
```

Use a fresh evidence directory for a new run. This explicitly creates and drops
UUID tables on the selected endpoint; it is not an automatic unit test.

Evidence directory: `.recovery-verification/main-aggregation/`:
`checks.json` (SQL, expected/actual, Arrow schema and jobs), `explain.json`,
`worker-scans.json`, `query-jobs.json`, `oracle.json`, `updates.jsonl`,
`main-before.json`, `main-after.json`, `tables-before.json`, `tables-after.json`,
`test.log`, `summary.json` and source hash.

This is bounded correctness/distribution evidence, not a claim that every
DataFusion aggregate, overflow mode, skew scenario, memory-spill path, or large
production workload has been tested.
