# Main-cluster complex mixed-table aggregation verification

**PASS — 24 checks, 25 November 2026.** Application commit
`b8b55285119d9ee26a71f155a0c67c828a7b1dba`; no application changes or restart.

## Live workload

Explicitly ran `crates/frontend/tests/complex_aggregations.py` against the main
Flight SQL endpoint (`127.0.0.1:50060`), Ballista scheduler (`127.0.0.1:51050`),
MinIO and PostgreSQL. Five UUID fixture tables:

| Table | Initial rows |
| --- | ---: |
| Customers | 240 |
| Orders | 9,000 |
| Line items | 27,000 |
| Products, text and two-dimensional vectors | 36 |
| Refunds, including repeated order keys | 795 |

**37,071 initial rows** across separate insert batches/fragments. Nullable
customer references, unmatched customers, canceled orders, multiple lines per
order, multiple refunds per order, decimal prices and independent categories
exercise real join cardinality. Later deleted 819 orders, appended 300 orders
and 900 lines, then checked fresh results. Unmatched lines intentionally remain
and must not contribute through an inner order join.

## Verified query shapes

1. Four-table joins grouped by region/category with exact decimal revenue.
2. CTE plus joined HAVING.
3. Independently preaggregated sales/refunds joined to avoid revenue fanout.
4. Raw one-to-many refund join with DISTINCT counts and expected fanout.
5. Correlated EXISTS aggregation.
6. Correlated NOT EXISTS aggregation.
7. LEFT joins distinguishing COUNT(*) from COUNT(nullable joined column).
8. Semi-join grouped aggregation.
9. Anti-join grouped aggregation.
10. Nested aggregate derived-table average.
11. ROW_NUMBER over grouped revenue, selecting top two categories per region.
12. Running SUM over grouped decimal results.
13. ROLLUP across a four-table join.
14. Multiple-column DISTINCT followed by regrouping.
15. UNION ALL of sales and refunds, then grouping.
16. FTS result relation joined to orders, lines and customers, then grouped.
17. Full exact vector relation filtered/joined/grouped, including distance SUM.
18. Locally bounded native ANN results joined to ordinary tables and grouped.
19. ANN plus FTS plus three ordinary sources, then grouped aggregation.
20. Two independently bounded ANN branches joined and aggregated.
21. FTS score average after row-multiplying line-item join.
22. Four-table totals after deleting orders.
23. Mixed ANN/FTS/ordinary aggregate after delete and append.
24. Joined distinct customer/order/product counts after mutations.

Ordinary result expectations come from Python joins, groups, sets and Decimal
arithmetic, not another SQL engine. Vectors are deterministic `[product_id,0]`;
ANN probes both partitions, and fixture distances around the selected boundaries
are unique. This checks integration against independently known neighbors, not
a general ANN-recall claim. FTS membership follows the synthetic documents;
score-average preservation uses actual standalone FTS scores, **not an
independent reimplementation of BM25**. Floating-point tolerance: 1e-9.

## Distribution and observed outcomes

All **71 submitted jobs completed**, zero failed. All 24 result assertions
passed, with exact decimal comparisons. Actual worker diagnostics include 711
ordinary scan records, seven FTS records and six vector records. The initial
four-table grouped query scanned on **both** executors (313871 and 313913).
Captured EXPLAIN records the distributed ordinary join/aggregation plan.
Search sources remain one whole-table task per source; these results do not
claim fragment-parallel ANN or predicate pushdown through arbitrary joins.

## Preservation

All five fixtures were unregistered. Registered catalog is byte-identical to
its baseline. DROP does not physically reclaim retained fixture files.
All **279 pre-existing operation payloads** and the ownership epoch are
unchanged. Final PostgreSQL ledger: **333 committed, zero pending**. Scheduler,
executors and frontend PIDs did not change and were left running. No inference
API calls, main-service restart, reset or application fixes were needed.

## Reproduce and inspect

```sh
uv run --no-project --with adbc-driver-flightsql --with pyarrow \
  python crates/frontend/tests/complex_aggregations.py \
  --evidence .recovery-verification/main-complex-aggregation \
  --executor-log /path/to/executor-a.log \
  --executor-log /path/to/executor-b.log
```

Use a fresh evidence directory per invocation. This is an explicit live fixture
writer, not an automatically invoked unit test.

Evidence: `.recovery-verification/main-complex-aggregation/` contains
`checks.json` (exact SQL, expected/actual rows, Arrow schemas, job IDs),
`fixture.json` (UUID names, counts, oracle hash), `updates.jsonl`, `explain.json`,
`worker-records.json`, `jobs.json`, `main-before.json`, `main-after.json`,
`tables-before.json`, `tables-after.json`, `summary.json` and `test.log`.

Bounded correctness evidence only: no claim of exhaustive SQL coverage,
large-scale spilling/skew performance, concurrent snapshot isolation across
multiple statements, or long-running production readiness.
