# Main IN / LIKE verification

**Initial main result: REVISE — 25 November 2026.** Main application commit `b8b5528`.

**Follow-up fix: PASS on an isolated two-executor cluster; not yet deployed to main.**
See the correction section below. Initial failure evidence remains unchanged.

Explicit live test `crates/frontend/tests/in_like.py` used two UUID fixture
tables, 2,400 text rows in six fragments, duplicate subquery values and NULLs.
Main endpoints: Flight SQL 50060, scheduler 51050. No restart or application fix.

## Results

Full suite: **29 passed, five failed**. Three additional source-free backslash
escape queries passed. Two minimal source-free NOT IN reproductions failed.

Passed: literal IN/NOT IN, literal NULL candidate semantics, string membership,
IN subqueries, empty subqueries (including NULL lhs), projected membership
unknowns, ordinary case-sensitive LIKE, prefix/suffix/substring, `_`, `%`, empty
strings, NOT LIKE, ILIKE/NOT ILIKE, apostrophes, newline patterns, tested Unicode,
NULL patterns, combined predicates, joins, GROUP BY/HAVING and reads after
DELETE using IN plus ILIKE. Both main executors scanned fixture data.

## Correctness defect: NOT IN subquery NULL handling

```sql
SELECT x
FROM (VALUES (1),(2),(CAST(NULL AS BIGINT))) t(x)
WHERE x NOT IN (
  SELECT y FROM (VALUES (1),(CAST(NULL AS BIGINT))) s(y)
)
ORDER BY x NULLS LAST;
```

Expected no rows; actual **2 and NULL**. The table-backed case similarly
returned 1,942 rows instead of zero. Even removing NULL from the RHS still
incorrectly admits a NULL lhs: minimal expected `[2]`, actual `[2,NULL]`;
table-backed expected 1,599, actual 1,942. Literal-list NOT IN behaves correctly.
This is a confirmed end-to-end defect. Its precise optimizer/executor/wire
root cause is **not established** by this test; do not label it a Lance defect
or claim the pinned DataFusion implementation alone has been isolated.
Retain failing assertions. No implementation fix or redeployment was attempted.

## Limitation: custom LIKE ESCAPE

The three `ESCAPE '!'` queries reject at execution with:

```
LIKE does not support escape_char other than the backslash (\)
```

Default backslash escaping of literal `_` and `%`, and explicit `ESCAPE '\'`,
were separately verified successfully with real Flight SQL queries. Therefore
normal LIKE works, but arbitrary SQL escape characters are not supported by
this running stack. This limitation is distinct from silent wrong NOT IN rows.

## Preservation and evidence

Both attempted fixture runs cleaned their own tables. Registered catalog is
byte-identical before/after. All 333 pre-existing control payloads and the
ownership epoch are unchanged. Final ledger: 356 committed, zero pending.
Main PIDs 313837/313871/313913/313951 remained running unchanged.
No inference calls, data reset, physical-GC claim, commit or app edits.

Across initial/full/reproduction queries: **62 completed jobs, three failed**
(the three custom-escape queries). Successful job status alone does not imply
correctness: NOT IN jobs completed but failed result assertions.

Evidence `.recovery-verification/main-in-like/`:
- `test.log`, `checks.json`: original first failing run, preserved.
- `full-test.log`, `full/checks.json`, `full/summary.json`: all 34 cases,
  exact SQL, expected/actual rows, Arrow schemas and failures.
- `minimal-and-backslash.json`: five actual queries, expected/actual results,
  minimal NOT IN EXPLAIN output.
- `main-before.json`, `main-after.json`, both runs' catalog snapshots,
  `jobs.json`, `summary.json` and `full/worker-scans.json`.

Reproduce full suite using a fresh evidence directory:

```sh
uv run --no-project --with adbc-driver-flightsql --with pyarrow \
  python crates/frontend/tests/in_like.py \
  --evidence .recovery-verification/main-in-like-new \
  --executor-log /path/to/executor-a.log \
  --executor-log /path/to/executor-b.log
```

The script intentionally exits nonzero while these assertions fail; it records
all query failures rather than changing expected SQL semantics to match bugs.


## Correction: NULL-aware anti-join planning

Source isolation identified the exact path: Ballista 54.1 defaults to preferring
sort-merge joins; DataFusion 54.2's physical planner selects that operator without
retaining `Join.null_aware`. SortMergeJoinExec has no corresponding flag. The
logical/physical codecs are not the cause. Reproducing the same source-free SQL
with the correction disabled returns `[2,2,NULL]`; enabling it returns no rows.

`crates/lance/src/planning/not_in.rs` adds a scheduler-side logical optimizer
rule, after normal decorrelation/equi-key extraction. It rewrites a single-key
NULL-aware anti join into an ordinary anti join plus a global RHS aggregate
`count(1)`/`count(key)`, filtering the remaining rows with:

```
RHS_count = 0 OR (left_key IS NOT NULL AND RHS_count = RHS_non_null_count)
```

The final projection preserves the original left-side schema. Thus the empty
RHS admits even NULL left keys; any NULL in a nonempty RHS excludes all rows;
otherwise only non-NULL unmatched left keys survive. These are ordinary
serializable/distributable operators; there is no dependency on shared
in-process NULL-aware hash-join atomics. Ordinary joins remain unchanged.

This follows the approach documented by upstream Ballista PR 2199:
https://github.com/apache/datafusion-ballista/pull/2199

Safety boundaries: the RHS is read twice. Accepted sources are VALUES, MemTable
and ordinary version-pinned lakehouse tables. Volatile expressions, remaining
embedded subqueries/outer references, bounded RHS inputs, search providers,
unknown providers, residual join conditions and unequal key types fail closed
rather than silently emitting wrong rows. Complex unsupported NOT IN shapes
therefore may return a planning error; this is not a general correlated or
multi-column NOT IN implementation. Subquery re-evaluation adds a second RHS
scan, not a change to ordinary table data or write behavior.

Regression tests `crates/lance/tests/not_in.rs` cover the disabled-rule RED
counterexample, both codecs, NULL lhs/RHS, duplicate values, runtime-empty
MemTable RHS, coercion/TRY_CAST, nested and multiple NOT IN predicates, and
bounded-RHS refusal. Final workspace: **111 passed, 14 opt-in tests ignored**;
strict clippy, normal build and format checks passed. Independent review approved.

Final isolated Flight SQL suite: **31 successful assertions, three explicitly
expected upstream custom-ESCAPE rejections, zero unexpected failures**. Both
executors 342932/342963 scanned fixture rows; both originally failing NOT IN
cases now match their independent Python oracle. Tables were dropped and local
pending count was zero. Main services, main data and PG were not used or changed
by the correction tests. No provider inference calls, commit or main deployment.

The suite's `--allow-known-like-limitation` accepts only the three named custom
escape cases with the exact upstream rejection, never a wrong result or another
error. Without that flag, they remain failing compatibility assertions. The
restriction is explicitly in pinned `datafusion-physical-expr-54.2.0/src/planner.rs`;
no custom SQL rewriting or DataFusion fork was added for it.

Final evidence: `.recovery-verification/not-in-fix/` contains final checks and
expected/actual rows, worker scans, jobs, frozen source hashes and build/test
logs. All isolated services were stopped; main PIDs remain unchanged. The fix
requires a controlled main rollout before the running main cluster benefits.
