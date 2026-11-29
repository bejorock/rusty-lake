# Main cluster: ordinary join live verification

## Verdict: PASS; servers left running

Started the main cluster with binaries byte-identical to the successful isolated
MinIO/PostgreSQL verification. Used the existing `s3://<verification-bucket>/warehouse`
catalog and PostgreSQL control database loaded through the frontend's private
`.env`. Normal thread stacks; no provider inference or paid API calls.

| Service | Background task | PID | Endpoint |
| --- | --- | --- | --- |
| Scheduler | bg-158 | 152553 | 127.0.0.1:51050 |
| Executor A | bg-159 | 152586 | Flight 51061 / gRPC 51062 |
| Executor B | bg-160 | 152635 | Flight 51051 / gRPC 51052 |
| Frontend | bg-161 | 152666 | grpc://127.0.0.1:50060 |

Exit/output notifications are disabled as requested. Services have no expiry.
Storage secrets were passed privately, not command-line arguments; the temporary
credential file was removed after startup. PostgreSQL settings remain in the
existing ignored owner-only `.env`. No credentials were changed or committed.

## Tests

New `crates/server/tests/joins.py` executed eleven cases through real Flight
SQL → Ballista → native Lance/MinIO:

1. Inner join with duplicate-key multiplicity.
2. Left join with unmatched and NULL keys.
3. Right join with unmatched and NULL keys.
4. Full outer join.
5. Left semi join.
6. Left anti join.
7. Cross join, expected 25 rows.
8. Ordinary table self-join.
9. Three-table join.
10. WHERE and GROUP BY after a join.
11. NULL-safe `IS NOT DISTINCT FROM` join.

All results matched explicit expected rows. Every submitted job completed.
The test uses unique fixture names and drops only its own two tables.

Also passed:

- `crates/server/tests/flight_sql.py`: ordinary self-join, >16 MiB ingestion,
  standard ADBC ingestion, metadata/typed streaming and distributed SQL.
  Job **go8MyW8** read 8,500 rows across nine fragments on both executors.
- `crates/server/tests/databases.py`: ordinary cross-database join with expected
  `(1,10)` and `(3,30)` pairs, qualified ingestion/DML and catalog isolation.

## Final checks and evidence

- **35 completed jobs, zero failed jobs** in this fresh scheduler session.
- Two registered executors; fresh `SELECT 1` succeeded.
- Registered table list matched the pre-test baseline (empty).
- Control view: **190 committed operations, zero pending**. Retained normal write
  history; no control ledger or unrelated data was deleted.
- Temporary test registrations/databases removed. DROP unregisters tables;
  physical object garbage collection is separate and was not forced in the main
  catalog.
- No application code changes, commit or paid embedding calls. Added join test
  and this report only in this rollout step. Servers intentionally left running.

Frozen ignored evidence: `.recovery-verification/main-joins/` contains
`binary-hashes.json`, `baseline.json`, exact SQL/expected actual rows and job IDs
in `join-checks.json`, `summary.json`, `jobs.json`, `executors.json`, and service
log snapshots. Test subprocess output also confirmed distributed worker PIDs.

This verifies these concrete join cases, not every SQL shape, join optimization,
failure-recovery scenario or cross-table ANN eligibility transformation.
