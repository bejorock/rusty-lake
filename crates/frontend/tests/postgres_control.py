"""Isolated live PostgreSQL-backed Flight SQL/Ballista/MinIO verification.
Run prepare, restart only the isolated frontend with the same control DB/root,
then run verify. Never edits the ledger or retries failed SQL automatically.
uv run --no-project --with adbc-driver-flightsql --with pyarrow python \
  crates/frontend/tests/postgres_control.py --phase prepare --flight grpc://127.0.0.1:53060
"""
import argparse
import concurrent.futures
import json
import urllib.request
import adbc_driver_flightsql.dbapi as db

p = argparse.ArgumentParser(description=__doc__)
p.add_argument('--phase', choices=['prepare', 'verify'], required=True)
p.add_argument('--flight', default='grpc://127.0.0.1:53060')
p.add_argument('--scheduler', default='http://127.0.0.1:53050')
a = p.parse_args()
name = 'postgres_control_check'

def update(sql):
    with db.connect(a.flight, autocommit=True) as conn:
        with conn.cursor() as cursor:
            cursor.adbc_prepare(sql)
            return cursor.adbc_statement.execute_update()

def query(sql):
    with db.connect(a.flight, autocommit=True) as conn:
        with conn.cursor() as cursor:
            cursor.execute(sql)
            return cursor.fetch_arrow_table().to_pylist()

if a.phase == 'prepare':
    assert update(f'CREATE TABLE {name} (id BIGINT, body VARCHAR)') == 0
    assert update(f"INSERT INTO {name} VALUES (1,'rust database'),(2,'rust query')") == 2
    assert update(f'CREATE INDEX body_fts ON {name} USING INVERTED (body)') == 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(lambda i: update(f"INSERT INTO {name} VALUES ({i},'rust concurrent')"), range(3, 7)))
    assert results == [1]*4, results
    assert update(f'DELETE FROM {name} WHERE id=2') == 1
    assert update(f"CALL optimize_fts_index('{name}','body_fts')") == 0
    # No-op optimization also gets a recoverable native transaction identity.
    assert update(f"CALL optimize_fts_index('{name}','body_fts')") == 0
    assert query(f"SELECT count(*) AS n FROM fts_search('{name}','body','rust')") == [{'n': 5}]
else:
    assert query(f'SELECT id FROM {name} ORDER BY id') == [{'id': i} for i in [1,3,4,5,6]]
    assert query(f"SELECT count(*) AS n FROM fts_search('{name}','body','rust')") == [{'n': 5}]
ops = query(f"SELECT operation_id,state,affected_rows FROM erica.system.write_operations WHERE table_name='{name}'")
assert len(ops) == 10 and all(o['state'] == 'committed' for o in ops), ops
assert sum(o['affected_rows'] for o in ops) == 7, ops
print(json.dumps({'phase': a.phase, 'durable_operations': ops}))
with urllib.request.urlopen(a.scheduler + '/api/jobs') as response:
    jobs = json.load(response)
assert len(jobs) > 0 and all(j.get('status') == 'Completed' for j in jobs), jobs
print('Scheduler confirms', len(jobs), 'completed Ballista jobs')
if a.phase == 'verify':
    assert update(f"CALL drop_fts_index('{name}','body_fts')") == 0
    assert update(f'DROP TABLE {name}') == 0
    print('PASS: committed control records and Lance data survived frontend replacement; test table removed')
