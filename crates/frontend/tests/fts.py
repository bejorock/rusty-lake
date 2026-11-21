"""Native FTS over Flight SQL/Ballista/MinIO. Creates only a uniquely named test table.
uv run --no-project --with adbc-driver-flightsql --with pyarrow python \
  crates/frontend/tests/fts.py --executor-log PATH --executor-log PATH
"""
import argparse
import json
from pathlib import Path
import re
import time
import uuid
import urllib.request
import adbc_driver_flightsql.dbapi as db

p = argparse.ArgumentParser(description=__doc__)
p.add_argument('--flight', default='grpc://127.0.0.1:50060')
p.add_argument('--scheduler', default='http://127.0.0.1:51050')
p.add_argument('--executor-log', type=Path, action='append', required=True)
a = p.parse_args()
name = 'fts_' + uuid.uuid4().hex[:12]
starts = {path: path.stat().st_size for path in a.executor_log}
with db.connect(a.flight, autocommit=True) as conn:
    with conn.cursor() as cursor:
        def update(sql):
            cursor.adbc_prepare(sql)
            return cursor.adbc_statement.execute_update()
        def query(sql):
            cursor.execute(sql)
            return cursor.fetch_arrow_table().to_pylist()
        update(f'CREATE TABLE {name} (id BIGINT, body VARCHAR)')
        try:
            update(f"INSERT INTO {name} VALUES (1,'rust database database'),(2,'rust engine'),(3,'cooking ramen'),(4,NULL)")
            update(f'CREATE INDEX body_fts ON erica.public.{name} USING INVERTED (body)')
            def coverage(expected):
                before = query(f"SELECT version FROM erica.system.tables WHERE table_schema='public' AND table_name='{name}'")[0]['version']
                rows = query(f"SELECT * FROM fts_indexes('{name}')")
                assert len(rows) == 1, rows
                row = rows[0]
                assert row['index_name'] == 'body_fts' and row['columns'] == 'body', row
                assert row['table_version'] == before, row
                actual = tuple(row[k] for k in ('indexed_rows','unindexed_rows','indexed_fragments','unindexed_fragments'))
                assert actual == expected, (actual, expected)
                after = query(f"SELECT version FROM erica.system.tables WHERE table_schema='public' AND table_name='{name}'")[0]['version']
                assert before == after, (before, after)
            coverage((4,0,1,0))
            sql = f"SELECT id,_score FROM fts_search('{name}','body','rust') ORDER BY _score DESC,id"
            rows = query(sql)
            assert {r['id'] for r in rows} == {1,2} and all(r['_score'] > 0 for r in rows), rows
            update(f"INSERT INTO {name} VALUES (5,'rust database')")
            assert len(query(sql)) == 3
            coverage((4,1,1,1))
            update(f"CALL optimize_fts_index('{name}','body_fts')")
            coverage((5,0,2,0))
            update(f'DELETE FROM {name} WHERE id=2')
            coverage((4,0,2,0))
            assert query(f"SELECT id FROM fts_search('{name}','body','rust') WHERE id>1 ORDER BY id LIMIT 1") == [{'id':5}]
            assert query(f"SELECT id FROM fts_search('{name}','body','zzzxxyy')") == []
            for bad in [f'CREATE UNIQUE INDEX bad ON {name} USING INVERTED (body)', f'CREATE INDEX bad ON {name} USING INVERTED (id)']:
                try:
                    update(bad)
                except Exception:
                    pass
                else:
                    raise AssertionError(bad)
            update(f"CALL drop_fts_index('{name}','body_fts')")
            assert query(f"SELECT * FROM fts_indexes('{name}')") == []
        finally:
            update(f'DROP TABLE {name}')
# Read only new entries; log capture is asynchronous.
deadline = time.monotonic() + 10
while True:
    events = []
    for path,start in starts.items():
        with path.open() as log:
            log.seek(start)
            for line in log:
                if 'LANCE_FTS ' in line:
                    e = json.loads(line.split('LANCE_FTS ',1)[1])
                    if e['uri'].endswith('$'+name): events.append(e)
    if len(events) >= 12 or time.monotonic() >= deadline: break
    time.sleep(.1)
assert len(events) == 12, events
with urllib.request.urlopen(a.scheduler+'/api/jobs', timeout=10) as response:
    jobs = {j['job_id']:j for j in json.load(response)}
for event in events:
    job = re.search(r'TID \d+ ([^/]+)/',event['task']).group(1)
    assert jobs[job]['status'] == 'Completed', jobs[job]
print(json.dumps({'table':name,'fts_worker_operations':len(events),'worker_pids':sorted({e['pid'] for e in events}),'jobs':sorted({re.search(r'TID \d+ ([^/]+)/',e['task']).group(1) for e in events}),'result':'PASS'}))
