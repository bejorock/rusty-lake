"""Regression for constant window keys across a Ballista shuffle (stock ADBC)."""
import argparse
import json
from pathlib import Path
import re
import time
import urllib.request
import uuid

from adbc_driver_flightsql import DatabaseOptions, dbapi

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('fixture', type=Path)
parser.add_argument('--worker-log', type=Path, action='append', required=True)
parser.add_argument('--evidence', type=Path, required=True)
args = parser.parse_args()
assert len(set(args.worker_log)) == 2
args.evidence.mkdir(parents=True, exist_ok=True)
table = 'window_order_' + uuid.uuid4().hex[:12]
results = []


def get(path):
    with urllib.request.urlopen('http://127.0.0.1:59850' + path, timeout=5) as response:
        return json.load(response)


with dbapi.connect('grpc+tls://localhost:59860', autocommit=True, db_kwargs={
    DatabaseOptions.TLS_ROOT_CERTS.value: (args.fixture / 'tls/ca.crt').read_text(),
    'username': 'demo_admin', 'password': 'fixture-password-1234',
}) as conn:
    def update(sql):
        with conn.cursor() as cur:
            cur.adbc_prepare(sql)
            return cur.adbc_statement.execute_update()

    def query(sql):
        with conn.cursor() as cur:
            cur.execute(sql)
            return cur.fetchall()

    def run(name, sql, expected, check_scan=False):
        previous = {j['job_id'] for j in get('/api/jobs')}
        offsets = {p: p.stat().st_size for p in args.worker_log}
        record = dict(name=name, sql=sql, expected=expected)
        results.append(record)
        try:
            record['actual'] = query(sql)
            assert record['actual'] == expected, record
            if check_scan:
                deadline = time.monotonic() + 5
                while True:
                    scans = []
                    for path, offset in offsets.items():
                        with path.open('rb') as f:
                            f.seek(offset)
                            for line in f.read().decode().splitlines():
                                if (match := re.search(r'LANCE_SCAN (\{.*\})', line)):
                                    scan = json.loads(match[1])
                                    if table in scan['uri']:
                                        scans.append(scan)
                    record['scans'] = scans
                    if len({scan['pid'] for scan in scans}) == 2 and len(scans) == 12:
                        break
                    assert time.monotonic() < deadline, scans
                    time.sleep(0.05)
            print('PASS:', name, flush=True)
        except (dbapi.Error, AssertionError) as exc:
            record['error'] = str(exc)
            print('FAIL:', name, str(exc), flush=True)
        finally:
            record['jobs'] = [j for j in get('/api/jobs') if j['job_id'] not in previous]
            assert len(record['jobs']) == 1, record
            (args.evidence / 'checks.json').write_text(json.dumps(results, indent=2))

    assert update(f'CREATE TABLE {table} (g BIGINT, subgroup BIGINT, seq BIGINT, value BIGINT)') == 0
    try:
        for i in [3, 0, 11, 5, 1, 4, 2, 9, 6, 8, 10, 7]:
            assert update(f'INSERT INTO {table} VALUES (1,{i % 2},{i},{i}), (2,{i % 2},{i},{100-i}), (NULL,0,{i},{i})') == 3
        ascending = 'ROW_NUMBER() OVER (PARTITION BY g ORDER BY seq)'
        descending = 'ROW_NUMBER() OVER (PARTITION BY g ORDER BY seq DESC)'
        for key in (1, 99):
            select = f'SELECT g,seq,{ascending} AS n FROM {table} WHERE g={key} ORDER BY seq'
            (args.evidence / f'explain-{key}.json').write_text(json.dumps(query(f'EXPLAIN {select}'), indent=2))
            run(f'row_number_g{key}', select, [(1, i, i+1) for i in range(12)] if key == 1 else [], key == 1)
        run('descending', f'SELECT seq,{descending} FROM {table} WHERE g=1 ORDER BY seq',
            [(i, 12-i) for i in range(12)])
        run('no_window_order', f'SELECT seq,COUNT(*) OVER (PARTITION BY g) FROM {table} WHERE g=1 ORDER BY seq',
            [(i, 12) for i in range(12)])
        run('cume_dist', f'SELECT seq,CUME_DIST() OVER (PARTITION BY g ORDER BY seq) FROM {table} WHERE g=1 ORDER BY seq',
            [(i, (i+1)/12) for i in range(12)])
        run('cume_dist_empty', f'SELECT CUME_DIST() OVER (PARTITION BY g ORDER BY seq) FROM {table} WHERE g=99', [])
        run('extension_alias', f'SELECT seq,partner_rises(value) OVER (PARTITION BY g ORDER BY seq) FROM {table} WHERE g=1 ORDER BY seq',
            [(i, i) for i in range(12)])
        run('composite_partition', f'SELECT seq,ROW_NUMBER() OVER (PARTITION BY g,subgroup ORDER BY seq) FROM {table} WHERE g=1 ORDER BY seq',
            [(i, (i//2)+1) for i in range(12)])
        run('null_partition', f'SELECT seq,{ascending} FROM {table} WHERE g IS NULL ORDER BY seq',
            [(i, i+1) for i in range(12)])
        run('ordinary_window', f'SELECT g,seq,{ascending} FROM {table} ORDER BY g NULLS LAST,seq',
            [(g, i, i+1) for g in (1, 2, None) for i in range(12)])
        run('nonconstant_multiple_groups', f'SELECT g,seq,{ascending} FROM {table} WHERE g IN (1,2) ORDER BY g,seq',
            [(g, i, i+1) for g in (1, 2) for i in range(12)])
    finally:
        assert update(f'DROP TABLE {table}') == 0
if any('error' in record or not record['jobs'][0]['status'].startswith('Completed') for record in results):
    raise SystemExit(1)
