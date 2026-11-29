"""Compare the same TLS Flight SQL queries with and without the demo optimizer."""
import argparse
import json
from pathlib import Path
import re
import time
import urllib.request

from adbc_driver_flightsql import DatabaseOptions, dbapi

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('fixture', type=Path)
parser.add_argument('phase', choices=('baseline', 'optimized'))
parser.add_argument('--worker-log', action='append', type=Path, required=True)
parser.add_argument('--evidence', type=Path, required=True)
args = parser.parse_args()
args.evidence.mkdir(parents=True, exist_ok=True)
table = 'planning_fixture'


def jobs():
    with urllib.request.urlopen('http://127.0.0.1:59850/api/jobs', timeout=5) as response:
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

    if args.phase == 'baseline':
        assert update(f'CREATE TABLE {table} (seq BIGINT, id BIGINT)') == 0
        for i in range(12):
            assert update(f'INSERT INTO {table} VALUES ({i}, {1 + i % 3})') == 1

    sql = (f'SELECT l.seq, p.id FROM {table} l JOIN '
           '(SELECT id FROM partner_rows(1) WHERE id / 2 = 1) p '
           'ON l.id = p.id ORDER BY l.seq')
    irrelevant = f'SELECT seq FROM {table} WHERE id / 2 = 1 ORDER BY seq'
    plan = dict(query('EXPLAIN ' + sql))
    other_plan = dict(query('EXPLAIN ' + irrelevant))
    result = {'sql': sql, 'explain': plan, 'unrelated_explain': other_plan}
    evidence = args.evidence / f'{args.phase}.json'
    try:
        logical = plan['logical_plan']
        assert ' / ' in other_plan['logical_plan'], other_plan
        if args.phase == 'baseline':
            assert ' / ' in logical, logical
        else:
            assert ' / ' not in logical and '>=' in logical and '<=' in logical, logical
            assert 'FilterExec' in plan['physical_plan'], plan
        assert query('SELECT id FROM partner.sales.items WHERE id / 2 = 1') == [(2,)]
        previous = {job['job_id'] for job in jobs()}
        offsets = {path: path.stat().st_size for path in args.worker_log}
        result['rows'] = query(sql)
        assert result['rows'] == [(2, 3), (5, 3), (8, 3), (11, 3)], result
        result['jobs'] = [job for job in jobs() if job['job_id'] not in previous]
        assert len(result['jobs']) == 1, result
        job = result['jobs'][0]
        assert job['status'].startswith('Completed'), job
        deadline = time.monotonic() + 8
        while True:
            scans, connector = [], []
            for path, offset in offsets.items():
                with path.open('rb') as worker:
                    worker.seek(offset)
                    for line in worker.read().decode(errors='replace').splitlines():
                        if match := re.search(r'LANCE_SCAN (\{.*\})', line):
                            record = json.loads(match[1])
                            if table in record['uri']:
                                scans.append(record)
                        if match := re.fullmatch(r'DEMO_SCAN pid=(\d+) source=1', line):
                            connector.append(int(match[1]))
            result['scans'], result['connector_pids'] = scans, connector
            if len(scans) == 12 and len({scan['pid'] for scan in scans}) == 2 and connector:
                break
            assert time.monotonic() < deadline, result
            time.sleep(0.05)
        if args.phase == 'optimized':
            baseline = json.loads((args.evidence / 'baseline.json').read_text())
            assert [list(row) for row in result['rows']] == baseline['rows'], result
            assert update(f'INSERT INTO {table} SELECT 12, 3 WHERE 3 / 2 = 1') == 1
            assert update(f'CREATE VIEW {table}_view AS {irrelevant}') == 0
            assert query(f'SELECT seq FROM {table}_view ORDER BY seq') == [
                (i,) for i in range(13) if i % 3 != 0 or i == 12
            ]
            assert update(f'DROP VIEW {table}_view') == 0
            assert update(f'DROP TABLE {table}') == 0
    finally:
        evidence.write_text(json.dumps(result, indent=2))
    print(f"PASS {args.phase}: {job['job_id']}, 4 rows, 12 Lance fragments on two workers, custom connector executed")
