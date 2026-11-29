"""Verify an independently registered aggregate over TLS on two demo workers."""
import argparse
from collections import defaultdict
import json
import math
from pathlib import Path
import re
import time
import urllib.request
import uuid

from adbc_driver_flightsql import DatabaseOptions, dbapi

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('fixture', type=Path)
parser.add_argument('--worker-log', action='append', type=Path, required=True)
parser.add_argument('--evidence', type=Path, required=True)
args = parser.parse_args()
assert len(set(args.worker_log)) == 2, 'Provide both distinct worker logs'
args.evidence.mkdir(parents=True, exist_ok=True)
checks = []
table = 'aggregate_fixture_' + uuid.uuid4().hex[:12]


def jobs():
    with urllib.request.urlopen('http://127.0.0.1:59850/api/jobs', timeout=5) as response:
        return json.load(response)


def reference(rows):
    usable = [(p, w) for _, p, w in rows if p is not None and w is not None]
    weight = sum(w for _, w in usable)
    return sum(p * w for p, w in usable) / weight if weight else None


rows = [
    row for i in range(16) for row in (
        (0, i + 1, i + 2), (0, i * 3, 1), (1, i * 2, 4),
        (1, None, 9), (1, 100, None), (2, 555, 0),
    )
]
groups = defaultdict(list)
for row in rows:
    groups[row[0]].append(row)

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

    def check(sql, expected, require_two=False):
        record = {'sql': sql, 'expected': expected}
        checks.append(record)
        previous = {j['job_id'] for j in jobs()}
        offsets = {path: path.stat().st_size for path in args.worker_log} if require_two else {}
        try:
            actual = query(sql)
            record['actual'] = actual
            assert len(actual) == len(expected), (actual, expected)
            for observed, oracle in zip(actual, expected):
                assert len(observed) == len(oracle)
                for value, want in zip(observed, oracle):
                    if isinstance(want, float):
                        assert value is not None and math.isclose(value, want, rel_tol=1e-12), (actual, expected)
                    else:
                        assert value == want, (actual, expected)
            completed = [j for j in jobs() if j['job_id'] not in previous]
            record['jobs'] = completed
            assert len(completed) == 1 and completed[0]['status'].startswith('Completed'), completed
            deadline = time.monotonic() + 5
            while require_two:
                traces = []
                for path, offset in offsets.items():
                    with path.open('rb') as log:
                        log.seek(offset)
                        traces.extend(line for line in log.read().decode().splitlines()
                                      if line.startswith('DEMO_AGGREGATE '))
                record['worker_traces'] = traces
                updates = [match for line in traces if (match := re.fullmatch(
                    r'DEMO_AGGREGATE update pid=(\d+) rows=(\d+)', line))]
                if (len({match[1] for match in updates}) == 2
                        and sum(int(match[2]) for match in updates) == 64
                        and any(line.startswith('DEMO_AGGREGATE merge ') for line in traces)):
                    break
                assert time.monotonic() < deadline, traces
                time.sleep(0.05)
            print('PASS:', sql)
        finally:
            (args.evidence / 'checks.json').write_text(json.dumps(checks, indent=2))

    assert update(f'CREATE TABLE {table} (g BIGINT, price DOUBLE, weight DOUBLE)') == 0
    try:
        for start in range(0, len(rows), 6):
            values = ','.join('(' + ','.join('NULL' if v is None else str(v) for v in row) + ')'
                              for row in rows[start:start + 6])
            assert update(f'INSERT INTO {table} VALUES {values}') == 6
        check(f'SELECT partner_weighted_avg(price, weight), count(*) FROM {table}',
              [(reference(rows), len(rows))], require_two=True)
        check(f'SELECT g, partner_wavg(price, weight), count(*) FROM {table} GROUP BY g ORDER BY g',
              [(g, reference(group), len(group)) for g, group in sorted(groups.items())], require_two=True)
        check(f'SELECT partner_weighted_avg(price, weight) FILTER (WHERE g=0) FROM {table}',
              [(reference(groups[0]),)])
        check(f'SELECT partner_weighted_avg(price, weight) FROM {table} WHERE g=99', [(None,)])
        for sql in (
            f'INSERT INTO {table} SELECT 0, partner_weighted_avg(price, weight), 1 FROM {table}',
            f'CREATE VIEW {table}_view AS SELECT partner_weighted_avg(price, weight) FROM {table}',
        ):
            try:
                update(sql)
            except dbapi.Error as exc:
                assert 'partner_weighted_avg' in str(exc), exc
            else:
                if sql.startswith('CREATE VIEW'):
                    update(f'DROP VIEW {table}_view')
                raise AssertionError(f'Read-only function unexpectedly accepted: {sql}')
            print('PASS: read-only isolation:', sql)
        assert query(f'SELECT count(*) FROM {table}') == [(len(rows),)]
    finally:
        assert update(f'DROP TABLE {table}') == 0
