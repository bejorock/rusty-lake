"""Verify a downstream window function over stock Flight SQL on the demo cluster."""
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
parser.add_argument('--worker-log', action='append', type=Path, required=True)
parser.add_argument('--evidence', type=Path, required=True)
args = parser.parse_args()
args.evidence.mkdir(parents=True, exist_ok=True)
checks = []
table = 'window_fixture_' + uuid.uuid4().hex[:12]
# Unequal group sequences, repeated values, NULLs and an all-NULL group.
values = {group: [group, group + 4, None, group + 1, group + (group % 6), group + 4]
          for group in range(16)}
values[16] = [None] * 6


def jobs():
    with urllib.request.urlopen('http://127.0.0.1:59850/api/jobs', timeout=5) as response:
        return json.load(response)


def reference(reverse=False):
    result = []
    for group, series in values.items():
        count, previous = 0, None
        for i in sorted(range(len(series)), reverse=reverse):
            value = series[i]
            if value is not None:
                if previous is not None and value > previous:
                    count += 1
                previous = value
            result.append((group, i, count))
    return sorted(result)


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

    def check(sql, expected, require_execution=False):
        record = {'sql': sql, 'expected': expected}
        checks.append(record)
        previous = {j['job_id'] for j in jobs()}
        offsets = {path: path.stat().st_size for path in args.worker_log}
        try:
            record['actual'] = query(sql)
            assert record['actual'] == expected, record
            record['jobs'] = [j for j in jobs() if j['job_id'] not in previous]
            assert len(record['jobs']) == 1 and record['jobs'][0]['status'].startswith('Completed'), record
            if require_execution:
                deadline = time.monotonic() + 5
                while True:
                    traces = []
                    for path, offset in offsets.items():
                        with path.open('rb') as log:
                            log.seek(offset)
                            traces.extend(m.groups() for line in log.read().decode().splitlines()
                                          if (m := re.fullmatch(r'DEMO_WINDOW evaluate pid=(\d+) rows=(\d+)', line)))
                    record['worker_evaluations'] = traces
                    if len(traces) == len(values) and all(rows == '6' for _, rows in traces):
                        break
                    assert time.monotonic() < deadline, traces
                    time.sleep(0.05)
            print('PASS:', sql)
        finally:
            (args.evidence / 'checks.json').write_text(json.dumps(checks, indent=2))

    assert update(f'CREATE TABLE {table} (g BIGINT, seq BIGINT, value BIGINT)') == 0
    try:
        # Each insertion interleaves all groups and inserts sequence numbers out of order.
        for i in (3, 0, 5, 1, 4, 2):
            rows = ','.join(f'({g},{i},{series[i] if series[i] is not None else "NULL"})'
                            for g, series in reversed(values.items()))
            assert update(f'INSERT INTO {table} VALUES {rows}') == len(values)
        forward = f'partner_rising_count(value) OVER (PARTITION BY g ORDER BY seq)'
        reverse = f'partner_rises(value) OVER (PARTITION BY g ORDER BY seq DESC)'
        check(f'SELECT g, seq, {forward} FROM {table} ORDER BY g, seq', reference(), True)
        check(f'SELECT g, seq, {reverse} FROM {table} ORDER BY g, seq', reference(True), True)
        check(f'SELECT g, seq, ROW_NUMBER() OVER (PARTITION BY g ORDER BY seq) FROM {table} ORDER BY g, seq',
              [(g, i, i + 1) for g, i, _ in reference()])
        # Keep both sort keys nonconstant. On the pinned distributed engine,
        # filtering to g = a constant can lose the ordering proof at shuffle.
        check(f'SELECT g, seq, {forward} FROM {table} WHERE value=9999', [])
        for sql in (
            f'INSERT INTO {table} SELECT g, seq, {forward} FROM {table}',
            f'CREATE VIEW {table}_view AS SELECT g, seq, {forward} FROM {table}',
        ):
            try:
                update(sql)
            except dbapi.Error as exc:
                assert 'partner_rising_count' in str(exc), exc
            else:
                if sql.startswith('CREATE VIEW'):
                    update(f'DROP VIEW {table}_view')
                raise AssertionError(f'Read-only function unexpectedly accepted: {sql}')
            print('PASS: read-only isolation:', sql)
        assert query(f'SELECT count(*) FROM {table}') == [(6 * len(values),)]
    finally:
        assert update(f'DROP TABLE {table}') == 0
