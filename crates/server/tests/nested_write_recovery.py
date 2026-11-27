"""Phased Flight SQL regression for a disposable local warehouse and ledger.

Use recovery-test-hooks binaries, set ERICA_INDEX_TEST_CONTROL on the worker,
and allow at least two task slots. See docs/architecture/NESTED_RECOVERY_VERIFICATION.md.
"""

import argparse
import json
import os
from pathlib import Path
import subprocess
import uuid

from adbc_driver_flightsql import dbapi

NATIVE = 'north.sales.archive.orders'
PROJECTED = 'north."sales.archive".orders'
ORIGINAL = f'INSERT INTO {NATIVE} VALUES (99)'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('phase', choices=['prepare', 'submit', 'blocked', 'recovered'])
    parser.add_argument('--directory', type=Path, required=True)
    parser.add_argument('--uri', required=True)
    parser.add_argument('--client', type=Path, required=True)
    args = parser.parse_args()
    endpoint = args.uri.replace('grpc://', 'http://')
    assert endpoint.startswith('http://127.0.0.1:'), 'loopback test endpoints only'
    directory = args.directory.resolve()
    gate = directory / 'control'
    case_file = directory / 'case.json'

    def update(sql, request_id=None):
        env = dict(os.environ, FLIGHT_SQL_URI=endpoint)
        env.pop('ERICA_REQUEST_ID', None)
        if request_id is not None:
            env['ERICA_REQUEST_ID'] = request_id
        return subprocess.run([args.client.resolve(), '--update', sql], env=env,
                              text=True, capture_output=True, timeout=90)

    def success(sql, count):
        result = update(sql)
        assert result.returncode == 0, (sql, result.stderr)
        assert result.stdout.strip() == f'Affected rows: {count}', result.stdout

    if args.phase == 'submit':
        case = json.loads(case_file.read_text())
        result = update(ORIGINAL, case['request_id'])
        assert result.returncode != 0, result.stdout
        print(result.stderr, flush=True)
        return

    with dbapi.connect(args.uri, autocommit=True) as conn:
        def query(sql):
            with conn.cursor() as cursor:
                cursor.execute(sql)
                return cursor.fetchall()

        def data(name):
            return query(f'SELECT id FROM {name} ORDER BY id')

        def operation_states(op):
            return query(
                'SELECT state, affected_rows FROM system.write_operations '
                f"WHERE operation_id='{op}'"
            )

        if args.phase == 'prepare':
            assert query('SELECT * FROM system.tables') == []
            assert query('SELECT * FROM system.write_operations') == []
            for sql in [
                'CREATE NAMESPACE north', 'CREATE NAMESPACE north.sales',
                'CREATE NAMESPACE north.sales.archive', 'CREATE TABLE orders (id BIGINT)',
                f'CREATE TABLE {NATIVE} (id BIGINT)',
            ]:
                success(sql, 0)
            success('INSERT INTO orders VALUES (10)', 1)
            success(f'INSERT INTO {NATIVE} VALUES (20)', 1)
            [(uri,)] = query("SELECT dataset_uri FROM system.write_operations WHERE "
                             "table_schema='sales.archive' AND table_name='orders' "
                             "AND dataset_uri NOT LIKE '%/__manifest'")
            path = Path(uri.removeprefix('file://')).resolve()
            assert uri.startswith('file://') and path.is_relative_to(directory / 'catalog'), uri
            case_file.write_text(json.dumps({'uri': uri, 'request_id': str(uuid.uuid4())}))
            gate.mkdir(exist_ok=True)
            (gate / 'arm.json').write_text(json.dumps([{'uri': uri, 'mode': 'before'}]))
            print(f'Prepared pending-write test for {NATIVE}')
            return

        case = json.loads(case_file.read_text())
        if args.phase == 'blocked':
            assert (gate / 'arrived-0').read_text() == case['uri']
            [(op, schema, table, uri)] = query(
                'SELECT operation_id, table_schema, table_name, dataset_uri '
                "FROM system.write_operations WHERE state='pending'"
            )
            assert (schema, table, uri) == ('sales.archive', 'orders', case['uri'])
            for name in [NATIVE, PROJECTED]:
                rejected = update(f'INSERT INTO {name} VALUES (88)')
                assert rejected.returncode != 0 and op in rejected.stderr, rejected.stderr
                assert 'blocked by unresolved operation' in rejected.stderr, rejected.stderr
                assert data(name) == [(20,)]
                print(f'{name}: blocked by {op}; reads still return the old snapshot')
            success('INSERT INTO orders VALUES (11)', 1)
            assert data('orders') == [(10,), (11,)]
            assert operation_states(op) == [('pending', None)]
            (directory / 'operation-id').write_text(op)
            print('Same-named root table accepted a write without releasing the nested barrier')
            return

        op = (directory / 'operation-id').read_text()
        assert operation_states(op) == [('fenced', None)]
        retry = update(ORIGINAL, case['request_id'])
        assert retry.returncode != 0 and 'fenced' in retry.stderr, retry.stderr
        assert data(NATIVE) == data(PROJECTED) == [(20,)]
        success(f'INSERT INTO {NATIVE} VALUES (21)', 1)
        success(f'INSERT INTO {PROJECTED} VALUES (22)', 1)
        assert data(NATIVE) == data(PROJECTED) == [(20,), (21,), (22,)]
        assert data('orders') == [(10,), (11,)]
        assert query("SELECT COUNT(*) FROM system.write_operations WHERE state='pending'") == [(0,)]
        print(f'{op}: fenced; stale/retried write absent and both spellings accept new writes')


if __name__ == '__main__':
    main()
