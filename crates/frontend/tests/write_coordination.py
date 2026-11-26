"""Concurrent writes via one frontend. Only uniquely named test tables are touched.
uv run --no-project --with adbc-driver-flightsql --with pyarrow python \
  crates/frontend/tests/write_coordination.py
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import threading
import uuid

import adbc_driver_flightsql.dbapi as db

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--flight', default='grpc://127.0.0.1:50060')
args = parser.parse_args()
name = 'lanes_' + uuid.uuid4().hex[:12]
other = name + '_other'


def update(sql, prepared=True, barrier=None):
    with db.connect(args.flight, autocommit=True) as conn:
        with conn.cursor() as cursor:
            # Preparation validates without holding a write lane. Execution must
            # replan after acquiring it, even if every statement was prepared first.
            if prepared:
                cursor.adbc_prepare(sql)
            if barrier is not None:
                barrier.wait(timeout=60)
            if prepared:
                return cursor.adbc_statement.execute_update()
            cursor.adbc_statement.set_sql_query(sql)
            return cursor.adbc_statement.execute_update()


def query(sql):
    with db.connect(args.flight, autocommit=True) as conn:
        with conn.cursor() as cursor:
            cursor.execute(sql)
            return cursor.fetch_arrow_table().to_pylist()


def wave(statements):
    barrier = threading.Barrier(len(statements))
    with ThreadPoolExecutor(max_workers=len(statements)) as pool:
        tasks = [pool.submit(update, sql, prepared, barrier) for sql, prepared in statements]
        return [task.result(timeout=180) for task in tasks]


created = []
try:
    for table in (name, other):
        update(f'CREATE TABLE {table} (id BIGINT, body VARCHAR)')
        created.append(table)
    update(f"INSERT INTO {name} VALUES (0,'rust seed')")
    update(f'CREATE INDEX body_fts ON {name} USING INVERTED (body)')
    # Different spellings of the same destination must use the very same lane.
    spellings = [name, f'"{name}"', f'__erica_root.__root.{name}']
    statements = [(f"INSERT INTO {spellings[i % 3]} VALUES ({i},'rust record')", i % 2 == 0) for i in range(1, 9)]
    statements += [(f"CALL optimize_fts_index('{spellings[i % 3]}','body_fts')", True) for i in range(3)]
    statements += [(f'DELETE FROM __erica_root.__root.{name} WHERE id=0', False),
                   (f"INSERT INTO {other} VALUES (100,'independent')", True)]
    results = wave(statements)
    assert results[:8] == [1] * 8, results
    assert results[8:11] == [0] * 3, results
    assert results[11:] == [1, 1], results
    assert query(f'SELECT id FROM {name} ORDER BY id') == [{'id': i} for i in range(1, 9)]
    assert query(f"SELECT id FROM fts_search('{name}','body','rust') ORDER BY id") == [{'id': i} for i in range(1, 9)]
    assert query(f'SELECT id FROM {other}') == [{'id': 100}]
    # A frontend planning rejection creates no remote operation/barrier.
    # Executor-side failures are deliberately NOT assumed safe to unlock.
    try:
        update(f'CREATE INDEX bad ON {name} USING INVERTED (id)')
    except Exception:
        pass
    else:
        raise AssertionError('non-text index should fail before submission')
    update(f"INSERT INTO {name} VALUES (9,'rust final')")
    results = wave([(f'DELETE FROM {spellings[i % 3]} WHERE id={i}', i % 2 == 0) for i in range(1, 10)])
    assert results == [1] * 9, results
    assert query(f'SELECT COUNT(*) AS n FROM {name}') == [{'n': 0}]
    print(json.dumps({'result': 'PASS', 'concurrent_operations': len(statements) + 9,
                      'verified': ['no commit conflicts', 'fresh prepared plans', 'no duplicate inserts',
                                   'no lost deletes', 'planning rejection releases lane', 'qualified aliases']}))
finally:
    for table in reversed(created):
        update(f'DROP TABLE {table}')
