"""Two-phase live journal persistence check. Restart the frontend between phases.

uv run --no-project --with adbc-driver-flightsql --with pyarrow python \
  crates/frontend/tests/write_recovery.py before --table recovery_UNIQUE
# Restart frontend with the SAME --state-dir, then:
# ... write_recovery.py after --table recovery_UNIQUE

Uses only the supplied uniquely named table; never edits the journal.
Ambiguous commit recovery is fault-injected separately in journal_tests.rs.
"""
import argparse
import json
import re

import adbc_driver_flightsql.dbapi as db

p = argparse.ArgumentParser(description=__doc__)
p.add_argument('phase', choices=['before', 'after'])
p.add_argument('--table', required=True)
p.add_argument('--flight', default='grpc://127.0.0.1:50060')
a = p.parse_args()
assert re.fullmatch(r'recovery_[a-z0-9_]+', a.table), 'Use an isolated recovery_... name'
with db.connect(a.flight, autocommit=True) as conn:
    with conn.cursor() as cursor:
        def update(sql):
            cursor.adbc_prepare(sql)
            return cursor.adbc_statement.execute_update()

        def query(sql):
            cursor.execute(sql)
            return cursor.fetch_arrow_table().to_pylist()

        if a.phase == 'before':
            update(f'CREATE TABLE {a.table} (id BIGINT)')
            assert update(f'INSERT INTO {a.table} VALUES (41),(42)') == 2
            assert update(f'DELETE FROM {a.table} WHERE id=41') == 1
        assert query(f'SELECT id FROM {a.table}') == [{'id': 42}]
        operations = query(f"SELECT operation_id,state,read_version,affected_rows FROM erica.system.write_operations WHERE table_schema='public' AND table_name='{a.table}' ORDER BY read_version")
        assert len(operations) == 2, operations
        assert [(r['state'], r['affected_rows']) for r in operations] == [('committed', 2), ('committed', 1)], operations
        assert len({r['operation_id'] for r in operations}) == 2, operations
        if a.phase == 'after':
            update(f'DROP TABLE {a.table}')
        print(json.dumps({'phase': a.phase, 'table': a.table, 'operations': operations, 'result': 'PASS'}))
