"""Two-phase live journal persistence check. Restart the frontend between phases.

uv run --no-project --with adbc-driver-flightsql --with pyarrow python \
  crates/server/tests/write_recovery.py before --table recovery_UNIQUE
# Restart frontend with the SAME --state-dir, then:
# ... write_recovery.py after --table recovery_UNIQUE

Uses only the supplied uniquely named table; never edits the journal.
Ambiguous commit recovery is fault-injected separately in journal_tests.rs.
"""
import argparse
import json
from pathlib import Path
import re

import adbc_driver_flightsql.dbapi as db

p = argparse.ArgumentParser(description=__doc__)
p.add_argument('phase', choices=['before', 'after'])
p.add_argument('--table', required=True)
p.add_argument('--flight', default='grpc://127.0.0.1:50060')
p.add_argument('--evidence', type=Path, help='new receipt file in the disposable fixture; compare on restart')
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
        operations = query(f"SELECT operation_id,state,dataset_uri,read_version,affected_rows FROM system.write_operations WHERE table_schema='__root' AND table_name='{a.table}' ORDER BY dataset_uri,read_version,operation_id")
        # CREATE publishes the catalog manifest, not a version of the row dataset.
        catalog = [r for r in operations if r['dataset_uri'].endswith('/__manifest')]
        rows = [r for r in operations if not r['dataset_uri'].endswith('/__manifest')]
        assert [(r['state'], r['affected_rows']) for r in catalog] == [('committed', 0)], operations
        assert [(r['state'], r['affected_rows']) for r in rows] == [('committed', 2), ('committed', 1)], operations
        assert rows[0]['dataset_uri'] == rows[1]['dataset_uri'] and rows[0]['read_version'] < rows[1]['read_version'], rows
        assert len({r['operation_id'] for r in operations}) == 3, operations
        if a.evidence is not None:
            if a.phase == 'before':
                with a.evidence.open('x') as out:
                    json.dump(operations, out)
            else:
                assert operations == json.loads(a.evidence.read_text()), 'Receipts changed after restart'
        if a.phase == 'after':
            update(f'DROP TABLE {a.table}')
        print(json.dumps({'phase': a.phase, 'table': a.table, 'operations': operations, 'result': 'PASS'}))
