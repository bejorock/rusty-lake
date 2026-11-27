#!/usr/bin/env python3
"""Live ordinary-join regression using only uniquely named temporary tables.

No embedding calls. Preserves pre-existing tables; drops only its own fixtures.
"""
import argparse
import json
from pathlib import Path
import uuid
import urllib.request

import adbc_driver_flightsql.dbapi as db

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--flight', default='grpc://127.0.0.1:50060')
parser.add_argument('--scheduler', default='http://127.0.0.1:51050')
parser.add_argument('--evidence', type=Path, required=True)
args = parser.parse_args()
args.evidence.mkdir(parents=True, exist_ok=True)
name = 'join_' + uuid.uuid4().hex[:12]
left, right = name + '_left', name + '_right'
checks = []


def jobs():
    with urllib.request.urlopen(args.scheduler + '/api/jobs', timeout=10) as response:
        return json.load(response)


with db.connect(args.flight, autocommit=True) as connection:
    def query(sql):
        with connection.cursor() as cursor:
            cursor.execute(sql)
            return cursor.fetch_arrow_table().to_pylist()

    def update(sql):
        with connection.cursor() as cursor:
            cursor.adbc_prepare(sql)
            return cursor.adbc_statement.execute_update()

    def check(title, sql, expected):
        previous = {j['job_id'] for j in jobs()}
        actual = query(sql)
        assert actual == expected, (title, actual, expected)
        submitted = [j for j in jobs() if j['job_id'] not in previous]
        assert submitted and all(j['status'].startswith('Completed') for j in submitted), submitted
        checks.append({'check': title, 'sql': sql, 'rows': actual, 'jobs': submitted})
        (args.evidence / 'join-checks.json').write_text(json.dumps(checks, indent=2))

    try:
        update(f'CREATE TABLE {left} (id BIGINT, department_id BIGINT)')
        update(f'CREATE TABLE {right} (id BIGINT, label VARCHAR)')
        update(f'INSERT INTO {left} VALUES (1,10),(2,20),(3,20),(4,NULL),(5,99)')
        update(f"INSERT INTO {right} VALUES (10,'A'),(20,'B'),(20,'B2'),(30,'C'),(NULL,'N')")
        pairs = [{'id': 1, 'label': 'A'}, {'id': 2, 'label': 'B'},
                 {'id': 2, 'label': 'B2'}, {'id': 3, 'label': 'B'}, {'id': 3, 'label': 'B2'}]
        check('inner_duplicate_keys',
              f'SELECT l.id,r.label FROM {left} l JOIN {right} r ON l.department_id=r.id ORDER BY l.id,r.label', pairs)
        check('left_unmatched_and_null',
              f'SELECT l.id,r.label FROM {left} l LEFT JOIN {right} r ON l.department_id=r.id ORDER BY l.id,r.label',
              pairs + [{'id': 4, 'label': None}, {'id': 5, 'label': None}])
        check('right_unmatched_and_null',
              f'SELECT l.id,r.label FROM {left} l RIGHT JOIN {right} r ON l.department_id=r.id ORDER BY l.id NULLS LAST,r.label',
              pairs + [{'id': None, 'label': 'C'}, {'id': None, 'label': 'N'}])
        check('full_outer',
              f'SELECT l.id,r.label FROM {left} l FULL OUTER JOIN {right} r ON l.department_id=r.id ORDER BY l.id NULLS LAST,r.label NULLS LAST',
              pairs + [{'id': 4, 'label': None}, {'id': 5, 'label': None},
                       {'id': None, 'label': 'C'}, {'id': None, 'label': 'N'}])
        check('left_semi',
              f'SELECT l.id FROM {left} l LEFT SEMI JOIN {right} r ON l.department_id=r.id ORDER BY l.id',
              [{'id': 1}, {'id': 2}, {'id': 3}])
        check('left_anti',
              f'SELECT l.id FROM {left} l LEFT ANTI JOIN {right} r ON l.department_id=r.id ORDER BY l.id',
              [{'id': 4}, {'id': 5}])
        check('cross_join', f'SELECT count(*) AS n FROM {left} CROSS JOIN {right}', [{'n': 25}])
        check('self_join',
              f'SELECT a.id FROM {left} a JOIN {left} b ON a.id=b.id ORDER BY a.id',
              [{'id': n} for n in range(1, 6)])
        check('three_way_join',
              f'SELECT a.id,r.label FROM {left} a JOIN {right} r ON a.department_id=r.id JOIN {left} b ON b.id=a.id ORDER BY a.id,r.label', pairs)
        check('filter_and_group_after_join',
              f'SELECT l.department_id,count(*) AS n FROM {left} l JOIN {right} r ON l.department_id=r.id WHERE l.id>=2 GROUP BY l.department_id ORDER BY l.department_id',
              [{'department_id': 20, 'n': 4}])
        check('null_safe_join',
              f'SELECT l.id,r.label FROM {left} l JOIN {right} r ON l.department_id IS NOT DISTINCT FROM r.id ORDER BY l.id,r.label',
              pairs + [{'id': 4, 'label': 'N'}])
    finally:
        update(f'DROP TABLE IF EXISTS {left}')
        update(f'DROP TABLE IF EXISTS {right}')
print(f'PASS: {len(checks)} ordinary join cases, evidence {args.evidence}')
