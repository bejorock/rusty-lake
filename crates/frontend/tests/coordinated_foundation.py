#!/usr/bin/env python3
"""Isolated two-executor proof; explicit local root, no inference or cloud calls.

Run `before`, restart ONLY the frontend with the same root/state, run `after`.
Uses a fresh ADBC cursor per operation to avoid prepared-statement state leakage.
"""
import argparse
import json
import re
import struct
import time
from pathlib import Path
import urllib.request

import adbc_driver_flightsql.dbapi as db

p = argparse.ArgumentParser(description=__doc__)
p.add_argument('phase', choices=['before', 'after'])
p.add_argument('--flight', required=True)
p.add_argument('--scheduler', required=True)
p.add_argument('--executor-log', type=Path, action='append', required=True)
p.add_argument('--evidence', type=Path, required=True)
a = p.parse_args()
a.evidence.mkdir(parents=True, exist_ok=True)
assert len(a.executor_log) == 2
prefix = 'coord_foundation'
points, docs, labels, recovery = [prefix + s for s in ('_points', '_docs', '_labels', '_recovery')]
checks = []


def snapshot():
    with urllib.request.urlopen(a.scheduler + '/api/jobs', timeout=10) as r:
        return json.load(r)


def bits(value):
    return struct.pack('!f', value).hex()


with db.connect(a.flight, autocommit=True) as conn:
    def query(sql):
        with conn.cursor() as c:
            c.execute(sql)
            return c.fetch_arrow_table().to_pylist()

    def update(sql):
        with conn.cursor() as c:
            c.adbc_prepare(sql)
            return c.adbc_statement.execute_update()

    def checked(name, sql, expected):
        previous = {r['job_id'] for r in snapshot()}
        actual = query(sql)
        assert actual == expected, (name, actual, expected)
        jobs = [r for r in snapshot() if r['job_id'] not in previous]
        assert jobs and all(r['status'].startswith('Completed') for r in jobs), jobs
        checks.append({'name': name, 'sql': sql, 'rows': actual, 'jobs': jobs})
        (a.evidence / (a.phase + '-checks.json')).write_text(json.dumps(checks, indent=2))

    if a.phase == 'before':
        # The fixed prefix is safe only in the caller's newly created local catalog.
        assert query('SELECT table_name FROM erica.system.tables') == []
        try:
            for table, schema in [(points, 'id BIGINT, v REAL[2]'),
                                  (docs, 'id BIGINT, body VARCHAR'),
                                  (labels, 'id BIGINT, label VARCHAR')]:
                update(f'CREATE TABLE {table} ({schema})')
            for sql in [f'INSERT INTO {points} VALUES (1,[1,0]),(2,[2,0])',
                        f'INSERT INTO {points} VALUES (3,[3,0]),(4,NULL),(5,[4,0])',
                        f"INSERT INTO {docs} VALUES (1,'rust database database'),(2,'rust engine')",
                        f"INSERT INTO {docs} VALUES (3,'rust'),(4,'cooking ramen'),(5,NULL)",
                        f"INSERT INTO {labels} VALUES (1,'one'),(2,'two')",
                        f"INSERT INTO {labels} VALUES (3,'three'),(4,'four'),(5,'five')"]:
                update(sql)
            update(f"CREATE INDEX coord_vec ON {points} USING IVF_FLAT(v) WITH(num_partitions=2,metric='l2')")
            update(f'CREATE INDEX coord_fts ON {docs} USING INVERTED(body)')
            left = f"(SELECT id FROM vector_search_ann('{points}','v',[1,0],'l2',4) WHERE id>=1+1 ORDER BY _distance LIMIT 2)"
            right = f"(SELECT id FROM vector_search_ann('{points}','v',[4,0],'l2',4) WHERE id<=4 ORDER BY _distance LIMIT 3)"
            two = f'SELECT a.id AS aid,b.id AS bid FROM {left} a JOIN {right} b ON a.id=b.id ORDER BY a.id'
            checked('independent_ann_bounds', two, [{'aid': 2, 'bid': 2}, {'aid': 3, 'bid': 3}])
            fts = f"fts_search('{docs}','body','rust')"
            baseline = query(f'SELECT id,_score FROM {fts} ORDER BY id')
            scores = {r['id']: bits(r['_score']) for r in baseline}
            mixed = f'SELECT a.id,f._score,l.label FROM {left} a JOIN {fts} f ON a.id=f.id JOIN {labels} l ON l.id=f.id ORDER BY a.id'
            result = query(mixed)
            assert [(r['id'], bits(r['_score']), r['label']) for r in result] == [(2, scores[2], 'two'), (3, scores[3], 'three')], result
            checks.append({'name': 'ann_fts_ordinary_score_bits', 'sql': mixed, 'rows': result, 'baseline_score_bits': scores})
            checked('postfilter_after_bound', f'SELECT id FROM {left} a WHERE id>=3', [{'id': 3}])
            checked('outer_aggregate', f'SELECT count(*) AS n,sum(id) AS total FROM {left} a', [{'n': 2, 'total': 5}])
            union = f'SELECT id FROM ({left} UNION ALL {right}) u ORDER BY id'
            checked('independent_union_bounds', union, [{'id': 1}, {'id': 2}, {'id': 2}, {'id': 3}, {'id': 3}])
            exact = f"SELECT id FROM vector_search('{points}','v',[1,0]) WHERE id>=2 ORDER BY _distance LIMIT 2"
            checked('exact_native_fusion', exact, [{'id': 2}, {'id': 3}])
            checked('exact_full_relation_fallback', f"SELECT count(*) AS n FROM vector_search('{points}','v',[1,0]) WHERE id>=2", [{'n': 3}])
            invalid = f"SELECT a.id FROM vector_search_ann('{points}','v',[1,0],'l2',4) a JOIN {labels} l ON a.id=l.id ORDER BY a._distance LIMIT 2"
            previous = {r['job_id'] for r in snapshot()}
            try:
                query(invalid)
            except db.Error as e:
                assert 'ANN' in str(e) or 'bound' in str(e), str(e)
                checks.append({'name': 'outer_join_limit_not_inherited', 'error': str(e)})
            else:
                raise AssertionError('Unbounded ANN under join was accepted')
            assert {r['job_id'] for r in snapshot()} == previous
            # Regression: this exact shape formerly aborted a normal-stack
            # frontend during recursive DataFusion protobuf serialization.
            (a.evidence / 'explain-repro.sql').write_text('EXPLAIN ' + mixed + ';\n')
            for name, sql in [('two_ann_explain', two), ('mixed_join_explain', mixed)]:
                explained = query('EXPLAIN ' + sql)
                assert explained and any('physical_plan' in str(row) for row in explained), explained
                checks.append({'name': name, 'rows': explained})
            assert query('SELECT 1 AS healthy') == [{'healthy': 1}]
            update(f"INSERT INTO {points} VALUES (6,[1.5,0])")
            update(f'DELETE FROM {points} WHERE id=2')
            checked('append_delete_visible', f'SELECT id FROM {left} a ORDER BY id', [{'id': 3}, {'id': 6}])
            update(f'CALL optimize_vector_index(\'{points}\',\'coord_vec\')')
            checked('after_manual_optimization', f'SELECT id FROM {left} a ORDER BY id', [{'id': 3}, {'id': 6}])
        finally:
            for table in (points, docs, labels):
                update(f'DROP TABLE IF EXISTS {table}')
        update(f'CREATE TABLE {recovery} (id BIGINT)')
        assert update(f'INSERT INTO {recovery} VALUES (41),(42)') == 2
        assert update(f'DELETE FROM {recovery} WHERE id=41') == 1
        rows = query(f"SELECT operation_id,state,dataset_uri,read_version,affected_rows FROM erica.system.write_operations WHERE table_name='{recovery}' ORDER BY operation_id")
        assert rows and all(r['state'] == 'committed' for r in rows), rows
        (a.evidence / 'restart-before.json').write_text(json.dumps(rows, indent=2))
    else:
        rows = query(f"SELECT operation_id,state,dataset_uri,read_version,affected_rows FROM erica.system.write_operations WHERE table_name='{recovery}' ORDER BY operation_id")
        assert rows == json.loads((a.evidence / 'restart-before.json').read_text()), rows
        assert query(f'SELECT id FROM {recovery}') == [{'id': 42}]
        assert update(f'INSERT INTO {recovery} VALUES(43)') == 1
        assert query(f'SELECT id FROM {recovery} ORDER BY id') == [{'id': 42}, {'id': 43}]
        update(f'DROP TABLE {recovery}')
        assert query('SELECT table_name FROM erica.system.tables') == []
        pending = query("SELECT operation_id FROM erica.system.write_operations WHERE state='pending'")
        assert pending == [], pending
        checks.append({'name': 'frontend_restart_keeps_records_and_accepts_writes', 'records': rows})
    (a.evidence / (a.phase + '-checks.json')).write_text(json.dumps(checks, indent=2))
    print(f'PASS {a.phase}: {len(checks)} coordinated checks; evidence {a.evidence}')
