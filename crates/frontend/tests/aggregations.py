#!/usr/bin/env python3
"""Bounded main/live aggregation regression; UUID fixtures and Python/Decimal oracles.

Requires explicit invocation. No restart, embedding API calls, or cleanup of
pre-existing tables. DROP unregisters fixtures; physical GC is separate.
"""
import argparse
from collections import defaultdict
from decimal import Decimal
import hashlib
import json
import math
from pathlib import Path
import time
import urllib.request
import uuid

import adbc_driver_flightsql.dbapi as db

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--flight', default='grpc://127.0.0.1:50060')
parser.add_argument('--scheduler', default='http://127.0.0.1:51050')
parser.add_argument('--evidence', type=Path, required=True)
parser.add_argument('--executor-log', type=Path, action='append', required=True)
args = parser.parse_args()
args.evidence.mkdir(parents=True, exist_ok=True)
name = 'aggregation_' + uuid.uuid4().hex[:12]
fact, dim = name + '_fact', name + '_dim'
checks = []
rows = []


def save(file, value):
    (args.evidence / file).write_text(json.dumps(value, indent=2, default=str))


def jobs():
    with urllib.request.urlopen(args.scheduler + '/api/jobs', timeout=15) as response:
        return json.load(response)


def make_row(i):
    return (i, None if i % 13 == 0 else 'R' + str(i % 4), i % 5,
            None if i % 11 == 0 else (i * 17) % 101 - 50,
            None if i % 17 == 0 else Decimal((i * 137) % 100000) / 100,
            None if i % 19 == 0 else i % 2 == 0)


def sql_value(value):
    if value is None:
        return 'NULL'
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    if isinstance(value, bool):
        return 'TRUE' if value else 'FALSE'
    return str(value)


def grouped(data, key):
    groups = defaultdict(list)
    for row in data:
        groups[key(row)].append(row)
    return groups


def stats(data):
    values = [r[3] for r in data if r[3] is not None]
    return (len(data), len(values), sum(values) if values else None,
            min(values) if values else None, max(values) if values else None,
            sum(values) / len(values) if values else None)


def compare(actual, expected):
    assert len(actual) == len(expected), (actual, expected)
    for arow, erow in zip(actual, expected):
        assert len(arow) == len(erow), (arow, erow)
        for actual_value, expected_value in zip(arow, erow):
            if isinstance(expected_value, float):
                assert actual_value is not None and math.isclose(
                    float(actual_value), expected_value, rel_tol=1e-10, abs_tol=1e-10), (arow, erow)
            else:
                assert actual_value == expected_value, (arow, erow)


with db.connect(args.flight, autocommit=True) as connection:
    def query(sql):
        with connection.cursor() as cursor:
            cursor.execute(sql)
            table = cursor.fetch_arrow_table()
            return [tuple(r.values()) for r in table.to_pylist()], str(table.schema)

    def update(sql):
        with connection.cursor() as cursor:
            cursor.adbc_prepare(sql)
            count = cursor.adbc_statement.execute_update()
        with (args.evidence / 'updates.jsonl').open('a') as out:
            out.write(json.dumps({'sql': sql, 'affected_rows': count}) + '\n')
        return count

    def check(title, sql, expected):
        previous = {j['job_id'] for j in jobs()}
        record = {'check': title, 'sql': sql, 'expected': expected}
        checks.append(record)
        try:
            actual, schema = query(sql)
            record.update(actual=actual, schema=schema)
            compare(actual, expected)
            submitted = [j for j in jobs() if j['job_id'] not in previous]
            assert submitted and all(j['status'].startswith('Completed') for j in submitted), submitted
            record.update(passed=True, jobs=submitted)
            print('PASS:', title, flush=True)
        except Exception as error:
            record.update(passed=False, error=str(error))
            raise
        finally:
            save('checks.json', checks)

    baseline, _ = query('SELECT * FROM erica.system.tables ORDER BY table_schema,table_name')
    save('tables-before.json', baseline)
    save('fixture.json', {'fact': fact, 'dimension': dim, 'initial_rows': 12000})
    try:
        update(f'CREATE TABLE {fact} (id BIGINT, region VARCHAR, dept BIGINT, value BIGINT, amount DECIMAL(18,2), active BOOLEAN)')
        update(f'CREATE TABLE {dim} (id BIGINT, label VARCHAR)')
        update(f"INSERT INTO {dim} VALUES " + ','.join(f"({i},'D{i}')" for i in range(5)))
        for start in range(0, 12000, 1000):
            batch = [make_row(i) for i in range(start, start + 1000)]
            assert update(f'INSERT INTO {fact} VALUES ' + ','.join(
                '(' + ','.join(map(sql_value, row)) + ')' for row in batch)) == len(batch)
            rows.extend(batch)
        save('oracle.json', {'rows': len(rows), 'sha256': hashlib.sha256(
            json.dumps(rows, default=str).encode()).hexdigest(), 'generator': 'make_row in aggregations.py'})
        aggregate = 'COUNT(*),COUNT(value),SUM(value),MIN(value),MAX(value),AVG(value)'
        check('global count/sum/min/max/avg', f'SELECT {aggregate} FROM {fact}', [stats(rows)])
        regions = grouped(rows, lambda r: r[1])
        region_order = sorted(regions, key=lambda r: (r is not None, r or ''))
        check('nullable GROUP BY', f'SELECT region,{aggregate} FROM {fact} GROUP BY region ORDER BY region NULLS FIRST',
              [(r,) + stats(regions[r]) for r in region_order])
        multi = grouped(rows, lambda r: (r[1], r[2]))
        keys = sorted(multi, key=lambda k: (k[0] is not None, k[0] or '', k[1]))
        check('multiple grouping keys', f'SELECT region,dept,COUNT(*),SUM(value) FROM {fact} GROUP BY region,dept ORDER BY region NULLS FIRST,dept',
              [(r, d, len(multi[(r, d)]), stats(multi[(r, d)])[2]) for r, d in keys])
        filtered = [r for r in rows if r[0] % 3 == 0 and r[3] is not None]
        groups = grouped(filtered, lambda r: r[2])
        check('WHERE before grouping', f'SELECT dept,COUNT(*),SUM(value) FROM {fact} WHERE id%3=0 AND value IS NOT NULL GROUP BY dept ORDER BY dept',
              [(d, len(groups[d]), stats(groups[d])[2]) for d in sorted(groups)])
        departments = grouped(rows, lambda r: r[2])
        check('HAVING grouped sum', f'SELECT dept,COUNT(*),SUM(value) FROM {fact} GROUP BY dept HAVING SUM(value)>0 ORDER BY dept',
              [(d, len(v), stats(v)[2]) for d, v in sorted(departments.items()) if stats(v)[2] > 0])
        check('HAVING excludes all', f'SELECT dept,COUNT(*) FROM {fact} GROUP BY dept HAVING COUNT(*)>12000', [])
        check('COUNT DISTINCT ignores NULL', f'SELECT COUNT(DISTINCT region),COUNT(DISTINCT value),SUM(DISTINCT value) FROM {fact}',
              [(len({r[1] for r in rows if r[1] is not None}), len({r[3] for r in rows if r[3] is not None}), sum({r[3] for r in rows if r[3] is not None}))])
        check('grouped distinct', f'SELECT dept,COUNT(DISTINCT region),COUNT(DISTINCT value) FROM {fact} GROUP BY dept ORDER BY dept',
              [(d, len({r[1] for r in v if r[1] is not None}), len({r[3] for r in v if r[3] is not None})) for d, v in sorted(departments.items())])
        check('aggregate FILTER', f'SELECT COUNT(*) FILTER(WHERE active),SUM(value) FILTER(WHERE value>0),COUNT(*) FILTER(WHERE region IS NULL) FROM {fact}',
              [(sum(r[5] is True for r in rows), sum(r[3] for r in rows if r[3] is not None and r[3] > 0), sum(r[1] is None for r in rows))])
        check('conditional CASE sum', f'SELECT SUM(CASE WHEN active THEN 1 ELSE 0 END),SUM(COALESCE(value,0)) FROM {fact}',
              [(sum(r[5] is True for r in rows), sum(r[3] or 0 for r in rows))])
        check('empty input aggregate NULL semantics', f'SELECT {aggregate} FROM {fact} WHERE id<0', [(0, 0, None, None, None, None)])
        check('empty input grouped result', f'SELECT dept,COUNT(*) FROM {fact} WHERE id<0 GROUP BY dept', [])
        nulls = [r for r in rows if r[3] is None]
        check('all NULL aggregate', f'SELECT {aggregate} FROM {fact} WHERE value IS NULL', [stats(nulls)])
        amounts = [r[4] for r in rows if r[4] is not None]
        check('decimal sum is exact', f'SELECT COUNT(amount),SUM(amount),MIN(amount),MAX(amount) FROM {fact}',
              [(len(amounts), sum(amounts), min(amounts), max(amounts))])
        check('decimal grouped sum', f'SELECT dept,SUM(amount) FROM {fact} GROUP BY dept ORDER BY dept',
              [(d, sum(r[4] for r in v if r[4] is not None)) for d, v in sorted(departments.items())])
        values = [r[3] for r in rows if r[3] is not None]
        mean = sum(values) / len(values)
        squared = sum((v - mean) ** 2 for v in values)
        check('variance and standard deviation', f'SELECT VAR_POP(value),VAR_SAMP(value),STDDEV_POP(value),STDDEV_SAMP(value) FROM {fact}',
              [(squared / len(values), squared / (len(values)-1), math.sqrt(squared / len(values)), math.sqrt(squared / (len(values)-1)))])
        ordered = sorted([(d, stats(v)[2]) for d, v in departments.items()], key=lambda r: (-r[1], r[0]))
        check('aggregate ORDER LIMIT OFFSET', f'SELECT dept,SUM(value) AS total FROM {fact} GROUP BY dept ORDER BY total DESC,dept LIMIT 2 OFFSET 1', ordered[1:3])
        check('join followed by GROUP BY', f'SELECT d.label,COUNT(*),SUM(f.value) FROM {fact} f JOIN {dim} d ON f.dept=d.id GROUP BY d.label ORDER BY d.label',
              [('D'+str(d), len(v), stats(v)[2]) for d, v in sorted(departments.items())])
        check('aggregate subquery then regroup', f'SELECT COUNT(*),SUM(n),SUM(total) FROM (SELECT dept,COUNT(*) n,SUM(value) total FROM {fact} GROUP BY dept) g',
              [(5, len(rows), stats(rows)[2])])
        check('GROUPING SETS detail and grand total', f'SELECT dept,GROUPING(dept),COUNT(*),SUM(value) FROM {fact} GROUP BY GROUPING SETS ((dept),()) ORDER BY GROUPING(dept),dept',
              [(d, 0, len(v), stats(v)[2]) for d, v in sorted(departments.items())] + [(None, 1, len(rows), stats(rows)[2])])
        rollup = [(r, d, 0, len(multi[(r,d)])) for r,d in keys]
        rollup += [(r, None, 1, len(regions[r])) for r in region_order]
        rollup += [(None, None, 3, len(rows))]
        rollup.sort(key=lambda r: (r[2], r[0] is not None, r[0] or '', r[1] if r[1] is not None else -1))
        check('ROLLUP including real NULL vs subtotal', f'SELECT region,dept,GROUPING(region,dept),COUNT(*) FROM {fact} GROUP BY ROLLUP(region,dept) ORDER BY GROUPING(region,dept),region NULLS FIRST,dept NULLS FIRST', rollup)
        cube = rollup[:-1] + [(None, d, 2, len(v)) for d, v in sorted(departments.items())] + [rollup[-1]]
        cube.sort(key=lambda r: (r[2], r[0] is not None, r[0] or '', r[1] if r[1] is not None else -1))
        check('CUBE grouping combinations', f'SELECT region,dept,GROUPING(region,dept),COUNT(*) FROM {fact} GROUP BY CUBE(region,dept) ORDER BY GROUPING(region,dept),region NULLS FIRST,dept NULLS FIRST', cube)
        buckets = grouped(rows, lambda r: r[0] % 7)
        check('expression GROUP BY', f'SELECT id%7 AS bucket,COUNT(*),SUM(value) FROM {fact} GROUP BY id%7 ORDER BY bucket',
              [(k, len(v), stats(v)[2]) for k, v in sorted(buckets.items())])
        explain, _ = query(f'EXPLAIN SELECT region,COUNT(*),SUM(value) FROM {fact} GROUP BY region')
        save('explain.json', explain)
        removed = [r for r in rows if r[0] % 7 == 0]
        assert update(f'DELETE FROM {fact} WHERE id%7=0') == len(removed)
        rows = [r for r in rows if r[0] % 7 != 0]
        check('aggregate after DELETE', f'SELECT {aggregate} FROM {fact}', [stats(rows)])
        batch = [make_row(i) for i in range(12000, 12250)]
        assert update(f'INSERT INTO {fact} VALUES ' + ','.join('(' + ','.join(map(sql_value, row)) + ')' for row in batch)) == 250
        rows += batch
        groups = grouped(rows, lambda r: r[2])
        check('group totals after DELETE and append', f'SELECT dept,COUNT(*),SUM(amount) FROM {fact} GROUP BY dept ORDER BY dept',
              [(d, len(v), sum(r[4] for r in v if r[4] is not None)) for d, v in sorted(groups.items())])
        check('post-mutation distinct', f'SELECT COUNT(DISTINCT id),COUNT(*),SUM(value) FROM {fact}',
              [(len({r[0] for r in rows}), len(rows), stats(rows)[2])])
    finally:
        # Only exact UUID fixture names can be removed by this test.
        update(f'DROP TABLE IF EXISTS {fact}')
        update(f'DROP TABLE IF EXISTS {dim}')
        restored, _ = query('SELECT * FROM erica.system.tables ORDER BY table_schema,table_name')
        save('tables-after.json', restored)
        assert restored == baseline, 'Pre-existing registered catalog changed'
        pending, _ = query("SELECT COUNT(*) FROM erica.system.write_operations WHERE state='pending'")
        assert pending == [(0,)], pending

records = []
for attempt in range(20):
    records = []
    for path in args.executor_log:
        for line in path.read_text().splitlines():
            if 'LANCE_SCAN ' in line and fact in line:
                records.append(json.loads(line.split('LANCE_SCAN ', 1)[1]))
    if len({r['pid'] for r in records}) >= 2:
        break
    time.sleep(0.1)
save('worker-scans.json', records)
assert len({r['pid'] for r in records}) >= 2, 'Expected scans on two main executors'
save('summary.json', {'passed': True, 'checks': len(checks), 'initial_rows': 12000,
                     'final_fixture_rows': len(rows), 'worker_pids': sorted({r['pid'] for r in records}),
                     'fixtures_dropped': True, 'pending': 0})
print(f'PASS: {len(checks)} aggregation checks; two workers; fixtures dropped; zero pending')
