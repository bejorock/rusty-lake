#!/usr/bin/env python3
"""Bounded multi-table live regression. Isolated catalog only; no paid API calls.
Phases preserve fixtures across offline cleanup/frontend restart. Exact SQL/results
are captured in --evidence, with independent Python row oracles.
"""
import argparse
import concurrent.futures
import hashlib
import json
import os
from pathlib import Path
import subprocess
import threading

p = argparse.ArgumentParser()
p.add_argument('phase', choices=['before', 'after', 'cleanup'])
p.add_argument('--evidence', type=Path, required=True)
a = p.parse_args()
a.evidence.mkdir(parents=True, exist_ok=True)
client = Path(__file__).resolve().parents[3] / 'target/debug/client-cli'
env = {k: v for k, v in os.environ.items() if k != 'ERICA_REQUEST_ID'}
trace, lock = [], threading.Lock()
checks = []

def call(sql, update=False, fails=False):
    r = subprocess.run([str(client), *(['--update'] if update else []), sql],
                       env=env, capture_output=True, text=True, timeout=180)
    with lock:
        trace.append({'sql': sql, 'update': update, 'expected_failure': fails,
                      'exit': r.returncode, 'stdout': r.stdout, 'stderr': r.stderr})
    assert (r.returncode != 0) if fails else r.returncode == 0, (sql, r.stdout, r.stderr)
    return r.stdout

def cells(sql):
    return [[v.strip() for v in line.strip().strip('|').split('|')]
            for line in call(sql).splitlines() if line.strip().startswith('|')][1:]

def check(name, sql, expected):
    expected = [[str(v) if v is not None else '' for v in row] for row in expected]
    actual = cells(sql)
    assert actual == expected, (name, actual[:30], expected[:30])
    checks.append(name)
    return actual

def insert(table, values, batch=400):
    for start in range(0, len(values), batch):
        call(f'INSERT INTO {table} VALUES '+','.join(values[start:start+batch]), True)

def orders():
    return [(i, i % 200, (i*17) % 1000, 'open' if i % 3 else 'closed')
            for i in range(6000) if i % 11 and not (i % 200 == 7 and i < 1000)]

def events():
    return [(i, i % 200, i % 10) for i in range(4000) if i % 7]

def expected_checks():
    rows = orders()
    check('orders row oracle', 'SELECT id,customer_id,amount,status FROM analytics.orders ORDER BY id', rows)
    check('orders sum/count', 'SELECT COUNT(*),SUM(amount),MIN(id),MAX(id) FROM analytics.orders',
          [[len(rows), sum(r[2] for r in rows), min(r[0] for r in rows), max(r[0] for r in rows)]])
    groups = [[region, sum(1 for r in rows if r[1] % 4 == region),
               sum(r[2] for r in rows if r[1] % 4 == region)] for region in range(4)]
    check('join/group independent oracle', 'SELECT c.region,COUNT(*),SUM(o.amount) FROM analytics.orders o JOIN customers c ON o.customer_id=c.id GROUP BY c.region ORDER BY c.region', groups)
    erows = events()
    check('events row oracle', 'SELECT id,customer_id,kind FROM analytics.events ORDER BY id', erows)
    check('customer semi join', 'SELECT COUNT(*) FROM customers c WHERE EXISTS (SELECT 1 FROM analytics.orders o WHERE o.customer_id=c.id)', [[len({r[1] for r in rows})]])
    check('cross-table correlated counts', 'SELECT COUNT(*) FROM analytics.events e WHERE e.customer_id IN (SELECT id FROM customers WHERE region=2)', [[sum(1 for r in erows if r[1] % 4 == 2)]])
    check('NULL semantics', 'SELECT COUNT(*),COUNT(note) FROM customers', [[200, 200-((199//9)+1)]])
    check('empty aggregate', 'SELECT COUNT(*),SUM(amount) FROM analytics.orders WHERE id<0', [[0,None]])
    check('join limit/offset', 'SELECT o.id,c.region FROM analytics.orders o JOIN customers c ON c.id=o.customer_id ORDER BY o.id LIMIT 7 OFFSET 13', [[r[0],r[1]%4] for r in rows[13:20]])
    # Exactly one-dimensional rank order in full 2-D vectors; all IVF partitions
    # are probed, so the known answer must equal the exact result for this fixture.
    vector_ids = [i for i in range(160) if i % 13]
    exact = [[i] for i in vector_ids[:8]]
    check('exact vector oracle', "SELECT id FROM vector_search('vectors','v',[0,1],8,'l2') ORDER BY _distance,id", exact)
    check('ANN all-probes oracle', "SELECT id FROM vector_search_ann('vectors','v',[0,1],8,'l2',2) ORDER BY _distance,id", exact)
    # New SQL-bounded relation syntax, with filtering BEFORE native top-k.
    subset = [[i] for i in vector_ids if i >= 40][:5]
    check('ANN SQL-bounded filtered oracle', "SELECT id FROM vector_search_ann('vectors','v',[0,1],'l2',2) WHERE id>=40 ORDER BY _distance LIMIT 5", subset)
    live_docs = [i for i in range(1200) if i % 17]
    rust = [[i] for i in live_docs if i % 2 == 0]
    check('FTS keyword oracle', "SELECT id FROM fts_search('documents','body','rust') ORDER BY id", rust)
    check('FTS SQL composition', "SELECT COUNT(*) FROM fts_search('documents','body','rust') d JOIN customers c ON d.customer_id=c.id WHERE c.region=2", [[sum(1 for r in rust if (r[0]%200)%4 == 2)]])
    check('zero pending writes', "SELECT COUNT(*) FROM system.write_operations WHERE state='pending'", [[0]])
    return hashlib.sha256(json.dumps({'orders':rows,'events':erows,'rust':rust,'vectors':vector_ids}).encode()).hexdigest()

try:
    if a.phase == 'before':
        # analytics.orders is relative to the root. Legacy CREATE SCHEMA would
        # create erica.analytics instead, which is a different namespace.
        call('CREATE NAMESPACE analytics', True)
        for sql in [
            'CREATE TABLE customers (id BIGINT,region BIGINT,note VARCHAR)',
            'CREATE TABLE analytics.orders (id BIGINT,customer_id BIGINT,amount BIGINT,status VARCHAR)',
            'CREATE TABLE analytics.events (id BIGINT,customer_id BIGINT,kind BIGINT)',
            'CREATE TABLE documents (id BIGINT,customer_id BIGINT,body VARCHAR)',
            'CREATE TABLE vectors (id BIGINT,v REAL[2],body VARCHAR)']:
            call(sql, True)
        insert('customers', [f"({i},{i%4},"+('NULL)' if i%9==0 else f"'customer {i}')") for i in range(200)])
        insert('analytics.orders', [f"({i},{i%200},{(i*17)%1000},'{('open' if i%3 else 'closed')}')" for i in range(6000)])
        insert('analytics.events', [f'({i},{i%200},{i%10})' for i in range(4000)])
        insert('documents', [f"({i},{i%200},'{('rust engine' if i%2==0 else 'lance database')}')" for i in range(1000)], 200)
        insert('vectors', [f"({i},[{i},1],'vector {i}')" for i in range(128)], 32)
        check('initial order count', 'SELECT COUNT(*),SUM(amount) FROM analytics.orders', [[6000,sum((i*17)%1000 for i in range(6000))]])
        call('CREATE INDEX text_idx ON documents USING INVERTED(body)', True)
        call("CREATE INDEX vector_idx ON vectors USING IVF_FLAT(v) WITH (num_partitions=2, metric='l2')", True)
        # Append after indexing: exact FTS/vector results must include uncovered rows.
        insert('documents', [f"({i},{i%200},'{('rust engine' if i%2==0 else 'lance database')}')" for i in range(1000,1200)])
        insert('vectors', [f"({i},[{i},1],'vector {i}')" for i in range(128,160)])
        check('FTS append visible', "SELECT COUNT(*) FROM fts_search('documents','body','rust')", [[600]])
        check('vector uncovered coverage', "SELECT indexed_rows,unindexed_rows FROM vector_indexes('vectors')", [[128,32]])
        check('vector appended candidate', "SELECT id FROM vector_search_ann('vectors','v',[159,1],1,'l2',2)", [[159]])
        # Concurrent operations on four separate destinations, followed by exact oracles.
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            futures = [pool.submit(call, sql, True) for sql in [
                'DELETE FROM analytics.orders WHERE id%11=0',
                'DELETE FROM analytics.events WHERE id%7=0',
                'DELETE FROM documents WHERE id%17=0',
                'DELETE FROM vectors WHERE id%13=0']]
            for f in futures: f.result()
        call('DELETE FROM analytics.orders WHERE customer_id=7 AND id<1000', True)
        call('DELETE FROM analytics.orders WHERE id<0', True)  # no-match, replayable count zero
        call("CALL optimize_fts_index('documents','text_idx')", True)
        call("CALL optimize_vector_index('vectors','vector_idx')", True)
        call("CALL optimize_vector_index('vectors','vector_idx')", True)  # no-op
        check('all vector rows now indexed', "SELECT indexed_rows,unindexed_rows FROM vector_indexes('vectors')", [[len([i for i in range(160) if i%13]),0]])
        digest = expected_checks()
        # Both layout operations must preserve the entire independent row oracle.
        call("CALL compact_table('analytics.orders',1000)", True)
        call("CALL compact_table('analytics.events',700)", True)
        call("CALL rewrite_table('analytics.orders','amount',800)", True)
        call("CALL rewrite_table('analytics.events','id',600)", True)
        assert expected_checks() == digest
        call("CALL rewrite_table('documents','id')", True, True)
        call("CALL compact_table('vectors')", True, True)
        call("CALL rewrite_table('customers','missing')", True, True)
        assert expected_checks() == digest
        (a.evidence/'expected.json').write_text(json.dumps({'digest':digest,'tables':5,'initial_rows':11328,'final_rows':len(orders())+len(events())+200+len([i for i in range(1200) if i%17])+len([i for i in range(160) if i%13])},indent=2))
    elif a.phase == 'after':
        assert expected_checks() == json.loads((a.evidence/'expected.json').read_text())['digest']
        # Cross-table mutation after offline cleanup and restart.
        call("CREATE TABLE analytics.copy (id BIGINT,amount BIGINT)",True)
        call('INSERT INTO analytics.copy SELECT id,amount FROM analytics.orders WHERE status=\'open\'',True)
        subset=[r for r in orders() if r[3]=='open']
        check('INSERT SELECT after cleanup', 'SELECT COUNT(*),SUM(amount) FROM analytics.copy', [[len(subset),sum(r[2] for r in subset)]])
        call('DELETE FROM analytics.copy WHERE id%2=0',True)
        subset=[r for r in subset if r[0]%2]
        call("CALL compact_table('analytics.copy',500)",True)
        check('post-restart mutation and compaction', 'SELECT id,amount FROM analytics.copy ORDER BY id', [[r[0],r[2]] for r in subset])
        call('DROP TABLE analytics.copy',True)
        assert expected_checks() == json.loads((a.evidence/'expected.json').read_text())['digest']
    else:
        for table in ['analytics.orders','analytics.events','documents','vectors','customers']:
            call(f'DROP TABLE {table}',True)
        call('DROP NAMESPACE analytics',True)
        check('no fixture tables', 'SELECT COUNT(*) FROM system.tables', [[0]])
        check('no pending final', "SELECT COUNT(*) FROM system.write_operations WHERE state='pending'", [[0]])
    (a.evidence/f'{a.phase}-checks.json').write_text(json.dumps({'passed':True,'checks':checks},indent=2))
    print(json.dumps({'phase':a.phase,'passed':True,'checks':len(checks),'commands':len(trace)}))
finally:
    (a.evidence/f'{a.phase}-trace.json').write_text(json.dumps(trace,indent=2))
