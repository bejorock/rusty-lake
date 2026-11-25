#!/usr/bin/env python3
"""Explicit live five-table complex-query regression with Python/Decimal oracles.

Creates UUID tables, drops only those fixtures. No API inference or restarts.
"""
import argparse
from collections import Counter, defaultdict
from decimal import Decimal
import hashlib
import json
import math
from pathlib import Path
import time
import urllib.request
import uuid

import adbc_driver_flightsql.dbapi as db

p = argparse.ArgumentParser(description=__doc__)
p.add_argument('--flight', default='grpc://127.0.0.1:50060')
p.add_argument('--scheduler', default='http://127.0.0.1:51050')
p.add_argument('--evidence', type=Path, required=True)
p.add_argument('--executor-log', type=Path, action='append', required=True)
a = p.parse_args()
a.evidence.mkdir(parents=True, exist_ok=True)
prefix = 'complex_' + uuid.uuid4().hex[:12]
C, O, L, P, R = [prefix + s for s in ('_customers', '_orders', '_lines', '_products', '_refunds')]
customers = [(i, 'R'+str(i % 4)) for i in range(240)]
products = [(i, 'K'+str(i % 3), 'rust database' if i % 3 != 0 else 'cooking food', [i, 0]) for i in range(36)]
orders = [(i, None if i % 37 == 0 else i % 200, 'cancel' if i % 7 == 0 else 'paid') for i in range(9000)]
lines = [(i*3+j, i, (i+j*7) % 36, 1+(i+j) % 4, Decimal(100+(i*13+j*17) % 5000)/100) for i in range(9000) for j in range(3)]
refunds = [(i*2+j, i, Decimal(100+j*25)/100) for i in range(9000) if i % 17 == 0 for j in range(1+(i % 2))]
checks = []


def save(name, data):
    (a.evidence / name).write_text(json.dumps(data, indent=2, default=str))


def jobs():
    with urllib.request.urlopen(a.scheduler+'/api/jobs', timeout=15) as r:
        return json.load(r)


def lit(v):
    if v is None:
        return 'NULL'
    if isinstance(v, str):
        return "'"+v.replace("'", "''")+"'"
    if isinstance(v, list):
        return '['+','.join(map(str, v))+']'
    return str(v)


def groups(data, key):
    out = defaultdict(list)
    for row in data:
        out[key(row)].append(row)
    return out


def matched():
    om = {o[0]: o for o in orders}
    cm = dict(customers)
    pm = {p[0]: p for p in products}
    # order_id, customer_id, region, product_id, category, quantity, revenue
    return [(o[0], o[1], cm[o[1]], l[2], pm[l[2]][1], l[3], l[3]*l[4])
            for l in lines if (o := om.get(l[1])) is not None and o[1] in cm and o[2]=='paid']


def compare(actual, expected):
    assert len(actual)==len(expected), (actual, expected)
    for x, y in zip(actual, expected):
        assert len(x)==len(y), (x, y)
        for v, w in zip(x, y):
            if isinstance(w, float):
                assert v is not None and math.isclose(float(v), w, rel_tol=1e-9, abs_tol=1e-9), (x, y)
            else:
                assert v==w, (x, y)


with db.connect(a.flight, autocommit=True) as conn:
    def query(sql):
        with conn.cursor() as c:
            c.execute(sql)
            table = c.fetch_arrow_table()
            return [tuple(r.values()) for r in table.to_pylist()], str(table.schema)

    def update(sql):
        with conn.cursor() as c:
            c.adbc_prepare(sql)
            n = c.adbc_statement.execute_update()
        with (a.evidence/'updates.jsonl').open('a') as f:
            f.write(json.dumps({'sql': sql, 'rows': n})+'\n')
        return n

    def insert(table, data):
        for start in range(0, len(data), 1000):
            batch = data[start:start+1000]
            assert update(f'INSERT INTO {table} VALUES '+','.join('('+','.join(map(lit,r))+')' for r in batch))==len(batch)

    def check(label, sql, expected):
        before = {j['job_id'] for j in jobs()}
        rec = {'check': label, 'sql': sql, 'expected': expected}
        checks.append(rec)
        try:
            actual, schema = query(sql)
            rec.update(actual=actual, schema=schema)
            compare(actual, expected)
            submitted = [j for j in jobs() if j['job_id'] not in before]
            assert submitted and all(j['status']=='Completed' for j in submitted), submitted
            rec.update(passed=True, jobs=submitted)
            print('PASS:', label, flush=True)
        except Exception as error:
            rec.update(passed=False, error=str(error))
            raise
        finally:
            save('checks.json', checks)

    baseline, _ = query('SELECT * FROM erica.system.tables ORDER BY table_schema,table_name')
    save('tables-before.json', baseline)
    save('fixture.json', {'tables': [C,O,L,P,R], 'counts': [len(x) for x in [customers,orders,lines,products,refunds]],
                          'oracle_sha256': hashlib.sha256(json.dumps([customers,orders,lines,products,refunds],default=str).encode()).hexdigest()})
    try:
        schemas = ['id BIGINT, region VARCHAR', 'id BIGINT, customer_id BIGINT, status VARCHAR',
                   'id BIGINT, order_id BIGINT, product_id BIGINT, qty BIGINT, price DECIMAL(18,2)',
                   'id BIGINT, category VARCHAR, body VARCHAR, v REAL[2]',
                   'id BIGINT, order_id BIGINT, amount DECIMAL(18,2)']
        for table, schema, data in zip([C,O,L,P,R], schemas, [customers,orders,lines,products,refunds]):
            update(f'CREATE TABLE {table} ({schema})')
            insert(table, data)
        join = f'{O} o JOIN {L} l ON o.id=l.order_id JOIN {C} c ON o.customer_id=c.id JOIN {P} p ON l.product_id=p.id'
        eligible = matched()
        gc = groups(eligible, lambda r: (r[2],r[4]))
        check('four-table join decimal grouped totals', f'SELECT c.region,p.category,COUNT(*),SUM(l.qty*l.price) FROM {join} WHERE o.status=\'paid\' GROUP BY c.region,p.category ORDER BY c.region,p.category',
              [(region,cat,len(v),sum(r[6] for r in v)) for (region,cat),v in sorted(gc.items())])
        sqlbase = f"SELECT c.region,p.category,l.qty*l.price AS revenue FROM {join} WHERE o.status='paid'"
        threshold = Decimal('40000')
        check('CTE joined HAVING', f'WITH detail AS ({sqlbase}) SELECT region,category,COUNT(*),SUM(revenue) FROM detail GROUP BY region,category HAVING SUM(revenue)>{threshold} ORDER BY region,category',
              [(r,k,len(v),sum(x[6] for x in v)) for (r,k),v in sorted(gc.items()) if sum(x[6] for x in v)>threshold])
        by_order = groups(lines, lambda r:r[1])
        totals = {i:sum(l[3]*l[4] for l in v) for i,v in by_order.items()}
        rf = groups(refunds, lambda r:r[1])
        rtot = {i:sum(r[2] for r in v) for i,v in rf.items()}
        paid = [o for o in orders if o[1] is not None and o[2]=='paid']
        paid_regions = groups(paid, lambda o:dict(customers)[o[1]])
        cte = f'WITH sales AS (SELECT order_id,SUM(qty*price) gross FROM {L} GROUP BY order_id), refunds AS (SELECT order_id,SUM(amount) refund FROM {R} GROUP BY order_id)'
        check('five-table preaggregate prevents refund fanout', cte+f" SELECT c.region,COUNT(*),SUM(s.gross-COALESCE(r.refund,0)) FROM {O} o JOIN sales s ON s.order_id=o.id JOIN {C} c ON c.id=o.customer_id LEFT JOIN refunds r ON r.order_id=o.id WHERE o.status='paid' GROUP BY c.region ORDER BY c.region",
              [(region,len(v),sum(totals[o[0]]-rtot.get(o[0],0) for o in v)) for region,v in sorted(paid_regions.items())])
        check('raw join fanout distinct counts', f'SELECT COUNT(*),COUNT(DISTINCT o.id),SUM(l.qty*l.price) FROM {O} o JOIN {L} l ON l.order_id=o.id JOIN {R} r ON r.order_id=o.id',
              [(sum(3*len(v) for v in rf.values()),len(rf),sum(totals[i]*len(v) for i,v in rf.items()))])
        check('correlated EXISTS aggregate', f'SELECT COUNT(*),SUM(id) FROM {O} o WHERE EXISTS(SELECT 1 FROM {R} r WHERE r.order_id=o.id)',
              [(len(rf),sum(rf))])
        missing = [o[0] for o in orders if o[0] not in rf]
        check('correlated NOT EXISTS', f'SELECT COUNT(*),SUM(id) FROM {O} o WHERE NOT EXISTS(SELECT 1 FROM {R} r WHERE r.order_id=o.id)', [(len(missing),sum(missing))])
        counts = Counter(o[1] for o in orders if o[1] is not None)
        check('LEFT join count star versus nullable count', f'SELECT c.region,COUNT(*),COUNT(o.id),COUNT(DISTINCT c.id) FROM {C} c LEFT JOIN {O} o ON c.id=o.customer_id GROUP BY c.region ORDER BY c.region',
              [(region,sum(max(1,counts[c[0]]) for c in cs),sum(counts[c[0]] for c in cs),len(cs)) for region,cs in sorted(groups(customers,lambda c:c[1]).items())])
        check('semi join then grouped aggregate', f'SELECT c.region,COUNT(*) FROM {C} c LEFT SEMI JOIN {O} o ON c.id=o.customer_id GROUP BY c.region ORDER BY c.region',
              [(region,sum(c[0] in counts for c in cs)) for region,cs in sorted(groups(customers,lambda c:c[1]).items())])
        check('anti join grouped aggregate', f'SELECT c.region,COUNT(*) FROM {C} c LEFT ANTI JOIN {O} o ON c.id=o.customer_id GROUP BY c.region ORDER BY c.region',
              [(region,sum(c[0] not in counts for c in cs)) for region,cs in sorted(groups(customers,lambda c:c[1]).items())])
        region_totals = {k:sum(r[6] for r in v) for k,v in groups(eligible,lambda r:r[2]).items()}
        check('nested aggregate derived-table average', f"SELECT COUNT(*),SUM(total),AVG(CAST(total AS DOUBLE)) FROM (SELECT c.region,SUM(l.qty*l.price) total FROM {join} WHERE o.status='paid' GROUP BY c.region) x",
              [(4,sum(region_totals.values()),sum(float(x) for x in region_totals.values())/4)])
        ranked = []
        for region in sorted(region_totals):
            candidates = sorted([(cat,sum(x[6] for x in v)) for (r,cat),v in gc.items() if r==region],key=lambda v:(-v[1],v[0]))
            ranked += [(region,cat,total,i+1) for i,(cat,total) in enumerate(candidates[:2])]
        check('grouped revenue window top two per region', f'WITH detail AS ({sqlbase}), totals AS (SELECT region,category,SUM(revenue) total FROM detail GROUP BY region,category), ranked AS (SELECT region,category,total,ROW_NUMBER() OVER(PARTITION BY region ORDER BY total DESC,category) rn FROM totals) SELECT * FROM ranked WHERE rn<=2 ORDER BY region,rn', ranked)
        running=[]
        for region in sorted(region_totals):
            total=Decimal(0)
            for (r,cat),v in sorted(gc.items()):
                if r==region:
                    subtotal=sum(x[6] for x in v);total+=subtotal;running.append((region,cat,subtotal,total))
        check('window cumulative sum over grouped decimals', f'WITH detail AS ({sqlbase}), totals AS (SELECT region,category,SUM(revenue) total FROM detail GROUP BY region,category) SELECT region,category,total,SUM(total) OVER(PARTITION BY region ORDER BY category ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) running FROM totals ORDER BY region,category',running)
        sets=[(r,k,0,len(v),sum(x[6] for x in v)) for (r,k),v in sorted(gc.items())]
        sets += [(r,None,1,len(v),sum(x[6] for x in v)) for r,v in sorted(groups(eligible,lambda x:x[2]).items())]
        sets += [(None,None,3,len(eligible),sum(x[6] for x in eligible))]
        check('four-table join ROLLUP', f"SELECT c.region,p.category,GROUPING(c.region,p.category),COUNT(*),SUM(l.qty*l.price) FROM {join} WHERE o.status='paid' GROUP BY ROLLUP(c.region,p.category) ORDER BY GROUPING(c.region,p.category),c.region,p.category",sets)
        unique = {(r[1],r[4]) for r in eligible}
        check('join multi-column DISTINCT then regroup', f"SELECT category,COUNT(*) FROM (SELECT DISTINCT o.customer_id,p.category FROM {join} WHERE o.status='paid') x GROUP BY category ORDER BY category",
              [(cat,sum(k==cat for _,k in unique)) for cat in ['K0','K1','K2']])
        check('UNION ALL independently grouped branches', f"WITH branches AS (SELECT 'sale' kind,order_id,qty*price amount FROM {L} UNION ALL SELECT 'refund',order_id,amount FROM {R}) SELECT kind,COUNT(*),SUM(amount) FROM branches GROUP BY kind ORDER BY kind",
              [('refund',len(refunds),sum(r[2] for r in refunds)),('sale',len(lines),sum(l[3]*l[4] for l in lines))])
        update(f'CREATE INDEX {prefix}_fts ON {P} USING INVERTED(body)')
        update(f"CREATE INDEX {prefix}_vec ON {P} USING IVF_FLAT(v) WITH(num_partitions=2,metric='l2')")
        fts=f"fts_search('{P}','body','rust')"
        ftsgroups=groups([r for r in eligible if r[3]%3!=0],lambda r:(r[2],r[4]))
        check('FTS relation joins ordinary tables then aggregates', f"SELECT c.region,p.category,COUNT(*),SUM(l.qty*l.price) FROM {O} o JOIN {L} l ON l.order_id=o.id JOIN {C} c ON c.id=o.customer_id JOIN {fts} p ON p.id=l.product_id WHERE o.status='paid' GROUP BY c.region,p.category ORDER BY c.region,p.category",
              [(r,k,len(v),sum(x[6] for x in v)) for (r,k),v in sorted(ftsgroups.items())])
        exact=f"vector_search('{P}','v',[0,0])"
        selected=[r for r in eligible if r[3]<6]
        check('full exact vector relation WHERE joins and grouping', f"SELECT c.region,COUNT(*),SUM(l.qty*l.price),SUM(p._distance) FROM {O} o JOIN {L} l ON l.order_id=o.id JOIN {C} c ON c.id=o.customer_id JOIN {exact} p ON p.id=l.product_id WHERE o.status='paid' AND p.id<6 GROUP BY c.region ORDER BY c.region",
              [(r,len(v),sum(x[6] for x in v),float(sum(x[3]**2 for x in v))) for r,v in sorted(groups(selected,lambda x:x[2]).items())])
        ann=f"(SELECT id,_distance FROM vector_search_ann('{P}','v',[0,0],'l2',2) WHERE id>=1 ORDER BY _distance LIMIT 6)"
        subset=[r for r in eligible if 1<=r[3]<=6]
        check('locally bounded ANN joins then grouped totals', f"SELECT c.region,COUNT(*),SUM(l.qty*l.price) FROM {ann} p JOIN {L} l ON l.product_id=p.id JOIN {O} o ON o.id=l.order_id JOIN {C} c ON c.id=o.customer_id WHERE o.status='paid' GROUP BY c.region ORDER BY c.region",
              [(r,len(v),sum(x[6] for x in v)) for r,v in sorted(groups(subset,lambda x:x[2]).items())])
        both=[r for r in subset if r[3]%3!=0]
        check('ANN plus FTS plus three ordinary sources grouped', f"SELECT c.region,COUNT(*),SUM(l.qty*l.price) FROM {ann} v JOIN {fts} p ON p.id=v.id JOIN {L} l ON l.product_id=p.id JOIN {O} o ON o.id=l.order_id JOIN {C} c ON c.id=o.customer_id WHERE o.status='paid' GROUP BY c.region ORDER BY c.region",
              [(r,len(v),sum(x[6] for x in v)) for r,v in sorted(groups(both,lambda x:x[2]).items())])
        other=f"(SELECT id FROM vector_search_ann('{P}','v',[8,0],'l2',2) ORDER BY _distance LIMIT 5)"
        check('two independent ANN bounds join and aggregate', f'SELECT COUNT(*),SUM(a.id),SUM(a._distance) FROM {ann} a JOIN {other} b ON a.id=b.id',[(1,6,36.0)])
        score_rows,_=query(f'SELECT id,_score FROM {fts}')
        scores=dict(score_rows)
        check('FTS score average survives row-multiplying join', f'SELECT p.category,COUNT(*),AVG(CAST(p._score AS DOUBLE)) FROM {fts} p JOIN {L} l ON l.product_id=p.id GROUP BY p.category ORDER BY p.category',
              [(cat,len(ls),sum(scores[l[2]] for l in ls)/len(ls)) for cat,ls in sorted(groups([l for l in lines if l[2]%3!=0],lambda l:'K'+str(l[2]%3)).items())])
        explain,_=query(f"EXPLAIN SELECT c.region,p.category,COUNT(*),SUM(l.qty*l.price) FROM {join} WHERE o.status='paid' GROUP BY c.region,p.category")
        save('explain.json',explain)
        deleted=[o for o in orders if o[0]%11==0]
        assert update(f'DELETE FROM {O} WHERE id%11=0')==len(deleted)
        orders=[o for o in orders if o[0]%11!=0]
        eligible=matched();gc=groups(eligible,lambda r:(r[2],r[4]))
        check('four-table grouped totals after fact DELETE', f"SELECT c.region,p.category,COUNT(*),SUM(l.qty*l.price) FROM {join} WHERE o.status='paid' GROUP BY c.region,p.category ORDER BY c.region,p.category",
              [(r,k,len(v),sum(x[6] for x in v)) for (r,k),v in sorted(gc.items())])
        neworders=[(i,i%200,'paid') for i in range(9000,9300)]
        newlines=[(i*3+j,i,(i+j*7)%36,2,Decimal('12.34')) for i in range(9000,9300) for j in range(3)]
        insert(O,neworders);insert(L,newlines);orders+=neworders;lines+=newlines;eligible=matched()
        g=groups([r for r in eligible if 1<=r[3]<=6 and r[3]%3!=0],lambda r:r[2])
        check('mixed ANN FTS join aggregate after DELETE and append', f"SELECT c.region,COUNT(*),SUM(l.qty*l.price) FROM {ann} v JOIN {fts} p ON p.id=v.id JOIN {L} l ON l.product_id=p.id JOIN {O} o ON o.id=l.order_id JOIN {C} c ON c.id=o.customer_id WHERE o.status='paid' GROUP BY c.region ORDER BY c.region",
              [(r,len(v),sum(x[6] for x in v)) for r,v in sorted(g.items())])
        distinct=groups(eligible,lambda r:r[2])
        check('post-mutation joined distinct customers/orders/products', f"SELECT c.region,COUNT(DISTINCT c.id),COUNT(DISTINCT o.id),COUNT(DISTINCT p.id) FROM {join} WHERE o.status='paid' GROUP BY c.region ORDER BY c.region",
              [(r,len({x[1] for x in v}),len({x[0] for x in v}),len({x[3] for x in v})) for r,v in sorted(distinct.items())])
    finally:
        for table in [R,L,O,P,C]:
            update(f'DROP TABLE IF EXISTS {table}')
        restored,_=query('SELECT * FROM erica.system.tables ORDER BY table_schema,table_name')
        save('tables-after.json',restored)
        assert restored==baseline,'Existing catalog changed'
        pending,_=query("SELECT COUNT(*) FROM erica.system.write_operations WHERE state='pending'")
        assert pending==[(0,)],pending

records=[]
for attempt in range(20):
    records=[]
    for path in a.executor_log:
        for line in path.read_text().splitlines():
            for marker in ['LANCE_SCAN ','LANCE_FTS ','LANCE_VECTOR ']:
                if marker in line and prefix in line:
                    rec=json.loads(line.split(marker,1)[1]);rec['kind']=marker.strip();records.append(rec)
    if len({r['pid'] for r in records if r['kind']=='LANCE_SCAN'})>=2:
        break
    time.sleep(0.1)
save('worker-records.json',records)
assert len({r['pid'] for r in records if r['kind']=='LANCE_SCAN'})>=2
save('summary.json',{'passed':True,'checks':len(checks),'tables':5,'initial_orders':9000,'initial_lines':27000,
                     'appended_orders':300,'appended_lines':900,'final_orders':len(orders),'final_lines':len(lines),
                     'worker_pids':sorted({r['pid'] for r in records}),'fixtures_dropped':True,'pending':0})
print(f'PASS: {len(checks)} complex mixed-table checks; fixtures dropped; zero pending')
