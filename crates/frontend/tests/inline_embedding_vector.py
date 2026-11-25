"""Explicit paid opt-in: inline query embedding → exact/ANN search on live sandbox.

ERICA_ALLOW_PAID_EMBEDDINGS=1 uv run --no-project --with adbc-driver-flightsql \
 --with pyarrow --with 'psycopg[binary]' --with python-dotenv \
 python crates/frontend/tests/inline_embedding_vector.py

Three unique short texts: two document inputs and one cold inline query input.
Only this test's registrations/cache rows are removed. DROP is not physical GC.
"""
import hashlib
import json
import math
import os
from pathlib import Path
import struct
import urllib.request
import uuid

import adbc_driver_flightsql.dbapi as db
from dotenv import load_dotenv
import psycopg

assert os.getenv('ERICA_ALLOW_PAID_EMBEDDINGS') == '1', 'Explicit paid-test opt-in required'
load_dotenv('.env', override=False)
run = uuid.uuid4().hex
name = 'inline_vector_' + run[:12]
source = name + '_source'
texts = [f'Erica {run}: calm blue lake.', f'Erica {run}: computer compiling Rust.',
         f'Erica {run}: search for a peaceful lake.']
root = Path('.recovery-verification/inline-embedding-vector') / run
root.mkdir(parents=True)
evidence = {'run': run, 'table': name, 'unique_inputs': 3, 'passed': False}

def setting(key):
    return os.getenv('EMBEDDING_CACHE_' + key, os.getenv(key))

def jobs():
    with urllib.request.urlopen('http://127.0.0.1:51050/api/jobs', timeout=10) as response:
        return json.load(response)

def bits(v):
    return hashlib.sha256(b''.join(struct.pack('<f', x) for x in v)).hexdigest()

pg = psycopg.connect(host=setting('PG_HOST'), port=setting('PG_PORT'),
                     user=setting('PG_USER'), password=setting('PG_PASSWORD'),
                     dbname=os.getenv('EMBEDDING_CACHE_DATABASE', os.getenv('ERICA_CONTROL_DATABASE', 'erica_control')),
                     connect_timeout=5, autocommit=True)
def cached():
    with pg.cursor() as c:
        c.execute('SELECT cache_key,input_text,vector,created_at::text,updated_at::text '
                  'FROM erica_embedding.cache WHERE input_text=ANY(%s) ORDER BY input_text', (texts,))
        return c.fetchall()
assert cached() == []
start = {j['job_id'] for j in jobs()}
active = []
try:
    with db.connect('grpc://127.0.0.1:50060', autocommit=True) as conn:
        with conn.cursor() as c:
            def query(sql):
                # Do not mix DBAPI's cached SQL with direct ADBC statement updates.
                with conn.cursor() as statement:
                    statement.execute(sql)
                    return statement.fetch_arrow_table().to_pylist()
            def update(sql):
                with conn.cursor() as statement:
                    statement.adbc_statement.set_sql_query(sql)
                    return statement.adbc_statement.execute_update()
            dimension = int(os.getenv('EMBEDDING_DIMENSIONS', '1536'))
            before = query('SELECT * FROM erica.system.tables ORDER BY table_schema,table_name')
            assert update(f'CREATE TABLE {name} (id BIGINT,body VARCHAR,v REAL[{dimension}])') == 0
            active.append(name)
            assert update(f'CREATE TABLE {source} (id BIGINT,body VARCHAR)') == 0
            active.append(source)
            assert update(f"INSERT INTO {source} VALUES (1,'{texts[0]}'),(2,'{texts[1]}'),(3,'{texts[0]}'),(4,NULL)") == 4
            assert update(f"INSERT INTO {name} SELECT id,body,embed('default',body) FROM {source}") == 4
            assert len(cached()) == 2
            stored = query(f'SELECT id,v FROM {name} ORDER BY id')
            assert stored[3]['v'] is None and stored[0]['v'] == stored[2]['v']
            version_sql = f"SELECT version FROM erica.system.tables WHERE table_schema='public' AND table_name='{name}'"
            version = query(version_sql)[0]['version']
            # A truly cold query text: inference must execute inside vector search.
            expression = f"embed('default','{texts[2]}')"
            inline_sql = f"SELECT id,_distance FROM vector_search('{name}','v',{expression},3,'cosine') ORDER BY _distance,id"
            cold = query(inline_sql)
            cache = cached()
            assert len(cache) == 3
            q = next(row[2] for row in cache if row[1] == texts[2])
            assert len(q) == dimension and all(math.isfinite(v) for v in q)
            literal = '[' + ','.join(repr(v) for v in q) + ']'
            evidence['searches'] = {}
            for metric in ['l2', 'cosine', 'dot']:
                sql = f"SELECT id,_distance FROM vector_search('{name}','v',{expression},3,'{metric}') ORDER BY _distance,id"
                rows = query(sql)
                baseline = query(f"SELECT id,_distance FROM vector_search('{name}','v',{literal},3,'{metric}') ORDER BY _distance,id")
                assert rows == baseline, (metric, rows, baseline)
                for row in stored[:3]:
                    v = row['v']
                    dot = sum(a*b for a,b in zip(q,v))
                    expected = {'l2': lambda: sum((a-b)**2 for a,b in zip(q,v)),
                                'cosine': lambda: 1-dot/math.sqrt(sum(a*a for a in q)*sum(b*b for b in v)),
                                'dot': lambda: 1-dot}[metric]()
                    got = next(r['_distance'] for r in rows if r['id'] == row['id'])
                    assert abs(got-expected) < 2e-5
                evidence['searches'][metric] = rows
            assert cold == evidence['searches']['cosine']
            assert query(version_sql)[0]['version'] == version
            assert update(f"CREATE INDEX inline_v_idx ON {name} USING IVF_FLAT(v) WITH (num_partitions=1,metric='cosine')") == 0
            index_version = query(version_sql)[0]['version']
            ann_sql = f"SELECT id,_distance FROM vector_search_ann('{name}','v',{expression},3,'cosine',1) ORDER BY _distance,id"
            ann = query(ann_sql)
            assert [r['id'] for r in ann] == [r['id'] for r in cold]
            for a,b in zip(ann,cold):
                assert abs(a['_distance']-b['_distance']) < 2e-5
            assert query(ann_sql) == ann
            assert query(f"SELECT COUNT(*) AS n FROM vector_search('{name}','v',{expression},3,'cosine') WHERE id<>2") == [{'n':2}]
            assert query(version_sql)[0]['version'] == index_version
            assert cached() == cache, 'Warm inline search changed cache values or timestamps'
            evidence.update({'dimensions':dimension,'inline_exact_sql':inline_sql,'inline_ann_sql':ann_sql,
                             'ann':ann,'cache_unchanged':True,'cache_vector_hash':bits(q),
                             'cache_keys':[r[0] for r in cache]})
            for table in list(active):
                assert update(f'DROP TABLE {table}') == 0
                active.remove(table)
            assert query('SELECT * FROM erica.system.tables ORDER BY table_schema,table_name') == before
            evidence['ledger'] = query('SELECT state,COUNT(*) AS n FROM erica.system.write_operations GROUP BY state ORDER BY state')
            assert all(r['state'] != 'pending' for r in evidence['ledger'])
    evidence['jobs'] = [j for j in jobs() if j['job_id'] not in start]
    assert evidence['jobs'] and all(j['status']=='Completed' for j in evidence['jobs'])
    evidence['passed'] = True
finally:
    for table in active:
        with db.connect('grpc://127.0.0.1:50060', autocommit=True) as conn:
            with conn.cursor() as c:
                c.adbc_statement.set_sql_query(f'DROP TABLE IF EXISTS {table}')
                c.adbc_statement.execute_update()
    with pg.cursor() as c:
        c.execute('DELETE FROM erica_embedding.cache WHERE input_text=ANY(%s)', (texts,))
        evidence['cache_rows_removed'] = c.rowcount
    assert cached() == []
    pg.close()
    (root/'evidence.json').write_text(json.dumps(evidence,indent=2))
print(json.dumps({'passed':evidence['passed'],'unique_inputs':3,'completed_jobs':len(evidence['jobs']),
                  'cache_rows_removed':evidence['cache_rows_removed'],'evidence':str(root/'evidence.json')},indent=2))
