"""Explicitly approved paid embeddings → Lance → exact vector search integration.

ERICA_ALLOW_PAID_EMBEDDINGS=1 uv run --no-project --with adbc-driver-flightsql \
 --with pyarrow --with 'psycopg[binary]' --with python-dotenv \
 python crates/frontend/tests/embedding_vector.py

Two unique short inputs, one duplicate, one NULL. No retry loop. Only own test
catalog entry and exact cache keys are removed; unregistered Lance files are not
vacuumed (normal DROP semantics). Query embed is run separately, then passed as a
literal to vector_search; composed vector_search(..., embed(...)) is not claimed.
"""
import hashlib
import json
import math
import os
from pathlib import Path
import struct
import time
import urllib.request
import uuid

import adbc_driver_flightsql.dbapi as db
from dotenv import load_dotenv
import psycopg

assert os.getenv('ERICA_ALLOW_PAID_EMBEDDINGS') == '1', 'Explicit paid-test opt-in required'
load_dotenv('.env', override=False)
run = uuid.uuid4().hex
name = 'paid_vector_' + run[:12]
source_name = name + '_source'
texts = [f'Erica vector test {run}: a calm blue lake.',
         f'Erica vector test {run}: a computer compiling Rust.']
root = Path('.recovery-verification/embedding-vector') / run
root.mkdir(parents=True)
evidence = {'run': run, 'table': name, 'texts': texts, 'unique_inputs': 2,
            'paid_calls_authorized': True, 'passed': False,
            'argv': __import__('sys').argv, 'flight_uri': 'grpc://127.0.0.1:50060'}


def setting(key):
    return os.getenv('EMBEDDING_CACHE_' + key, os.getenv(key))


def jobs():
    with urllib.request.urlopen('http://127.0.0.1:51050/api/jobs', timeout=10) as response:
        return json.load(response)


def vector_hash(v):
    return hashlib.sha256(b''.join(struct.pack('<f', x) for x in v)).hexdigest()


pg = psycopg.connect(host=setting('PG_HOST'), port=setting('PG_PORT'),
                     user=setting('PG_USER'), password=setting('PG_PASSWORD'),
                     dbname=os.getenv('EMBEDDING_CACHE_DATABASE', os.getenv('ERICA_CONTROL_DATABASE', 'erica_control')),
                     connect_timeout=5, autocommit=True)
keys = []


def cache_rows():
    with pg.cursor() as cursor:
        cursor.execute('SELECT cache_key,profile,input_text,vector,created_at::text,updated_at::text '
                       'FROM erica_embedding.cache WHERE input_text=ANY(%s) ORDER BY input_text', (texts,))
        return cursor.fetchall()


assert cache_rows() == [], 'Unique inputs unexpectedly cached'
start = {job['job_id'] for job in jobs()}
created = False
source_created = False
try:
    with db.connect(evidence['flight_uri'], autocommit=True) as conn:
        with conn.cursor() as cursor:
            def query(sql):
                cursor.execute(sql)
                return cursor.fetch_arrow_table().to_pylist()

            def update(sql):
                cursor.adbc_statement.set_sql_query(sql)
                return cursor.adbc_statement.execute_update()

            # NULL-only probe discovers the configured type without a paid call.
            probe = query("SELECT embed('default',CAST(NULL AS VARCHAR)) AS v")
            assert probe == [{'v': None}]
            dimension = int(os.getenv('EMBEDDING_DIMENSIONS', '1536'))
            evidence['dimensions'] = dimension
            evidence['before_tables'] = query('SELECT * FROM erica.system.tables ORDER BY table_schema,table_name')
            assert update(f'CREATE TABLE {name} (id BIGINT, body VARCHAR, v REAL[{dimension}])') == 0
            created = True
            assert update(f'CREATE TABLE {source_name} (id BIGINT, body VARCHAR)') == 0
            source_created = True
            assert update(f"INSERT INTO {source_name} VALUES (1,'{texts[0]}'),(2,'{texts[1]}'),(3,'{texts[0]}'),(4,NULL)") == 4
            sql = f"INSERT INTO {name} SELECT id,body,embed('default',body) FROM {source_name}"
            evidence['insert_sql'] = sql
            begun = time.monotonic()
            assert update(sql) == 4
            evidence['insert_seconds'] = time.monotonic() - begun
            cached = cache_rows()
            keys = [r[0] for r in cached]
            assert len(cached) == 2
            evidence['cache'] = [{'key': r[0], 'profile': r[1], 'input': r[2],
                                  'hash': vector_hash(r[3]), 'created_at': r[4], 'updated_at': r[5]}
                                 for r in cached]
            stored = query(f'SELECT id,body,v FROM {name} ORDER BY id')
            assert len(stored) == 4 and stored[3]['v'] is None
            for row in stored[:3]:
                assert len(row['v']) == dimension and all(math.isfinite(v) for v in row['v'])
                cache = next(r for r in cached if r[2] == row['body'])
                assert vector_hash(row['v']) == vector_hash(cache[3])
            assert stored[0]['v'] == stored[2]['v']
            # Run query-side inference on an executor too; this exact text is a
            # warm hit, so no third distinct input is introduced.
            q = query(f"SELECT embed('default','{texts[0]}') AS v")[0]['v']
            assert q == stored[0]['v']
            literal = '[' + ','.join(repr(v) for v in q) + ']'
            evidence['vectors'] = stored
            evidence['query_vector'] = q
            version = query(f"SELECT version FROM erica.system.tables WHERE table_schema='public' AND table_name='{name}'")[0]['version']
            evidence['searches'] = {}
            for metric in ('l2', 'cosine', 'dot'):
                sql = f"SELECT id,_distance FROM vector_search('{name}','v',{literal},3,'{metric}') ORDER BY _distance,id"
                rows = query(sql)
                assert [r['id'] for r in rows] == [1, 3, 2], (metric, rows)
                expected = []
                for row in stored[:3]:
                    v = row['v']
                    dot = sum(a*b for a, b in zip(q, v))
                    d = {'l2': lambda: sum((a-b)**2 for a, b in zip(q, v)),
                         'dot': lambda: 1-dot,
                         'cosine': lambda: 1-dot/(math.sqrt(sum(a*a for a in q))*math.sqrt(sum(b*b for b in v)))}[metric]()
                    expected.append({'id': row['id'], 'distance': d})
                    got = next(r['_distance'] for r in rows if r['id'] == row['id'])
                    assert math.isfinite(got) and abs(got-d) < 2e-5, (metric, got, d)
                evidence['searches'][metric] = {'results': rows, 'reference': expected}
            assert cache_rows() == cached, 'Search or warm query changed cache/timestamps'
            assert query(f"SELECT version FROM erica.system.tables WHERE table_schema='public' AND table_name='{name}'")[0]['version'] == version
            evidence['table_version'] = version
            evidence['cache_unchanged'] = True
            assert update(f'DROP TABLE {name}') == 0
            created = False
            assert update(f'DROP TABLE {source_name}') == 0
            source_created = False
            evidence['after_tables'] = query('SELECT * FROM erica.system.tables ORDER BY table_schema,table_name')
            assert evidence['before_tables'] == evidence['after_tables']
            evidence['ledger'] = query('SELECT state,COUNT(*) AS n FROM erica.system.write_operations GROUP BY state ORDER BY state')
            assert all(row['state'] != 'pending' for row in evidence['ledger'])
    evidence['jobs'] = [j for j in jobs() if j['job_id'] not in start]
    assert evidence['jobs'] and all(j['status'] == 'Completed' for j in evidence['jobs'])
    evidence['passed'] = True
finally:
    for table, active in [(name, created), (source_name, source_created)]:
        if active:
            with db.connect(evidence['flight_uri'], autocommit=True) as conn:
                with conn.cursor() as cursor:
                    cursor.adbc_statement.set_sql_query(f'DROP TABLE IF EXISTS {table}')
                    cursor.adbc_statement.execute_update()
    with pg.cursor() as cursor:
        # On a partial failure discover only the exact unique test inputs.
        cursor.execute('DELETE FROM erica_embedding.cache WHERE input_text=ANY(%s)', (texts,))
        evidence['cache_rows_removed'] = cursor.rowcount
    assert cache_rows() == []
    pg.close()
    (root/'evidence.json').write_text(json.dumps(evidence, indent=2))
print(json.dumps({'passed': evidence['passed'], 'table': name, 'unique_inputs': 2,
                  'dimensions': dimension, 'completed_jobs': len(evidence['jobs']),
                  'cache_rows_removed': evidence['cache_rows_removed'], 'evidence': str(root/'evidence.json')}, indent=2))
