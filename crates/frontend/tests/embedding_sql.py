"""Explicitly authorized live paid embedding/aggregation regression.

uv run --no-project --with adbc-driver-flightsql --with pyarrow \
  --with 'psycopg[binary]' --with python-dotenv python crates/frontend/tests/embedding_sql.py

Uses two short UUID-unique inputs, one duplicate and one NULL. Deletes only its
own cache entries; does not change application tables or the control ledger.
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

load_dotenv('.env', override=False)
run = uuid.uuid4().hex
texts = [f'Erica SQL regression {run}: a small lake.',
         f'Erica SQL regression {run}: a quiet forest.']
values = f"(VALUES (1,'{texts[0]}'),(2,'{texts[1]}'),(3,'{texts[0]}'),(4,CAST(NULL AS VARCHAR))) t(id,body)"
inner = f"SELECT id,embed('default',body) AS vector FROM {values}"
evidence = {'run': run, 'distinct_inputs': 2, 'rows': 4, 'paid_calls_authorized': True}
def setting(name, default=None):
    return os.getenv('EMBEDDING_CACHE_' + name, os.getenv(name, default))
pg = psycopg.connect(host=setting('PG_HOST'), port=setting('PG_PORT'),
                     user=setting('PG_USER'), password=setting('PG_PASSWORD'),
                     dbname=os.getenv('EMBEDDING_CACHE_DATABASE', os.getenv('ERICA_CONTROL_DATABASE', 'erica_control')),
                     connect_timeout=5, autocommit=True)
def cache_rows():
    with pg.cursor() as q:
        q.execute('SELECT cache_key,profile,input_text,vector,created_at::text,updated_at::text FROM erica_embedding.cache WHERE input_text=ANY(%s) ORDER BY input_text', (texts,))
        return q.fetchall()
def jobs():
    with urllib.request.urlopen('http://127.0.0.1:51050/api/jobs', timeout=10) as r:
        return json.load(r)
def vector_hash(vector):
    return hashlib.sha256(b''.join(struct.pack('<f', value) for value in vector)).hexdigest()
assert cache_rows() == [], 'Unique test inputs unexpectedly cached'
start = {j['job_id'] for j in jobs()}
try:
    with db.connect('grpc://127.0.0.1:50060', autocommit=True) as conn:
        with conn.cursor() as cursor:
            def query(sql):
                cursor.execute(sql)
                return cursor.fetch_arrow_table().to_pylist()
            assert query("SELECT COUNT(*) AS n,COUNT(vector) AS populated FROM (SELECT embed('default',CAST(NULL AS VARCHAR)) AS vector FROM (VALUES (1),(2),(3)) t(id)) q") == [{'n':3,'populated':0}]
            begun = time.monotonic()
            result = query(f'SELECT COUNT(*) AS n,COUNT(vector) AS populated FROM ({inner}) q')
            assert result == [{'n':4,'populated':3}], result
            evidence['cold_aggregate_seconds'] = time.monotonic() - begun
            cached = cache_rows()
            assert len(cached) == 2, len(cached)
            begun = time.monotonic()
            first = query(f'SELECT * FROM ({inner}) q ORDER BY id')
            second = query(f'SELECT * FROM ({inner}) q ORDER BY id')
            assert first == second
            assert len(first) == 4 and first[3]['vector'] is None
            assert first[0]['vector'] == first[2]['vector']
            dimension = len(first[0]['vector'])
            for row in first[:3]:
                assert len(row['vector']) == dimension and all(math.isfinite(x) for x in row['vector'])
            mapping = {row[2]: row[3] for row in cached}
            # PostgreSQL REAL text decoding may render fewer decimal digits;
            # compare canonical Float32 bits, not Python's widened float values.
            assert vector_hash(first[0]['vector']) == vector_hash(mapping[texts[0]])
            assert vector_hash(first[1]['vector']) == vector_hash(mapping[texts[1]])
            assert query(f'SELECT COUNT(*) AS n,COUNT(vector) AS populated FROM ({inner}) q WHERE vector IS NOT NULL') == [{'n':3,'populated':3}]
            assert query(f'SELECT COUNT(*) AS n,COUNT(vector) AS populated FROM ({inner}) q WHERE vector IS NULL') == [{'n':1,'populated':0}]
            assert query(f'SELECT COUNT(*) AS n,COUNT(vector) AS populated FROM ({inner} LIMIT 2) q') == [{'n':2,'populated':2}]
            assert cache_rows() == cached, 'Warm queries changed cached vectors or timestamps'
            evidence.update(warm_queries_seconds=time.monotonic()-begun, dimensions=dimension,
                            vector_hashes=[vector_hash(first[i]['vector']) for i in (0,1)],
                            cache_rows=2, cache_unchanged=True, aggregate=result)
    evidence['jobs'] = [j for j in jobs() if j['job_id'] not in start]
    assert all(j['status'] == 'Completed' for j in evidence['jobs']), evidence['jobs']
    evidence['passed'] = True
finally:
    with pg.cursor() as q:
        q.execute('DELETE FROM erica_embedding.cache WHERE input_text=ANY(%s)', (texts,))
        evidence['cache_rows_removed'] = q.rowcount
    assert cache_rows() == []
    pg.close()
    path = Path('.recovery-verification/embedding-aggregation/evidence.json')
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(evidence, indent=2))
print(json.dumps({k:v for k,v in evidence.items() if k != 'jobs'}, indent=2))
print('PASS live Flight SQL/Ballista paid embeddings, aggregate/filter/LIMIT and warm cache')
