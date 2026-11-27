"""Live optional request-ID tests through the real Flight SQL Rust client.
Creates uniquely named tables; never deletes control records or unrelated tables.
"""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile
import uuid
import pyarrow as pa
import adbc_driver_flightsql.dbapi as db

p=argparse.ArgumentParser(description=__doc__)
p.add_argument('--flight',default='grpc://127.0.0.1:50060')
p.add_argument('--client',default='target/debug/client-cli')
a=p.parse_args()
env={**os.environ,'FLIGHT_SQL_URI':a.flight.replace('grpc://','http://')}
client=str(Path(a.client).resolve())
name='request_'+uuid.uuid4().hex[:12]

def run(args,identity=None,ok=True):
    e=env.copy()
    if identity:e['ERICA_REQUEST_ID']=identity
    result=subprocess.run([client,*args],env=e,text=True,capture_output=True,timeout=90)
    assert (result.returncode==0)==ok,(args,result.stdout,result.stderr)
    return result.stdout+result.stderr

def update(sql,identity=None,ok=True):return run(['--update',sql],identity,ok)
def query(sql):
    with db.connect(a.flight,autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            return cur.fetch_arrow_table().to_pylist()

try:
    ddl=str(uuid.uuid4());insert=str(uuid.uuid4());delete=str(uuid.uuid4())
    for _ in range(2):update(f'CREATE TABLE {name}(id BIGINT)',ddl)
    for _ in range(2):assert 'Affected rows: 2' in update(f'INSERT INTO {name} VALUES(1),(2)',insert)
    assert query(f'SELECT id FROM {name} ORDER BY id')==[{'id':1},{'id':2}]
    assert 'different statement/payload' in update(f'INSERT INTO {name} VALUES(99)',insert,False)
    for _ in range(2):assert 'Affected rows: 1' in update(f'DELETE FROM {name} WHERE id=1',delete)
    assert query(f'SELECT id FROM {name}')==[{'id':2}]
    with tempfile.TemporaryDirectory() as directory:
        path=Path(directory)/'upload.arrow'
        def write(ids):
            table=pa.table({'id':ids})
            with path.open('wb') as output:
                with pa.ipc.new_stream(output,table.schema) as writer:writer.write_table(table)
        write([10,20,30]);ingest=str(uuid.uuid4())
        for _ in range(2):assert 'Ingested rows: 3' in run(['--ingest',name+'_upload',str(path)],ingest)
        assert query(f'SELECT COUNT(*) AS n FROM {name}_upload')==[{'n':3}]
        write([40])
        assert 'different statement/payload' in run(['--ingest',name+'_upload',str(path)],ingest,False)
    print(json.dumps(dict(result='PASS',ddl_retry=True,insert_retry=True,delete_retry=True,ingest_retry=True,sql_mismatch_rejected=True,payload_mismatch_rejected=True)))
finally:
    update(f'DROP TABLE IF EXISTS {name}')
    update(f'DROP TABLE IF EXISTS {name}_upload')
