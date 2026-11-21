"""Phased isolated scheduler-SIGKILL verification. Services are owned by bg_task.
Requires recovery-test-hooks binaries, a disposable catalog root and PostgreSQL.
Never run against a user's cluster. No ledger contents are edited.
"""
import argparse
import concurrent.futures
import json
import os
from pathlib import Path
import subprocess
import time
import uuid
import adbc_driver_flightsql.dbapi as db

p = argparse.ArgumentParser(description=__doc__)
p.add_argument('phase', choices=['prepare', 'submit', 'verify'])
p.add_argument('--directory', required=True)
a = p.parse_args()
d = Path(a.directory).resolve()
c = json.loads((d/'config.json').read_text())
control = d/'control'
control.mkdir(exist_ok=True)

def query(sql):
    with db.connect(c['flight'], autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            return cur.fetch_arrow_table().to_pylist()

def update(sql, request_id=None):
    env = os.environ.copy()
    if request_id: env['ERICA_REQUEST_ID'] = request_id
    env['FLIGHT_SQL_URI']=c['flight'].replace('grpc://','http://')
    r = subprocess.run([c['client'], '--update', sql], env=env, text=True, capture_output=True, timeout=90)
    return dict(code=r.returncode, stdout=r.stdout, stderr=r.stderr)

def success(sql):
    result=update(sql)
    assert result['code']==0, result

if a.phase == 'prepare':
    cases=[]
    for action, mode in [('insert','before'),('delete','after'),('index_create','before'),('index_optimize','after')]:
        name='scheduler_'+action
        success(f'CREATE TABLE {name}(id BIGINT, body VARCHAR)')
        success(f"INSERT INTO {name} VALUES(1,'rust one'),(2,'hello world')")
        if action=='index_optimize':
            success(f'CREATE INDEX body_fts ON {name} USING INVERTED(body)')
            success(f"INSERT INTO {name} VALUES(3,'rust appended')")
        uri=query(f"SELECT dataset_uri FROM erica.system.write_operations WHERE table_name='{name}' AND dataset_uri NOT LIKE '%/__manifest' ORDER BY read_version DESC")[0]['dataset_uri']
        sql={'insert':f"INSERT INTO {name} VALUES(42,'rust late')",'delete':f'DELETE FROM {name} WHERE id=1','index_create':f'CREATE INDEX body_fts ON {name} USING INVERTED(body)','index_optimize':f"CALL optimize_fts_index('{name}','body_fts')"}[action]
        cases.append(dict(action=action,mode=mode,name=name,uri=uri,sql=sql,request_id=str(uuid.uuid4())))
    (d/'cases.json').write_text(json.dumps(cases,indent=2))
    (control/'arm.json').write_text(json.dumps([dict(uri=x['uri'],mode=x['mode']) for x in cases]))
    print('FOUR_CASES_PREPARED',flush=True)
elif a.phase == 'submit':
    cases=json.loads((d/'cases.json').read_text())
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        pending=[pool.submit(update,x['sql'],x['request_id']) for x in cases]
        deadline=time.monotonic()+60
        while len(list(control.glob('arrived-*'))) != 4:
            assert time.monotonic()<deadline, 'publication boundary not reached'
            time.sleep(.05)
        print('FOUR_WORKERS_PAUSED_KILL_TEST_SCHEDULER_NOW',flush=True)
        results=[dict(case=x,result=f.result()) for x,f in zip(cases,pending)]
        (d/'results.json').write_text(json.dumps(results,indent=2))
        for x in results:
            if x['case']['mode']=='before':
                assert x['result']['code']!=0 and 'fenced' in x['result']['stderr'],x
            else:
                assert x['result']['code']==0,x
        print('SCHEDULER_LOSS_OUTCOMES_RESOLVED',flush=True)
elif a.phase == 'verify':
    cases=json.loads((d/'cases.json').read_text())
    for x in cases:
        op=query(f"SELECT state,affected_rows FROM erica.system.write_operations WHERE table_name='{x['name']}' AND dataset_uri='{x['uri']}' ORDER BY read_version DESC")[0]
        expected='fenced' if x['mode']=='before' else 'committed'
        assert op['state']==expected,(x,op)
        retry=update(x['sql'],x['request_id'])
        assert (retry['code']==0)==(expected=='committed'),retry
        rows=query(f"SELECT id FROM {x['name']} ORDER BY id")
        assert [r['id'] for r in rows]==({'insert':[1,2],'delete':[2],'index_create':[1,2],'index_optimize':[1,2,3]}[x['action']]),(x,rows)
        indexes=query(f"SELECT * FROM fts_indexes('{x['name']}')")
        if x['action']=='index_create': assert indexes==[],indexes
        if x['action']=='index_optimize': assert indexes[0]['unindexed_rows']==0,indexes
        success(f"INSERT INTO {x['name']} VALUES(99,'later write')")
        success(f"DROP TABLE {x['name']}")
        print(json.dumps(dict(action=x['action'],outcome=expected,retry_without_new_publication='PASS',later_write='PASS')),flush=True)
    assert query('SELECT 1 AS ok')==[{'ok':1}]
    print('POST_RESTART_READS_AND_WRITES_PASS',flush=True)
