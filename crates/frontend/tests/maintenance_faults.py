#!/usr/bin/env python3
"""Isolated live publication interruption regression; never use on user tables.
The supervisor drives SIGKILL, offline recovery, and worker release between phases.
No model/provider calls. Exact SQL/results are retained.
"""
import argparse
import concurrent.futures
import json
import os
from pathlib import Path
import subprocess
import uuid

p=argparse.ArgumentParser()
p.add_argument('phase',choices=['prepare','submit','verify'])
p.add_argument('--evidence',type=Path,required=True)
a=p.parse_args();d=a.evidence.resolve();config=json.loads((d/'config.json').read_text())
assert config['root'].startswith('s3://erica-lake/maintenance-fault-verification/run-')
client=d/'bin/client-cli';env=dict(os.environ,FLIGHT_SQL_URI='grpc://127.0.0.1:59960');env.pop('ERICA_REQUEST_ID',None)
trace=[]
def sql(query,update=False,request=None,fail=False):
 e=env.copy()
 if request:e['ERICA_REQUEST_ID']=request
 r=subprocess.run([str(client),*(['--update'] if update else []),query],env=e,capture_output=True,text=True,timeout=180)
 trace.append({'sql':query,'update':update,'request_id':request,'exit':r.returncode,'stdout':r.stdout,'stderr':r.stderr})
 if not fail:assert r.returncode==0,(query,r.stdout,r.stderr)
 return r

def cells(query):
 return [[v.strip() for v in line.strip().strip('|').split('|')] for line in sql(query).stdout.splitlines() if line.strip().startswith('|')][1:]
try:
 if a.phase=='prepare':
  cases=[]
  for operation in ['compact','rewrite']:
   for mode in ['before','after']:
    name=f'fault_{operation}_{mode}_'+uuid.uuid4().hex[:6]
    sql(f'CREATE TABLE {name} (id BIGINT,body VARCHAR)',True)
    for values in ["(30,'z'),(10,'a')","(20,'b'),(40,'gone')","(50,NULL)"]:sql(f'INSERT INTO {name} VALUES {values}',True)
    sql(f'DELETE FROM {name} WHERE id=40',True)
    uri=cells(f"SELECT dataset_uri FROM erica.system.write_operations WHERE table_name='{name}' AND mutation_id<>'' AND dataset_uri NOT LIKE '%/__manifest' ORDER BY read_version DESC LIMIT 1")[0][0]
    command=f"CALL compact_table('{name}',100)" if operation=='compact' else f"CALL rewrite_table('{name}','id',100)"
    cases.append({'name':name,'uri':uri,'mode':mode,'operation':operation,'sql':command,'request_id':str(uuid.uuid4()),'version':int(cells(f"SELECT version FROM erica.system.tables WHERE table_name='{name}'")[0][0])})
  (d/'cases.json').write_text(json.dumps(cases,indent=2));(d/'publication-control/arm.json').write_text(json.dumps([{'uri':c['uri'],'mode':c['mode']} for c in cases]))
  print('PREPARED 4 maintenance publication cases')
 elif a.phase=='submit':
  cases=json.loads((d/'cases.json').read_text())
  with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
   results=list(pool.map(lambda c:sql(c['sql'],True,c['request_id'],True),cases))
  assert all(r.returncode!=0 for r in results),'caller unexpectedly survived before supervisor crash'
  print('4 caller connections ended after deliberate frontend crash')
 else:
  results=[]
  for c in json.loads((d/'cases.json').read_text()):
   assert cells(f"SELECT id,body FROM {c['name']} ORDER BY id")==[['10','a'],['20','b'],['30','z'],['50','']]
   version=int(cells(f"SELECT version FROM erica.system.tables WHERE table_name='{c['name']}'")[0][0]);assert version==c['version']+1,(c,version)
   op=cells(f"SELECT operation_id,state,affected_rows FROM erica.system.write_operations WHERE table_name='{c['name']}' AND read_version={c['version']}")
   assert len(op)==1
   assert op[0][1]==('fenced' if c['mode']=='before' else 'committed'),op
   retry=sql(c['sql'],True,c['request_id'],c['mode']=='before')
   assert (retry.returncode!=0) if c['mode']=='before' else retry.returncode==0
   assert int(cells(f"SELECT version FROM erica.system.tables WHERE table_name='{c['name']}'")[0][0])==version,'retry republished'
   sql(f"INSERT INTO {c['name']} VALUES (60,'later')",True)
   assert cells(f'SELECT COUNT(*),SUM(id) FROM {c["name"]}')==[['5','170']]
   results.append({**c,'resolved':op[0][1],'recovered_version':version,'retry_no_publication':True,'later_write':True})
   sql(f'DROP TABLE {c["name"]}',True)
  assert cells("SELECT COUNT(*) FROM erica.system.write_operations WHERE state='pending'")==[['0']]
  (d/'publication-results.json').write_text(json.dumps(results,indent=2));print('4 publication cases PASS: fence/commit recovery, stable-ID retry, unchanged rows, later writes')
finally:
 (d/f'publication-{a.phase}-trace.json').write_text(json.dumps(trace,indent=2))
