"""Isolated Ballista/MinIO publication-boundary test, coordinated in phases.
Only use with a temporary cluster, journal, and recovery-test-hooks binaries.
Never edits journal contents. The supervisor stops/restarts test services with bg_task.
"""
import argparse
import concurrent.futures
import json
import os
from pathlib import Path
import subprocess
import time
import urllib.request

import adbc_driver_flightsql.dbapi as db

p = argparse.ArgumentParser(description=__doc__)
p.add_argument('phase', choices=['prepare', 'submit', 'recover', 'verify', 'jobs', 'cleanup'])
p.add_argument('--directory', required=True)
p.add_argument('--mode', choices=['before', 'after'], required=True)
a = p.parse_args()
d = Path(a.directory).resolve()
config = json.loads((d / 'config.json').read_text())
control = d / 'control'
control.mkdir(exist_ok=True)

def update(sql):
    with db.connect(config['flight'], autocommit=True) as conn:
        with conn.cursor() as c:
            c.adbc_prepare(sql)
            return c.adbc_statement.execute_update()

def query(sql):
    with db.connect(config['flight'], autocommit=True) as conn:
        with conn.cursor() as c:
            c.execute(sql)
            return c.fetch_arrow_table().to_pylist()

cases_path = d / f'{a.mode}.json'
if a.phase == 'prepare':
    cases = []
    for action in ['create', 'drop', 'optimize', 'noop']:
        name = f'recovery_{a.mode}_{action}'
        update(f'CREATE TABLE {name} (body VARCHAR)')
        update(f"INSERT INTO {name} VALUES ('rust search'),('hello world')")
        if action != 'create':
            update(f'CREATE INDEX body_fts ON {name} USING INVERTED(body)')
        if action == 'optimize':
            update(f"INSERT INTO {name} VALUES ('rust appended')")
        evidence = query(f"SELECT dataset_uri,read_version FROM erica.system.write_operations WHERE table_name='{name}' ORDER BY read_version DESC")[0]
        stats = query(f"SELECT * FROM fts_indexes('{name}')")
        version = stats[0]['table_version'] if stats else evidence['read_version'] + 1
        sql = (f'CREATE INDEX body_fts ON {name} USING INVERTED(body)' if action == 'create' else
               f"CALL {'drop_fts_index' if action == 'drop' else 'optimize_fts_index'}('{name}','body_fts')")
        cases.append(dict(name=name, action=action, uri=evidence['dataset_uri'], version=version, sql=sql))
    cases_path.write_text(json.dumps(cases, indent=2))
    for path in control.glob('arrived-*'): path.unlink()
    (control / 'release').unlink(missing_ok=True)
    (control / 'arm.json').write_text(json.dumps([dict(uri=c['uri'],mode=a.mode) for c in cases]))
    print(json.dumps(dict(phase=a.phase,mode=a.mode,cases=cases)), flush=True)
elif a.phase == 'submit':
    cases = json.loads(cases_path.read_text())
    def run(case):
        try: return dict(name=case['name'], rows=update(case['sql']))
        except Exception as error: return dict(name=case['name'], error=str(error))
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(run,c) for c in cases]
        deadline = time.monotonic()+120
        while len(list(control.glob('arrived-*'))) < 4:
            assert time.monotonic() < deadline, 'workers did not reach all publication boundaries'
            time.sleep(.1)
        print('ALL_FOUR_WORKERS_AT_PUBLICATION_BOUNDARY', flush=True)
        print(json.dumps([f.result() for f in futures]), flush=True)
elif a.phase == 'recover':
    # Frontend must already be stopped. Real CLI processes use the SAME journal.
    for case in json.loads(cases_path.read_text()):
        journal = json.loads((d / 'state' / 'operations.json').read_text())
        operations = journal['operations']
        if isinstance(operations, dict): operations = list(operations.values())
        operation = max((op for op in operations if op['key'][2] == case['name']), key=lambda op: op['intent']['read_version'])
        result = subprocess.run([config['frontend_bin'], '--catalog-root', config['root'], '--state-dir', str(d/'state'), '--recover-write', operation['id']], capture_output=True, text=True)
        assert result.returncode == 0, result.stderr
        expected = 'fenced' if a.mode == 'before' else 'committed'
        assert f'state={expected}' in result.stdout, result.stdout
        print(result.stdout.strip(), flush=True)
    (control / 'release').touch()
elif a.phase == 'verify':
    for case in json.loads(cases_path.read_text()):
        name,action = case['name'],case['action']
        expected = 'fenced' if a.mode == 'before' else 'committed'
        records = query(f"SELECT state,read_version,affected_rows FROM erica.system.write_operations WHERE table_name='{name}' ORDER BY read_version DESC")
        assert records[0]['state'] == expected, records
        stats = query(f"SELECT * FROM fts_indexes('{name}')")
        indexed = (action != 'create') if a.mode == 'before' else (action != 'drop')
        assert bool(stats) == indexed, (case,stats)
        if stats:
            assert stats[0]['table_version'] == case['version']+1, (case,stats)
            if action == 'optimize': assert stats[0]['unindexed_rows'] == (1 if a.mode == 'before' else 0), stats
        assert query(f'SELECT COUNT(*) AS n FROM {name}')[0]['n'] == (3 if action=='optimize' else 2)
        # A later write proves that the barrier was cleared, without resubmitting old SQL.
        assert update(f"INSERT INTO {name} VALUES ('later write')") == 1
        print(json.dumps(dict(phase='verify',mode=a.mode,action=action,state=expected,result='PASS')),flush=True)
    (control / 'arm.json').unlink(missing_ok=True)
elif a.phase == 'jobs':
    jobs = json.load(urllib.request.urlopen(config.get('scheduler_api', 'http://127.0.0.1:52050') + '/api/jobs'))
    failed = [job for job in jobs if job['status'] == 'Failed']
    lost = [job for job in failed if 'injected lost index publication reply' in job['job_status']]
    fenced = [job for job in failed if job not in lost]
    assert len(lost) == 4 and len(fenced) == 4, failed
    assert all('Conflict' in job['job_status'] or 'TooMuchWriteContention' in job['job_status'] for job in fenced), fenced
    assert not any(job['status'] == 'Running' for job in jobs), jobs
    (d / 'jobs-final.json').write_text(json.dumps(jobs, indent=2))
    print(json.dumps(dict(result='PASS', fenced_jobs=[job['job_id'] for job in fenced], lost_reply_jobs=[job['job_id'] for job in lost])))
elif a.phase == 'cleanup':
    for mode in ['before','after']:
        for case in json.loads((d/f'{mode}.json').read_text()): update(f"DROP TABLE {case['name']}")
    print('TEST_TABLES_REMOVED',flush=True)
