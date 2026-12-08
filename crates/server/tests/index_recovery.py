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
        # CREATE journals a catalog-manifest version, not a version of this table.
        seed, = query(f"SELECT dataset_uri FROM system.write_operations WHERE table_schema='__root' "
                      f"AND table_name='{name}' AND state='committed' AND affected_rows=2")
        assert not seed['dataset_uri'].endswith('/__manifest'), seed
        table, = query(f"SELECT version FROM system.tables WHERE table_schema='__root' AND table_name='{name}'")
        version = table['version']
        sql = (f'CREATE INDEX body_fts ON {name} USING INVERTED(body)' if action == 'create' else
               f"CALL {'drop_fts_index' if action == 'drop' else 'optimize_fts_index'}('{name}','body_fts')")
        cases.append(dict(name=name, action=action, uri=seed['dataset_uri'], version=version, sql=sql))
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
        operation, = (op for op in operations if op['key'][2] == case['name']
                      and op['intent']['uri'] == case['uri'] and op['intent']['read_version'] == case['version']
                      and op['intent']['kind'] == 'Index')
        result = subprocess.run([config['frontend_bin'], '--catalog-root', config['root'], '--state-dir', str(d/'state'), '--recover-write', operation['id']], capture_output=True, text=True)
        assert result.returncode == 0, result.stderr
        expected = 'fenced' if a.mode == 'before' else 'committed'
        assert any(line.startswith(f"operation={operation['id']} state={expected} affected_rows=")
                   for line in result.stdout.splitlines()), result.stdout
        print(result.stdout.strip(), flush=True)
    # Workers already at the gate retain its mode. Disarm first so that the
    # later writes used for verification cannot inject another lost reply.
    (control / 'arm.json').unlink()
    (control / 'release').touch(exist_ok=False)
elif a.phase == 'verify':
    for case in json.loads(cases_path.read_text()):
        name,action = case['name'],case['action']
        expected = 'fenced' if a.mode == 'before' else 'committed'
        records = query(f"SELECT state FROM system.write_operations WHERE table_schema='__root' AND table_name='{name}' "
                        f"AND dataset_uri='{case['uri']}' AND read_version={case['version']}")
        assert records == [{'state': expected}], records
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
elif a.phase == 'jobs':
    jobs = json.load(urllib.request.urlopen(config.get('scheduler_api', 'http://127.0.0.1:52050') + '/api/jobs'))
    failed = [job for job in jobs if job['status'] == 'Failed']
    lost = [job for job in failed if 'injected lost index publication reply' in job['job_status']]
    fenced = [job for job in failed if job not in lost]
    assert len(lost) == 4 and len(fenced) == 4, failed
    # The receipts and dataset checks above establish the fence, not the worker's
    # error. Lance can also report contention with an inconclusive manifest readback.
    def fence_error(status):
        return ('CommitConflict' in status or 'TooMuchWriteContention' in status or
                ('CommitStatusUnknownError' in status and
                 'commit reported a conflict but the manifest at the target version could not be read back for verification' in status))
    assert all(fence_error(job['job_status']) for job in fenced), fenced
    assert not any(job['status'] == 'Running' for job in jobs), jobs
    (d / 'jobs-final.json').write_text(json.dumps(jobs, indent=2))
    print(json.dumps(dict(result='PASS', fenced_jobs=[job['job_id'] for job in fenced], lost_reply_jobs=[job['job_id'] for job in lost])))
elif a.phase == 'cleanup':
    for mode in ['before','after']:
        for case in json.loads((d/f'{mode}.json').read_text()): update(f"DROP TABLE {case['name']}")
    print('TEST_TABLES_REMOVED',flush=True)
