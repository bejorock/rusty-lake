#!/usr/bin/env python3
"""Local Flight SQL/Ballista exact-relation proof; no embedding API calls.

Point FLIGHT_SQL_URI at an isolated, matching cluster. --executor-log verifies
native worker mode. Only this test's unique table registration is removed.
"""
import argparse
import json
import os
from pathlib import Path
import subprocess
import uuid

parser = argparse.ArgumentParser()
parser.add_argument('--executor-log', type=Path)
args = parser.parse_args()
client = Path(__file__).resolve().parents[3] / 'target/debug/client-cli'
name = 'vector_relation_' + uuid.uuid4().hex[:12]


def call(sql, update=False):
    result = subprocess.run([str(client), *(['--update'] if update else []), sql],
                            env={k: v for k, v in os.environ.items() if k != 'ERICA_REQUEST_ID'},
                            capture_output=True, text=True, timeout=90)
    assert result.returncode == 0, result.stdout + result.stderr
    return result.stdout


def cells(sql):
    return [[cell.strip() for cell in line.strip().strip('|').split('|')]
            for line in call(sql).splitlines() if line.strip().startswith('|')][1:]


try:
    call(f'CREATE TABLE {name} (id BIGINT, category VARCHAR, v REAL[2])', True)
    call(f"INSERT INTO {name} VALUES (1,'other',[1,0]),(2,'science',[2,0]),(3,'science',[3,0]),(4,'science',NULL),(5,'other',[1,0])", True)
    source = f"vector_search('{name}','v',[1,0])"
    assert cells(f'SELECT count(*) AS n FROM {source}') == [['4']]
    assert cells(f"SELECT id FROM {source} WHERE category='science' ORDER BY _distance LIMIT 2") == [['2'], ['3']]
    assert cells(f"SELECT id FROM {source} WHERE category='science' ORDER BY _distance LIMIT 1 OFFSET 1") == [['3']]
    assert cells(f"SELECT id FROM {source} WHERE category='science' ORDER BY _distance DESC LIMIT 1") == [['3']]
    assert cells(f'SELECT id FROM {source} ORDER BY _distance,id LIMIT 1 OFFSET 1') == [['5']]
    assert cells(f'SELECT id FROM {source} WHERE _distance>=1 ORDER BY _distance LIMIT 2') == [['2'], ['3']]
    assert cells(f'SELECT id FROM {source} WHERE abs(id)>1 ORDER BY _distance,id LIMIT 3') == [['5'], ['2'], ['3']]
    assert cells(f"SELECT id FROM vector_search('{name}','v',[1,0],2) WHERE category='science'") == []
    assert cells(f'SELECT id FROM {source} LIMIT 0') == []
    call(f"CREATE INDEX {name}_idx ON {name} USING IVF_FLAT(v) WITH (num_partitions=1,metric='l2')", True)
    call(f"INSERT INTO {name} VALUES (6,'science',[1,0])", True)
    call(f'DELETE FROM {name} WHERE id=2', True)
    assert cells(f"SELECT id FROM {source} WHERE category='science' ORDER BY _distance LIMIT 2") == [['6'], ['3']]
    assert cells(f"SELECT id FROM {source} WHERE category='science' ORDER BY _distance,id LIMIT 2") == [['6'], ['3']]
    assert cells(f'SELECT count(*) AS n FROM {source}') == [['4']]
    if args.executor_log:
        records = [json.loads(line.split('LANCE_VECTOR ', 1)[1])
                   for line in args.executor_log.read_text().splitlines()
                   if 'LANCE_VECTOR ' in line and name in line]
        relations = [record for record in records if record.get('scored_relation')]
        fused = [record for record in relations if record.get('native_top_k')]
        baseline = [record for record in relations if not record.get('native_top_k')]
        assert len(fused) >= 3 and len(baseline) >= 5, records
        assert all(record['exact'] and record['task'] for record in relations), records
        assert any(record['prefilter'] for record in fused), records
        print(f"Verified {len(fused)} fused / {len(baseline)} full-relation scans on workers {sorted({r['pid'] for r in relations})}")
    print('PASS: SQL-composable exact relation, conservative native fusion, fallback sorting/filtering, legacy top-k, append/delete with an index')
finally:
    call(f'DROP TABLE IF EXISTS {name}', True)
