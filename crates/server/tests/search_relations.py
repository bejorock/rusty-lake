#!/usr/bin/env python3
"""Isolated Flight SQL/Ballista proof; no API calls or external storage required."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import uuid

parser = argparse.ArgumentParser()
parser.add_argument('--executor-log', type=Path, required=True)
args = parser.parse_args()
client = Path(__file__).resolve().parents[3] / 'target/debug/client-cli'
name = 'search_relation_' + uuid.uuid4().hex[:12]


def call(sql, update=False, fail=False):
    result = subprocess.run([str(client), *(['--update'] if update else []), sql],
                            env={k: v for k, v in os.environ.items() if k != 'ERICA_REQUEST_ID'},
                            capture_output=True, text=True, timeout=90)
    if fail:
        assert result.returncode != 0, result.stdout
    else:
        assert result.returncode == 0, result.stdout + result.stderr
    return result.stdout


def cells(sql):
    return [[c.strip() for c in line.strip().strip('|').split('|')]
            for line in call(sql).splitlines() if line.strip().startswith('|')][1:]


try:
    call(f'CREATE TABLE {name} (id BIGINT, body VARCHAR, v REAL[2])', True)
    call(f"INSERT INTO {name} VALUES (1,'rust rust',[1,0]),(2,'rust engine',[2,0]),(3,'rust',[3,0]),(4,NULL,NULL)", True)
    call(f'CREATE INDEX {name}_fts ON {name} USING INVERTED(body)', True)
    call(f"CREATE INDEX {name}_vec ON {name} USING IVF_FLAT(v) WITH(num_partitions=1,metric='l2')", True)
    fts = f"fts_search('{name}','body','rust')"
    original = cells(f'SELECT id,_score FROM {fts} ORDER BY _score DESC,id')
    expected = [r for r in original if int(r[0]) >= 2]
    assert cells(f'SELECT id,_score FROM {fts} WHERE id>=2 ORDER BY _score DESC,id') == expected
    assert cells(f'SELECT id,_score FROM {fts} WHERE id>=2 ORDER BY _score DESC,id LIMIT 1 OFFSET 1') == expected[1:2]
    source = f"vector_search_ann('{name}','v',[1,0],'l2',1)"
    assert cells(f'SELECT id FROM {source} WHERE id>=2 ORDER BY _distance LIMIT 2') == [['2'], ['3']]
    assert cells(f'SELECT id FROM {source} WHERE id>=2 ORDER BY _distance LIMIT 1 OFFSET 1') == [['3']]
    assert cells(f'SELECT id FROM {source} ORDER BY _distance LIMIT 0') == []
    for sql in [f'SELECT * FROM {source}', f'SELECT count(*) FROM {source}',
                f'SELECT id FROM {source} ORDER BY id LIMIT 2',
                f'SELECT id FROM {source} ORDER BY _distance,id LIMIT 2',
                f'SELECT id FROM {source} WHERE _distance<3 ORDER BY _distance LIMIT 2']:
        call(sql, fail=True)
    assert cells(f"SELECT id FROM vector_search_ann('{name}','v',[1,0],2,'l2',1) WHERE id>=2 ORDER BY _distance") == [['2']]
    call(f"INSERT INTO {name} VALUES(5,'rust new',[1.5,0])", True)
    call(f'DELETE FROM {name} WHERE id=2', True)
    assert cells(f'SELECT id FROM {source} WHERE id>=2 ORDER BY _distance LIMIT 2') == [['5'], ['3']]
    current = cells(f'SELECT id,_score FROM {fts} ORDER BY _score DESC,id')
    assert cells(f'SELECT id,_score FROM {fts} WHERE id>=3 ORDER BY _score DESC,id') == [r for r in current if int(r[0])>=3]
    assert cells(f'SELECT count(*) FROM {fts}') == [['3']]
    records = [json.loads(line.split('LANCE_VECTOR ', 1)[1])
               for line in args.executor_log.read_text().splitlines()
               if 'LANCE_VECTOR ' in line and name in line]
    bound = [r for r in records if r.get('sql_bounded_ann')]
    assert len(bound) == 3 and all(not r['exact'] and r['prefilter'] and r['task'] for r in bound), records
    assert any(not r.get('sql_bounded_ann') and not r['exact'] for r in records), records
    print(f'PASS: FTS SQL score preservation; {len(bound)} native SQL-bounded ANN scans on workers {sorted({r["pid"] for r in bound})}; invalid planning shapes rejected, legacy preserved, append/delete visible')
finally:
    call(f'DROP TABLE IF EXISTS {name}', True)
