#!/usr/bin/env python3
"""Manual IVF_FLAT lifecycle through client Flight SQL and Ballista. No paid API.
Run against a matching cluster using FLIGHT_SQL_URI; --executor-log proves ANN.
"""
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
name = 'ann_' + uuid.uuid4().hex[:12]


def call(sql, update=False, fails=False):
    result = subprocess.run([str(client), *(['--update'] if update else []), sql],
                            env={k: v for k, v in os.environ.items() if k != 'ERICA_REQUEST_ID'},
                            text=True, capture_output=True, timeout=120)
    assert (result.returncode != 0) if fails else (result.returncode == 0), result.stdout + result.stderr
    return result.stdout


def cells(sql):
    return [[c.strip() for c in line.strip().strip('|').split('|')]
            for line in call(sql).splitlines() if line.strip().startswith('|')][1:]


def search():
    return cells(f"SELECT id,_distance FROM vector_search_ann('{name}','v',[1,0],2,'l2',1) ORDER BY _distance,id")


def coverage():
    return cells(f"SELECT indexed_rows,unindexed_rows FROM vector_indexes('{name}')")


try:
    call(f'CREATE TABLE {name} (id BIGINT, v REAL[2], body VARCHAR)', True)
    call(f"INSERT INTO {name} VALUES (1,[1,0],'rust'),(2,[0,1],'lance'),(3,[-1,0],'engine')", True)
    call(f"SELECT * FROM vector_search_ann('{name}','v',[1,0],2,'l2',1)", fails=True)
    call(f'CREATE INDEX v_idx ON {name} USING IVF_FLAT(v) WITH (num_partitions=1, metric=\'l2\')', True)
    assert coverage() == [['3','0']]
    assert search() == [['1','0.0'],['2','2.0']]
    # A metric mismatch must not silently masquerade as indexed search.
    call(f"SELECT * FROM vector_search_ann('{name}','v',[1,0],2,'cosine',1)", fails=True)
    call(f"INSERT INTO {name} VALUES (4,[1,0.1],'new')", True)
    assert coverage() == [['3','1']]
    assert [r[0] for r in search()] == ['1','4']  # native uncovered-row fallback
    call(f"CALL optimize_vector_index('{name}','v_idx')", True)
    assert coverage() == [['4','0']]
    call(f"CALL optimize_vector_index('{name}','v_idx')", True)  # recoverable no-op
    call(f'DELETE FROM {name} WHERE id=1', True)
    assert [r[0] for r in search()] == ['4','2']
    assert coverage() == [['3','0']]
    # Vector inspection excludes a coexisting text index.
    call(f'CREATE INDEX text_idx ON {name} USING INVERTED(body)', True)
    assert cells(f"SELECT index_name FROM vector_indexes('{name}')") == [['v_idx']]
    call(f"CALL drop_vector_index('{name}','v_idx')", True)
    assert coverage() == []
    assert cells(f"SELECT COUNT(*) FROM fts_indexes('{name}')") == [['1']]
    call(f"SELECT * FROM vector_search_ann('{name}','v',[1,0],2,'l2',1)", fails=True)
    assert cells(f"SELECT id FROM vector_search('{name}','v',[1,0],2) ORDER BY _distance,id") == [['4'],['2']]
    records = [json.loads(line.split('LANCE_VECTOR ',1)[1]) for line in args.executor_log.read_text().splitlines()
               if 'LANCE_VECTOR ' in line and name in line]
    assert sum(not r['exact'] for r in records) == 3, records
    assert all(r['task'] for r in records)
    print(json.dumps({'passed': True, 'table': name, 'ann_scans': 3, 'worker_pids': sorted({r['pid'] for r in records})}))
finally:
    call(f'DROP TABLE IF EXISTS {name}', True)
