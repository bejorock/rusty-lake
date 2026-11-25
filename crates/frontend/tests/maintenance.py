#!/usr/bin/env python3
"""Local Flight SQL sorted rewrite, then offline cleanup phases (no provider calls).
Keep fixtures between phases; caller must stop the isolated frontend before cleanup.
"""
import argparse
import json
import os
from pathlib import Path
import subprocess

parser = argparse.ArgumentParser()
parser.add_argument('phase', choices=['prepare', 'verify'])
args = parser.parse_args()
client = Path(__file__).resolve().parents[3] / 'target/debug/client-cli'
name = 'maintenance_verification'
env = {k: v for k, v in os.environ.items() if k != 'ERICA_REQUEST_ID'}

def call(sql, update=False, fails=False):
    r = subprocess.run([str(client), *(['--update'] if update else []), sql],
                       env=env, text=True, capture_output=True, timeout=120)
    assert (r.returncode != 0) if fails else r.returncode == 0, r.stdout+r.stderr
    return r.stdout

def cells(sql):
    return [[c.strip() for c in line.strip().strip('|').split('|')]
            for line in call(sql).splitlines() if line.strip().startswith('|')][1:]

if args.phase == 'prepare':
    call(f'CREATE TABLE {name} (id BIGINT, body VARCHAR)', True)
    call(f"INSERT INTO {name} VALUES (3,'z'),(2,'b')", True)
    call(f"INSERT INTO {name} VALUES (1,'a'),(4,NULL),(5,'delete')", True)
    call(f'DELETE FROM {name} WHERE id=5', True)
    call(f"CALL compact_table('{name}')", True)
    assert cells(f'SELECT COUNT(*) FROM {name}') == [['4']]
    call(f"CALL rewrite_table('{name}','body',2)", True)
    assert cells(f'SELECT id,body FROM {name} ORDER BY id') == [['1','a'],['2','b'],['3','z'],['4','']]
    # SQL without ORDER BY has no ordering guarantee across fragment tasks;
    # native physical row ordering is checked separately by the Rust tests.
    call(f"CALL rewrite_table('{name}','missing')", True, True)
    call(f'CREATE INDEX fts_body ON {name} USING INVERTED(body)', True)
    call(f"CALL rewrite_table('{name}','body')", True, True)
    call(f"CALL drop_fts_index('{name}','fts_body')", True)
    call(f"INSERT INTO {name} VALUES (6,'after')", True)
    assert cells(f'SELECT COUNT(*) FROM {name}') == [['5']]
    pending = cells("SELECT COUNT(*) FROM erica.system.write_operations WHERE state='pending'")
    assert pending == [['0']], pending
    print(json.dumps({'phase': 'prepare', 'passed': True, 'table': name}))
else:
    assert cells(f'SELECT id FROM {name} ORDER BY id') == [['1'],['2'],['3'],['4'],['6']]
    call(f"INSERT INTO {name} VALUES (7,'post cleanup')", True)
    assert cells(f'SELECT COUNT(*) FROM {name}') == [['6']]
    assert cells("SELECT COUNT(*) FROM erica.system.write_operations WHERE state='pending'") == [['0']]
    call(f'DROP TABLE {name}', True)
    print(json.dumps({'phase': 'verify', 'passed': True}))
