#!/usr/bin/env python3
"""Manual compaction through Flight SQL/Ballista. Matching binaries required.
Creates/drops only a unique table. No embedding/provider calls.
"""
import json
import os
from pathlib import Path
import subprocess
import uuid

client = Path(__file__).resolve().parents[3] / 'target/debug/client-cli'
name = 'compact_' + uuid.uuid4().hex[:12]
env = {k: v for k, v in os.environ.items() if k != 'ERICA_REQUEST_ID'}

def call(sql, update=False, fails=False):
    result = subprocess.run([str(client), *(['--update'] if update else []), sql],
                            env=env, text=True, capture_output=True, timeout=120)
    assert (result.returncode != 0) if fails else result.returncode == 0, result.stdout + result.stderr
    return result.stdout

def cells(sql):
    return [[c.strip() for c in line.strip().strip('|').split('|')]
            for line in call(sql).splitlines() if line.strip().startswith('|')][1:]

def state():
    return cells(f"SELECT version,fragments FROM erica.system.tables WHERE table_name='{name}'")[0]

try:
    call(f'CREATE TABLE {name} (id BIGINT, body VARCHAR)', True)
    call(f"INSERT INTO {name} VALUES (1,'keep')", True)
    call(f"INSERT INTO {name} VALUES (2,'remove'),(3,'keep')", True)
    call(f'DELETE FROM {name} WHERE id=2', True)
    before = state()
    assert int(before[1]) == 2, before
    call(f"CALL compact_table('erica.public.{name}', 1000000)", True)
    after = state()
    assert after == [str(int(before[0]) + 1), '1'], (before, after)
    assert cells(f'SELECT id FROM {name} ORDER BY id') == [['1'], ['3']]
    call(f"CALL compact_table('{name}')", True)  # recoverable successful no-op
    assert state() == [str(int(after[0]) + 1), '1']
    call(f'CREATE INDEX idx ON {name} USING INVERTED(body)', True)
    indexed = state()
    call(f"CALL compact_table('{name}')", True, fails=True)
    assert state() == indexed
    # Frontend preflight rejection must not leave a pending write barrier.
    call(f"INSERT INTO {name} VALUES (4,'still writable')", True)
    assert cells(f'SELECT COUNT(*) FROM {name}') == [['3']]
    print(json.dumps({'passed': True, 'table': name, 'before': before, 'after': after}))
finally:
    call(f'DROP TABLE IF EXISTS {name}', True)
