#!/usr/bin/env python3
"""Explicit vector prefilters through Flight SQL → Ballista → Lance; no API calls.

Use FLIGHT_SQL_URI for a matching isolated cluster. Only unique test objects
are created/unregistered. --executor-log checks native worker diagnostics.
"""
import argparse
import json
import os
from pathlib import Path
import subprocess
import uuid

parser = argparse.ArgumentParser()
parser.add_argument("--executor-log", type=Path)
args = parser.parse_args()
client = Path(__file__).resolve().parents[3] / "target/debug/client-cli"
name = "vector_filter_" + uuid.uuid4().hex[:12]


def call(sql, update=False, fails=False):
    result = subprocess.run([str(client), *(["--update"] if update else []), sql],
                            env={k: v for k, v in os.environ.items() if k != "ERICA_REQUEST_ID"},
                            capture_output=True, text=True, timeout=90)
    assert (result.returncode != 0) if fails else (result.returncode == 0), result.stdout + result.stderr
    return result.stdout


def cells(sql):
    return [[c.strip() for c in line.strip().strip("|").split("|")]
            for line in call(sql).splitlines() if line.strip().startswith("|")][1:]


def search(ann=False, predicate="category = 'engineering'", suffix="ORDER BY _distance,id"):
    escaped = predicate.replace("'", "''")
    function = "vector_search_ann" if ann else "vector_search"
    probes = ",1" if ann else ""
    return cells(f"SELECT id,_distance FROM {function}('{name}','v',[1,0],2,'l2'{probes},'{escaped}') {suffix}")


try:
    call(f"CREATE TABLE {name} (id BIGINT, category VARCHAR, v REAL[2])", update=True)
    call(f"INSERT INTO {name} VALUES (1,'other',[1,0]),(2,'other',[0.9,0]),(3,'engineering',[0,1]),(4,'engineering',[-1,0]),(5,NULL,[1,0])", update=True)
    assert cells(f"SELECT id FROM vector_search('{name}','v',[1,0],2,'l2') WHERE category='engineering'") == []
    assert search() == [["3", "2.0"], ["4", "4.0"]]
    call(f"CREATE INDEX {name}_idx ON {name} USING IVF_FLAT(v) WITH (num_partitions=1,metric='l2')", update=True)
    for ann in (False, True):
        assert search(ann) == [["3", "2.0"], ["4", "4.0"]]
        assert search(ann, "false") == []
        assert search(ann, "category IS NULL") == [["5", "0.0"]]
    call(f"INSERT INTO {name} VALUES (6,'engineering',[1,0])", update=True)
    call(f"DELETE FROM {name} WHERE id=3", update=True)
    for ann in (False, True):
        assert search(ann) == [["6", "0.0"], ["4", "4.0"]]
        assert search(ann, "id=999") == []
        # Outer WHERE is still post-top-k, not an implicit additional prefilter.
        assert search(ann, suffix="WHERE id=1") == []
    for predicate in ("unknown_col=1", "_distance<1", "id", "id=1; DELETE FROM x", "random()>0", "id=(SELECT 1)"):
        escaped = predicate.replace("'", "''")
        call(f"SELECT * FROM vector_search('{name}','v',[1,0],2,'l2','{escaped}')", fails=True)
    if args.executor_log:
        records = [json.loads(line.split("LANCE_VECTOR ", 1)[1])
                   for line in args.executor_log.read_text().splitlines()
                   if "LANCE_VECTOR " in line and name in line]
        filtered = [r for r in records if r.get("prefilter")]
        assert len(filtered) == 13, filtered
        assert all(r["task"] for r in filtered), filtered
        assert {r["exact"] for r in filtered} == {True, False}, filtered
        print(f"Verified {len(filtered)} filtered native scans on workers {sorted({r['pid'] for r in filtered})}")
    print("PASS: pre-top-k exact/ANN subsets, quoted strings, NULLs, empty matches, indexed+unindexed rows, deletes, postfilters and invalid predicates")
finally:
    call(f"DROP TABLE IF EXISTS {name}", update=True)
