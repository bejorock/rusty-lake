#!/usr/bin/env python3
"""Exact vector search through Flight SQL → Ballista → Lance (no embedding API).

Use a matching isolated cluster: FLIGHT_SQL_URI=... python3 .../vector.py.
Creates/drops only a unique table. --executor-log verifies actual worker scans.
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
CLIENT = Path(__file__).resolve().parents[3] / "target/debug/client-cli"
name = "vector_" + uuid.uuid4().hex[:12]


def call(sql, *, update=False, fails=False):
    result = subprocess.run(
        [str(CLIENT), *(["--update"] if update else []), sql],
        env={k: v for k, v in os.environ.items() if k != "ERICA_REQUEST_ID"},
        text=True, capture_output=True, timeout=90,
    )
    if fails:
        assert result.returncode != 0, result.stdout
        return result.stdout + result.stderr
    assert result.returncode == 0, result.stdout + result.stderr
    return result.stdout


def cells(sql):
    lines = call(sql).splitlines()
    return [[c.strip() for c in line.strip().strip("|").split("|")]
            for line in lines if line.strip().startswith("|")][1:]


def search(metric="l2", k=10, suffix="ORDER BY _distance,id"):
    return cells(f"SELECT id,_distance FROM vector_search('erica.public.{name}','v',[1.0,0.0],{k},'{metric}') {suffix}")


try:
    call(f"CREATE TABLE {name} (id BIGINT, v REAL[2])", update=True)
    assert search() == []
    # Separate appends produce multiple fragments. One NULL vector is skipped.
    call(f"INSERT INTO {name} VALUES (1,[1.0,0.0]),(2,[0.0,1.0]),(3,[-1.0,0.0])", update=True)
    call(f"INSERT INTO {name} VALUES (4,[2.0,0.0]),(5,NULL)", update=True)
    for metric, expected in [
        ("l2", [(1, 0.0), (4, 1.0), (2, 2.0), (3, 4.0)]),
        ("cosine", [(1, 0.0), (4, 0.0), (2, 1.0), (3, 2.0)]),
        ("dot", [(4, -1.0), (1, 0.0), (2, 1.0), (3, 2.0)]),
    ]:
        actual = [(int(i), float(d)) for i, d in search(metric)]
        assert actual == expected, (metric, actual)
    assert search(k=2) == [["1", "0.0"], ["4", "1.0"]]
    assert search(k=2, suffix="WHERE id=2") == []  # NOT prefilter top-k
    assert search(k=4, suffix="ORDER BY _distance,id LIMIT 1") == [["1", "0.0"]]
    assert cells(f"SELECT COUNT(*) FROM vector_search('{name}','v',[1,0],10)") == [["4"]]
    assert cells(f"SELECT s.id FROM vector_search('{name}','v',[1,0],2) s JOIN {name} p ON s.id=p.id ORDER BY s.id") == [["1"], ["4"]]
    for bad in ["[1],2", "[1,NULL],2", "[1,0],0", "[1,0],2,'bad'", "[0,0],2,'cosine'"]:
        call(f"SELECT * FROM vector_search('{name}','v',{bad})", fails=True)
    call(f"INSERT INTO {name} VALUES (6,[1.0,0.0])", update=True)
    call(f"DELETE FROM {name} WHERE id=1", update=True)
    assert search(k=1) == [["6", "0.0"]]
    if args.executor_log:
        records = [json.loads(line.split("LANCE_VECTOR ", 1)[1])
                   for line in args.executor_log.read_text().splitlines()
                   if "LANCE_VECTOR " in line and name in line]
        assert len(records) >= 8, records
        assert all(r["exact"] is True and r["task"] for r in records), records
        print(f"Verified {len(records)} native exact scans on worker PIDs {sorted({r['pid'] for r in records})}")
    print("PASS: exact L2/cosine/dot, empty/null rows, multi-fragment top-k, postfilter/limit/join/count, append/delete and validation")
finally:
    call(f"DROP TABLE IF EXISTS {name}", update=True)
