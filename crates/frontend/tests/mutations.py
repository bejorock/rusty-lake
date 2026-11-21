"""Standard Flight SQL INSERT/DELETE with worker-side execution evidence.

uv run --no-project --with adbc-driver-flightsql --with pyarrow python \
  crates/frontend/tests/mutations.py --executor-log PATH --executor-log PATH
Creates isolated tables; never mutates an existing user table.
"""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time
import uuid
import urllib.request

import adbc_driver_flightsql.dbapi as db
import pyarrow as pa

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--flight", default="grpc://127.0.0.1:50060")
parser.add_argument("--scheduler", default="http://127.0.0.1:51050")
parser.add_argument("--executor-log", type=Path, action="append", required=True)
args = parser.parse_args()
assert len(set(args.executor_log)) >= 2
name = "mutation_" + uuid.uuid4().hex[:12]
source, target = name + "_source", name + "_target"
cli = str(Path("target/debug/client-cli").resolve())
env = {**os.environ, "FLIGHT_SQL_URI": args.flight.replace("grpc://", "http://")}


def rust(*arguments):
    result = subprocess.run([cli, *arguments], env=env, capture_output=True, text=True, timeout=120)
    assert result.returncode == 0, (arguments, result.stderr)
    return result.stdout


def offsets():
    return {p: p.stat().st_size for p in args.executor_log}


def evidence(starts, marker, expected_rows, multi_scan=False):
    deadline = time.monotonic() + 10
    found = []
    scans = []
    while time.monotonic() < deadline:
        found, scans = [], []
        for path, start in starts.items():
            with path.open() as log:
                log.seek(start)
                for line in log:
                    if "LANCE_MUTATION " in line:
                        event = json.loads(line.split("LANCE_MUTATION ", 1)[1])
                        if event["uri"].endswith("$" + target):
                            found.append(event)
                    if "LANCE_SCAN " in line:
                        event = json.loads(line.split("LANCE_SCAN ", 1)[1])
                        if event["uri"].endswith("$" + source):
                            scans.append(event)
        if found and (not multi_scan or len(scans) >= 9):
            break
        time.sleep(0.1)
    assert len(found) == 1 and found[0]["rows"] == expected_rows, found
    job = re.search(r"TID \d+ ([^/]+)/", found[0]["task"]).group(1)
    assert found[0]["pid"] != os.getpid() and not found[0]["replayed"]
    with urllib.request.urlopen(args.scheduler + "/api/jobs", timeout=10) as response:
        jobs = json.load(response)
    record = next(j for j in jobs if j["job_id"] == job)
    assert record["status"] == "Completed", record
    if multi_scan:
        assert len(scans) == 9 and len({s["fragment"] for s in scans}) == 9, scans
        assert len({s["pid"] for s in scans}) >= 2, scans
        assert {re.search(r"TID \d+ ([^/]+)/", s["task"]).group(1) for s in scans} == {job}
        assert sum(s["rows"] for s in scans) == 8500
    print(json.dumps({"operation": marker, "job": job, "coordinator_pid": found[0]["pid"], "rows": expected_rows, "source_worker_pids": sorted({s["pid"] for s in scans})}))


with db.connect(args.flight, autocommit=True) as connection:
    with connection.cursor() as cursor:
        def update(sql):
            cursor.adbc_prepare(sql)
            return cursor.adbc_statement.execute_update()

        def query(sql):
            cursor.execute(sql)
            return cursor.fetch_arrow_table().to_pylist()

        def reject(sql):
            try:
                update(sql)
            except db.Error:
                return
            raise AssertionError("Must reject: " + sql)

        try:
            update(f"CREATE TABLE {target} (id BIGINT NOT NULL, label VARCHAR)")
            starts = offsets()
            assert "Affected rows: 3" in rust("--update", f"INSERT INTO {target} VALUES (1,'a'),(2,NULL),(3,'b')")
            evidence(starts, "INSERT VALUES", 3)
            assert query(f"SELECT * FROM {target} ORDER BY id") == [{"id": 1, "label": "a"}, {"id": 2, "label": None}, {"id": 3, "label": "b"}]
            starts = offsets()
            assert update(f"DELETE FROM {target} WHERE label IS NULL OR id=3") == 2
            evidence(starts, "DELETE predicate", 2)
            assert query(f"SELECT * FROM {target}") == [{"id": 1, "label": "a"}]
            with tempfile.NamedTemporaryFile(suffix=".arrow") as upload:
                schema = pa.schema([("id", pa.int64()), ("label", pa.string())])
                with pa.ipc.new_stream(upload, schema) as writer:
                    for start in range(0, 8500, 500):
                        writer.write_batch(pa.record_batch([list(range(start, start + 500)), ["source"] * 500], schema=schema))
                upload.flush()
                rust("--ingest", source, upload.name, "1000")
            starts = offsets()
            assert update(f"INSERT INTO {target} (label,id) SELECT label,id+100 FROM {source}") == 8500
            evidence(starts, "INSERT SELECT", 8500, multi_scan=True)
            assert query(f"SELECT COUNT(*) AS n, COUNT(DISTINCT id) AS distinct_ids, SUM(id) AS total FROM {target}") == [{"n": 8501, "distinct_ids": 8501, "total": 36970751}]
            # Frontend planning rejections must not change versions. Runtime
            # null/cast failures are covered locally: after submission they may
            # intentionally leave a durable pending barrier, so do not inject
            # those failures into this reusable live destination.
            version = query(f"SELECT version FROM erica.system.tables WHERE table_name='{target}'")[0]["version"]
            for sql in [f"INSERT INTO {target} VALUES (99,'x') RETURNING id", f"INSERT INTO {target} VALUES (99,'x') ON CONFLICT DO NOTHING", f"DELETE FROM {target} WHERE id=1 RETURNING id", f"DELETE FROM {target} WHERE missing=1", f"UPDATE {target} SET id=0", f"ALTER TABLE {target} ADD COLUMN extra INT"]:
                reject(sql)
            assert query(f"SELECT version FROM erica.system.tables WHERE table_name='{target}'")[0]["version"] == version
            starts = offsets()
            assert update(f"DELETE FROM {target} WHERE id < 0") == 0
            evidence(starts, "DELETE no match", 0)
            starts = offsets()
            assert update(f"INSERT INTO {target} SELECT * FROM {source} WHERE id < 0") == 0
            evidence(starts, "INSERT empty", 0)
            starts = offsets()
            assert update(f"DELETE FROM {target}") == 8501
            evidence(starts, "DELETE all", 8501)
            starts = offsets()
            assert update(f"INSERT INTO {target} (id) VALUES (42)") == 1
            evidence(starts, "INSERT partial columns", 1)
            assert query(f"SELECT * FROM {target}") == [{"id": 42, "label": None}]
            print("PASS: SQL parsing/planning, standard native/prepared Flight SQL updates, Ballista jobs, worker commits, multi-executor INSERT SELECT, counts/nulls/rejections/empty/delete-all")
        finally:
            for table in [target, source]:
                update(f"DROP TABLE IF EXISTS {table}")
