"""Flight SQL-only end-to-end test; no REST or client-side storage credentials.

uv run --no-project --with adbc-driver-flightsql --with pyarrow python \
  crates/frontend/tests/flight_sql.py --executor-log PATH --executor-log PATH
Uses the official Rust Flight SQL client via target/debug/client-cli for ingest
options. ADBC verifies interoperability, prepared DDL, metadata and ingestion.
Creates unique tables and deletes only those tables afterward.
"""
import argparse
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import tempfile
import time
import uuid

import adbc_driver_flightsql.dbapi as db
import pyarrow as pa

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--flight", default="grpc://127.0.0.1:50060")
parser.add_argument("--executor-log", type=Path, action="append", default=[])
args = parser.parse_args()
prefix = "flight_" + uuid.uuid4().hex[:12]
names = [prefix + suffix for suffix in ["_bulk", "_empty", "_adbc", "_invalid"]]
name, empty, adbc, invalid = names
cli = str(Path("target/debug/client-cli").resolve())
env = {**os.environ, "FLIGHT_SQL_URI": args.flight.replace("grpc://", "http://")}


def rust(*arguments, success=True):
    result = subprocess.run([cli, *arguments], env=env, capture_output=True, text=True, timeout=120)
    assert (result.returncode == 0) == success, (arguments, result.stdout, result.stderr)
    return result.stdout


with db.connect(args.flight, autocommit=True) as connection:
    with connection.cursor() as cursor:
        def query(sql):
            cursor.execute(sql)
            return cursor.fetch_arrow_table()

        def update(sql):
            cursor.adbc_prepare(sql)
            return cursor.adbc_statement.execute_update()

        def reject(sql):
            try:
                update(sql)
            except db.Error:
                return
            raise AssertionError("Expected rejection: " + sql)

        try:
            # ADBC prepares DDL before calling PreparedStatementUpdate.
            update(f"CREATE TABLE {empty} (id BIGINT NOT NULL, label VARCHAR)")
            update(f"CREATE TABLE IF NOT EXISTS {empty} (id BIGINT)")
            assert query(f"SELECT * FROM {empty}").num_rows == 0
            assert len(query(f"SELECT * FROM system.tables WHERE table_name='{empty}'").to_pylist()) == 1
            reject(f"CREATE TABLE {empty} (id BIGINT)")
            for sql in [f"CREATE OR REPLACE TABLE {empty} (id BIGINT)", f"DROP TABLE {empty} CASCADE", f"CREATE TABLE {invalid} AS SELECT 1", f"CREATE TABLE {invalid} (id BIGINT DEFAULT 1)", f"CREATE TABLE {invalid} (id BIGINT PRIMARY KEY)", f"UPDATE {empty} SET id=1", f"ALTER TABLE {empty} ADD COLUMN extra INT", "SET datafusion.execution.target_partitions=2"]:
                reject(sql)
            # Native StatementUpdate (distinct from ADBC's prepared path).
            rust("--update", f"DROP TABLE {empty}")
            rust("--update", f"DROP TABLE IF EXISTS {empty}")
            # Interoperability: ADBC's standard ingestion creates a Lance table.
            assert cursor.adbc_ingest(adbc, pa.table({"id": [1, 2], "label": ["a", None]}), mode="create") == 2
            assert query(f"SELECT * FROM {adbc} ORDER BY id").to_pylist() == [{"id": 1, "label": "a"}, {"id": 2, "label": None}]
            for mode in ["create", "append", "replace"]:
                try:
                    cursor.adbc_ingest(adbc, pa.table({"id": [3], "label": ["c"]}), mode=mode)
                except db.Error:
                    pass
                else:
                    raise AssertionError("Must reject existing/unsupported ingest mode: " + mode)
            assert query(f"SELECT COUNT(*) AS n FROM {adbc}").to_pylist() == [{"n": 2}]
            # >16 MiB in reasonably sized batches, nine fragments from 8500 rows.
            schema = pa.schema([("id", pa.int64()), ("kind", pa.string()), ("payload", pa.string())])
            with tempfile.NamedTemporaryFile(suffix=".arrow") as upload:
                with pa.ipc.new_stream(upload, schema) as writer:
                    for start in range(0, 8500, 500):
                        ids = list(range(start, start + 500))
                        writer.write_batch(pa.record_batch([ids, [None if i % 2 else "even" for i in ids], ["x" * 2048] * 500], schema=schema))
                upload.flush()
                assert upload.tell() > 16 * 1024 * 1024
                assert "Ingested rows: 8500" in rust("--ingest", name, upload.name, "1000")
                rust("--ingest", name, upload.name, "1000", success=False)
                rust("--ingest", invalid, upload.name, "0", success=False)
            storage = query(f"SELECT version, fragments FROM system.tables WHERE table_name='{name}'").to_pylist()
            assert storage == [{"version": 1, "fragments": 9}], storage
            objects = connection.adbc_get_objects(depth="all", catalog_filter="__erica_root", db_schema_filter="__root", table_name_filter=name).read_all().to_pylist()
            assert name in str(objects) and "payload" in str(objects), objects
            offsets = {path: path.stat().st_size for path in args.executor_log}
            assert query(f"SELECT COUNT(*) AS n, COUNT(DISTINCT id) AS unique_ids, SUM(id) AS total FROM {name}").to_pylist() == [{"n": 8500, "unique_ids": 8500, "total": 36120750}]
            if offsets:
                assert len(offsets) >= 2
                deadline = time.monotonic() + 10
                scans = []
                while len(scans) < 9 and time.monotonic() < deadline:
                    scans = []
                    for path, offset in offsets.items():
                        with path.open() as log:
                            log.seek(offset)
                            scans += [json.loads(line.split("LANCE_SCAN ", 1)[1]) for line in log if "LANCE_SCAN " in line]
                    if len(scans) < 9:
                        time.sleep(0.1)
                assert len(scans) == 9 and len({s["fragment"] for s in scans}) == 9, scans
                assert len({s["pid"] for s in scans}) >= 2
                jobs = {re.search(r"TID \d+ ([^/]+)/", s["task"]).group(1) for s in scans}
                assert len(jobs) == 1 and {s["version"] for s in scans} == {1}
                assert sum(s["rows"] for s in scans) == 8500
                print("Distributed Flight SQL job:", next(iter(jobs)), "workers:", sorted({s["pid"] for s in scans}))
            assert query(f"SELECT id,kind FROM __erica_root.__root.{name} WHERE id < 3 ORDER BY id").to_pylist() == [{"id": 0, "kind": "even"}, {"id": 1, "kind": None}, {"id": 2, "kind": "even"}]
            assert query(f"SELECT COUNT(*) AS n FROM {name} a JOIN {name} b ON a.id=b.id WHERE a.id<100").to_pylist() == [{"n": 100}]
            assert query(f"SELECT * FROM {name} WHERE id < 0").schema == schema
            typed = query("SELECT CAST(9007199254740993 AS BIGINT) AS exact, CAST(1.25 AS DECIMAL(10,2)) AS amount")
            assert typed.column(0)[0].as_py() == 9007199254740993 and pa.types.is_decimal(typed.schema.field(1).type)
            cursor.execute(f"SELECT * FROM {name}")
            assert sum(batch.num_rows for batch in cursor.fetch_record_batch()) == 8500
            # Default REST listener must be gone, not just /query removed.
            with socket.socket() as sock:
                assert sock.connect_ex(("127.0.0.1", 8080)) != 0, "Unexpected REST listener"
            print("PASS: Flight SQL-only standard DDL, metadata, >16MiB ingest/options, ADBC ingestion, duplicates/unsafe operations rejected, typed streaming and distributed queries; no REST")
        finally:
            for table in names:
                update(f"DROP TABLE IF EXISTS {table}")
