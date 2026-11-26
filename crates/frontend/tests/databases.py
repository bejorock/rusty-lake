"""Multiple persistent databases through standard Flight SQL and Ballista.

uv run --no-project --with adbc-driver-flightsql --with pyarrow python \
  crates/frontend/tests/databases.py
Creates unique databases/tables and removes only those objects afterward.
"""
import argparse
import os
from pathlib import Path
import subprocess
import tempfile
import uuid

import adbc_driver_flightsql.dbapi as db
import pyarrow as pa

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--flight", default="grpc://127.0.0.1:50060")
args = parser.parse_args()
name = "database_" + uuid.uuid4().hex[:12]
other = name + "_other"
cli = str(Path("target/debug/client-cli").resolve())
env = {**os.environ, "FLIGHT_SQL_URI": args.flight.replace("grpc://", "http://")}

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
            update(f"CREATE DATABASE {name}")
            update(f"CREATE DATABASE IF NOT EXISTS {name}")
            # Exercise native StatementUpdate independently of ADBC prepared DDL.
            result = subprocess.run([cli, "--update", f"CREATE DATABASE {other}"], env=env, capture_output=True, text=True, timeout=120)
            assert result.returncode == 0, result.stderr
            reject(f"CREATE DATABASE {name}")
            # There is no protected default database in the root-first model.
            # Exercise restrictive drops only against fixtures owned by this test.
            for sql in ["CREATE DATABASE system", "CREATE DATABASE a.b", f"CREATE OR REPLACE DATABASE {name}", f"DROP DATABASE {name} CASCADE"]:
                reject(sql)
            update(f"CREATE SCHEMA {name}.analytics")
            update(f"CREATE TABLE {name}.public.events (id BIGINT)")
            update(f"CREATE TABLE {other}.public.events (id BIGINT)")
            assert update(f"INSERT INTO {name}.public.events VALUES (1),(2),(3)") == 3
            assert update(f"DELETE FROM {name}.public.events WHERE id=2") == 1
            # Insert-select is planned/executed by Ballista with cross-catalog scans.
            assert update(f"INSERT INTO {other}.public.events SELECT id*10 FROM {name}.public.events") == 2
            assert query(f"SELECT a.id AS first_id, b.id AS second_id FROM {name}.public.events a JOIN {other}.public.events b ON b.id=a.id*10 ORDER BY a.id") == [{"first_id": 1, "second_id": 10}, {"first_id": 3, "second_id": 30}]
            reject(f"DROP DATABASE {name}")
            # Standard Flight SQL catalog and schema filters work for both DBs.
            objects = connection.adbc_get_objects(depth="all", catalog_filter=name, db_schema_filter="public", table_name_filter="events").read_all().to_pylist()
            assert len(objects) == 1 and objects[0]["catalog_name"] == name, objects
            assert objects[0]["catalog_db_schemas"][0]["db_schema_tables"][0]["table_name"] == "events", objects
            catalogs = connection.adbc_get_objects(depth="catalogs").read_all().to_pylist()
            assert {name, other, "__erica_root"}.issubset({c["catalog_name"] for c in catalogs}), catalogs
            assert query(f"SELECT table_name FROM {name}.system.tables WHERE table_schema='public'") == [{"table_name": "events"}]
            assert query(f"SELECT catalog_name FROM information_schema.schemata WHERE schema_name='analytics' AND catalog_name='{name}'") == [{"catalog_name": name}]
            with tempfile.NamedTemporaryFile(suffix=".arrow") as upload:
                with pa.ipc.new_stream(upload, pa.schema([("id", pa.int64())])) as writer:
                    writer.write_table(pa.table({"id": [100, 200]}))
                upload.flush()
                result = subprocess.run([cli, "--ingest", f"{name}.analytics.uploaded", upload.name, "1000"], env=env, capture_output=True, text=True, timeout=120)
                assert result.returncode == 0, result.stderr
                assert query(f"SELECT SUM(id) AS total FROM {name}.analytics.uploaded") == [{"total": 300}]
            update(f"DROP TABLE {name}.analytics.uploaded")
            update(f"DROP TABLE {name}.public.events")
            # An empty user schema also blocks restrictive database deletion.
            reject(f"DROP DATABASE {name}")
            update(f"DROP SCHEMA {name}.analytics")
            update(f"DROP DATABASE {name}")
            update(f"DROP DATABASE IF EXISTS {name}")
            reject(f"DROP DATABASE {name}")
            assert query(f"SELECT COUNT(*) AS n FROM {other}.public.events") == [{"n": 2}]
            print("PASS: database creation/default public, standard catalog metadata, cross-database Ballista INSERT SELECT/DELETE/join, qualified ingestion, restrictive drops and isolation")
        finally:
            for sql in [f"DROP TABLE IF EXISTS {name}.analytics.uploaded", f"DROP TABLE IF EXISTS {name}.public.events", f"DROP TABLE IF EXISTS {other}.public.events", f"DROP SCHEMA IF EXISTS {name}.analytics", f"DROP DATABASE IF EXISTS {name}", f"DROP DATABASE IF EXISTS {other}"]:
                try:
                    update(sql)
                except db.Error:
                    pass  # Parent database/schema might already have been dropped.
