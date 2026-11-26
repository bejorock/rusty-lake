"""Persistent Lance namespaces exposed through standard Flight SQL schemas.

uv run --no-project --with adbc-driver-flightsql --with pyarrow python \
  crates/frontend/tests/namespaces.py
Creates and cleans up only unique test schemas/tables.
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
database = "namespace_db_" + uuid.uuid4().hex[:12]
schema = "namespace_" + uuid.uuid4().hex[:12]
table = "events_" + uuid.uuid4().hex[:12]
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
            update(f'CREATE DATABASE {database}')
            assert query(f"SELECT catalog_name FROM information_schema.schemata WHERE schema_name='public' AND catalog_name='{database}'") == [{"catalog_name": database}]
            update(f"CREATE SCHEMA {database}.{schema}")
            update(f"CREATE SCHEMA IF NOT EXISTS {database}.{schema}")
            reject(f"CREATE SCHEMA {database}.{schema}")
            for sql in [f"CREATE SCHEMA {database}.system", f"CREATE SCHEMA {database}.information_schema", "CREATE SCHEMA another.bad", f"DROP SCHEMA {database}.{schema} CASCADE", f"CREATE SCHEMA {database}.bad AUTHORIZATION someone"]:
                reject(sql)
            # Identical table names in different real namespaces stay separate.
            update(f"CREATE TABLE {database}.public.{table} (id BIGINT)")
            update(f"CREATE TABLE {database}.{schema}.{table} (id BIGINT)")
            assert update(f"INSERT INTO {database}.public.{table} VALUES (1)") == 1
            assert update(f"INSERT INTO {database}.{schema}.{table} VALUES (2),(3)") == 2
            assert update(f"DELETE FROM {database}.{schema}.{table} WHERE id=2") == 1
            assert query(f"SELECT p.id AS public_id, n.id AS namespaced_id FROM {database}.public.{table} p CROSS JOIN {database}.{schema}.{table} n") == [{"public_id": 1, "namespaced_id": 3}]
            reject(f"DROP SCHEMA {database}.public")
            reject(f"DROP SCHEMA {database}.{schema}")
            assert query(f"SELECT table_schema, table_name FROM {database}.system.tables WHERE table_name='{table}' ORDER BY table_schema") == [{"table_schema": s, "table_name": table} for s in sorted(["public", schema])]
            # ADBC metadata uses namespace names, not a hardcoded public result.
            objects = connection.adbc_get_objects(depth="all", catalog_filter=database, db_schema_filter=schema, table_name_filter=table).read_all().to_pylist()
            schemas = objects[0]["catalog_db_schemas"]
            assert objects[0]["catalog_name"] == database and len(schemas) == 1, objects
            assert schemas[0]["db_schema_name"] == schema, objects
            assert schemas[0]["db_schema_tables"][0]["table_name"] == table, objects
            assert query(f"SELECT column_name FROM information_schema.columns WHERE table_schema='{schema}' AND table_name='{table}'") == [{"column_name": "id"}]
            # Native client qualified ingestion passes catalog/schema as standard fields.
            with tempfile.NamedTemporaryFile(suffix=".arrow") as upload:
                with pa.ipc.new_stream(upload, pa.schema([("id", pa.int64())])) as writer:
                    writer.write_table(pa.table({"id": [10, 11]}))
                upload.flush()
                result = subprocess.run([cli, "--ingest", f"{database}.{schema}.uploaded", upload.name, "1000"], env=env, capture_output=True, text=True, timeout=120)
                assert result.returncode == 0, result.stderr
                assert query(f"SELECT * FROM {database}.{schema}.uploaded ORDER BY id") == [{"id": 10}, {"id": 11}]
            reject(f"CREATE TABLE missing_namespace.{table} (id BIGINT)")
            reject(f"CREATE TABLE lance.public.{table} (id BIGINT)")
            update(f"DROP TABLE {database}.{schema}.uploaded")
            update(f"DROP TABLE {database}.{schema}.{table}")
            update(f"DROP SCHEMA {database}.{schema}")
            update(f"DROP SCHEMA IF EXISTS {database}.{schema}")
            assert query(f"SELECT * FROM {database}.public.{table}") == [{"id": 1}]
            print("PASS: explicit legacy database/schema DDL, isolation, qualified queries/worker mutations/ingestion, Flight SQL metadata, reserved/nonempty rejection")
        finally:
            for sql in [f"DROP TABLE IF EXISTS {database}.{schema}.uploaded", f"DROP TABLE IF EXISTS {database}.{schema}.{table}", f"DROP TABLE IF EXISTS {database}.public.{table}", f"DROP SCHEMA IF EXISTS {database}.{schema}", f"DROP DATABASE IF EXISTS {database}"]:
                try:
                    update(sql)
                except db.Error:
                    pass  # Namespace may already have been removed above.
