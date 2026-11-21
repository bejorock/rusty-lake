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
            assert query("SELECT catalog_name FROM information_schema.schemata WHERE schema_name='public' AND catalog_name='erica'") == [{"catalog_name": "erica"}]
            update(f"CREATE SCHEMA erica.{schema}")
            update(f"CREATE SCHEMA IF NOT EXISTS {schema}")
            reject(f"CREATE SCHEMA {schema}")
            for sql in ["CREATE SCHEMA system", "CREATE SCHEMA information_schema", "CREATE SCHEMA another.bad", "DROP SCHEMA public", f"DROP SCHEMA {schema} CASCADE", "CREATE SCHEMA bad AUTHORIZATION someone"]:
                reject(sql)
            # Identical table names in different real namespaces stay separate.
            update(f"CREATE TABLE erica.public.{table} (id BIGINT)")
            update(f"CREATE TABLE erica.{schema}.{table} (id BIGINT)")
            assert update(f"INSERT INTO {table} VALUES (1)") == 1
            assert update(f"INSERT INTO {schema}.{table} VALUES (2),(3)") == 2
            assert update(f"DELETE FROM erica.{schema}.{table} WHERE id=2") == 1
            assert query(f"SELECT p.id AS public_id, n.id AS namespaced_id FROM {table} p CROSS JOIN {schema}.{table} n") == [{"public_id": 1, "namespaced_id": 3}]
            reject(f"DROP SCHEMA {schema}")
            assert query(f"SELECT table_schema, table_name FROM erica.system.tables WHERE table_name='{table}' ORDER BY table_schema") == [{"table_schema": s, "table_name": table} for s in sorted(["public", schema])]
            # ADBC metadata uses namespace names, not a hardcoded public result.
            objects = connection.adbc_get_objects(depth="all", catalog_filter="erica", db_schema_filter=schema, table_name_filter=table).read_all().to_pylist()
            schemas = objects[0]["catalog_db_schemas"]
            assert objects[0]["catalog_name"] == "erica" and len(schemas) == 1, objects
            assert schemas[0]["db_schema_name"] == schema, objects
            assert schemas[0]["db_schema_tables"][0]["table_name"] == table, objects
            assert query(f"SELECT column_name FROM information_schema.columns WHERE table_schema='{schema}' AND table_name='{table}'") == [{"column_name": "id"}]
            # Native client qualified ingestion passes catalog/schema as standard fields.
            with tempfile.NamedTemporaryFile(suffix=".arrow") as upload:
                with pa.ipc.new_stream(upload, pa.schema([("id", pa.int64())])) as writer:
                    writer.write_table(pa.table({"id": [10, 11]}))
                upload.flush()
                result = subprocess.run([cli, "--ingest", f"erica.{schema}.uploaded", upload.name, "1000"], env=env, capture_output=True, text=True, timeout=120)
                assert result.returncode == 0, result.stderr
                assert query(f"SELECT * FROM {schema}.uploaded ORDER BY id") == [{"id": 10}, {"id": 11}]
            reject(f"CREATE TABLE missing_namespace.{table} (id BIGINT)")
            reject(f"CREATE TABLE lance.public.{table} (id BIGINT)")
            update(f"DROP TABLE {schema}.uploaded")
            update(f"DROP TABLE {schema}.{table}")
            update(f"DROP SCHEMA {schema}")
            update(f"DROP SCHEMA IF EXISTS {schema}")
            assert query(f"SELECT * FROM {table}") == [{"id": 1}]
            print("PASS: erica/public defaults, persisted-schema DDL, isolation, qualified queries/worker mutations/ingestion, Flight SQL metadata, reserved/nonempty rejection")
        finally:
            for sql in [f"DROP TABLE IF EXISTS {schema}.uploaded", f"DROP TABLE IF EXISTS {schema}.{table}", f"DROP TABLE IF EXISTS public.{table}", f"DROP SCHEMA IF EXISTS {schema}"]:
                try:
                    update(sql)
                except db.Error:
                    pass  # Namespace may already have been removed above.
