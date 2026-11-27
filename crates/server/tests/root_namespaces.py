"""Run against a fresh disposable Flight SQL warehouse, before/after restart."""

import argparse
import os
import pathlib
import subprocess
import tempfile
import uuid

import pyarrow as pa
from adbc_driver_flightsql import dbapi


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('phase', choices=['before', 'after'])
    parser.add_argument('--uri', required=True)
    parser.add_argument('--client', type=pathlib.Path, required=True)
    args = parser.parse_args()
    env = dict(os.environ, FLIGHT_SQL_URI=args.uri.replace('grpc://', 'http://'))

    def cli(*command, request_id=None, succeeds=True):
        call_env = dict(env)
        call_env.pop('ERICA_REQUEST_ID', None)
        if request_id:
            call_env['ERICA_REQUEST_ID'] = request_id
        result = subprocess.run([str(args.client), *command], env=call_env,
                                capture_output=True, text=True, timeout=45)
        assert (result.returncode == 0) == succeeds, (command, result.stdout, result.stderr)
        return result.stdout

    def ddl(sql, **kwargs):
        return cli('--update', sql, **kwargs)

    with dbapi.connect(args.uri, autocommit=True) as connection:
        def rows(sql):
            with connection.cursor() as cursor:
                cursor.execute(sql)
                return cursor.fetchall()

        def schemas():
            return sorted((catalog['catalog_name'], schema['db_schema_name'])
                          for catalog in connection.adbc_get_objects(depth='db_schemas').read_all().to_pylist()
                          for schema in (catalog['catalog_db_schemas'] or []))

        if args.phase == 'before':
            assert schemas() == [('__erica_root', '__root')], schemas()
            assert rows('SELECT COUNT(*) FROM system.tables') == [(0,)]
            ddl('CREATE NAMESPACE north.archive', succeeds=False)
            ddl('CREATE NAMESPACE north')
            ddl('CREATE NAMESPACE north.sales')
            ddl('CREATE NAMESPACE north.sales.archive')
            ddl('CREATE TABLE north.orders (id BIGINT)')
            ddl('INSERT INTO north.orders VALUES (10)')
            cli('SELECT * FROM orders', succeeds=False)

            ddl('CREATE TABLE orders (id BIGINT)')
            ddl('INSERT INTO orders VALUES (20)')
            ddl('CREATE VIEW totals AS SELECT SUM(id)::BIGINT AS total FROM orders')
            ddl('CREATE VIEW north.sales.archive.root_totals AS SELECT total FROM totals', succeeds=False)
            ddl('CREATE VIEW north.sales.archive.root_totals AS SELECT id FROM orders')
            with tempfile.TemporaryDirectory() as temp:
                upload = pathlib.Path(temp) / 'orders.arrow'
                table = pa.table({'id': pa.array([30, 31], type=pa.int64())})
                with pa.ipc.new_stream(upload, table.schema) as writer:
                    writer.write_table(table)
                ident = str(uuid.uuid4())
                first = cli('--ingest', 'north.sales.archive.orders', str(upload), request_id=ident)
                assert first == cli('--ingest', 'north.sales.archive.orders', str(upload), request_id=ident)
            ddl('DELETE FROM north.sales.archive.orders WHERE id=31')
            ddl('INSERT INTO north.sales.archive.orders SELECT id + 12 FROM north.orders')
            ddl('DROP NAMESPACE north', succeeds=False)
            ddl('DROP TABLE orders', succeeds=False)
            ddl('CREATE TABLE north.sales.archive.texts (body VARCHAR)')
            ddl("INSERT INTO north.sales.archive.texts VALUES ('rust engine')")
            ddl('CREATE INDEX body_fts ON north.sales.archive.texts USING INVERTED (body)')
            assert rows("SELECT body FROM fts_search('north.sales.archive.texts','body','rust')") == [('rust engine',)]

        assert ('north', 'sales.archive') in schemas(), schemas()
        assert rows('SELECT total FROM totals') == [(20,)]
        assert rows('SELECT id FROM north.sales.archive.root_totals') == [(20,)]
        assert rows('SELECT id FROM north.orders') == [(10,)]
        assert rows('SELECT id FROM north.sales.archive.orders ORDER BY id') == [(22,), (30,)]
        assert rows('SELECT id FROM north."sales.archive".orders ORDER BY id') == [(22,), (30,)]
        assert rows('SELECT COUNT(*) FROM system.tables') == [(4,)]
        metadata = connection.adbc_get_objects(depth='all', catalog_filter='north',
                                               db_schema_filter='sales.archive').read_all().to_pylist()
        tables = [table for catalog in metadata for schema in catalog['catalog_db_schemas'] or []
                  for table in schema['db_schema_tables'] or []]
        assert {(t['table_name'], t['table_type']) for t in tables} == {
            ('orders', 'TABLE'), ('texts', 'TABLE'), ('root_totals', 'VIEW')}, tables
        if args.phase == 'after':
            for sql in [
                'DROP VIEW totals', 'DROP VIEW north.sales.archive.root_totals', 'DROP TABLE orders',
                'DROP TABLE north.orders', 'DROP TABLE north.sales.archive.orders',
                'DROP TABLE north.sales.archive.texts', 'DROP NAMESPACE north.sales.archive',
                'DROP NAMESPACE north.sales', 'DROP NAMESPACE north',
            ]:
                ddl(sql)
            assert schemas() == [('__erica_root', '__root')], schemas()
            assert rows('SELECT COUNT(*) FROM system.tables') == [(0,)]
            assert rows("SELECT COUNT(*) FROM system.write_operations WHERE state='pending'") == [(0,)]
        print(f'root namespace {args.phase}: passed')


if __name__ == '__main__':
    main()
