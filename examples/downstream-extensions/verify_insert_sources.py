"""Verify source-only policy for INSERT on a fresh, disposable TLS demo."""
import argparse
import json
import os
from pathlib import Path
import subprocess

from adbc_driver_flightsql import DatabaseOptions, dbapi

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('fixture', type=Path)
parser.add_argument('--psql', required=True, type=Path)
parser.add_argument('--evidence', required=True, type=Path)
args = parser.parse_args()
flag = args.fixture / 'read-policy'
ca = (args.fixture / 'tls/ca.crt').read_text()


def connect(user, password):
    return dbapi.connect('grpc+tls://localhost:59860', autocommit=True, db_kwargs={
        DatabaseOptions.TLS_ROOT_CERTS.value: ca, 'username': user, 'password': password,
    })


def update(conn, sql):
    with conn.cursor() as cur:
        cur.adbc_prepare(sql)
        return cur.adbc_statement.execute_update()


def direct_update(conn, sql):
    with conn.cursor() as cur:
        cur.adbc_statement.set_sql_query(sql)
        return cur.adbc_statement.execute_update()


def query(conn, sql):
    with conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchall()


def ledger():
    return subprocess.check_output([str(args.psql), '-XAt', '-v', 'ON_ERROR_STOP=1',
                                    '-h', '127.0.0.1', '-p', '59801', '-U', 'postgres', '-d', 'postgres',
                                    '-c', 'SELECT payload FROM erica_control.write_operations ORDER BY root_id,id'],
                                   text=True, env={'PATH': os.environ['PATH']})


def denied(action, expected):
    try:
        action()
    except dbapi.Error as error:
        assert expected.lower() in str(error).lower(), error
        assert 'fixture internal policy diagnostic' not in str(error), error
    else:
        raise AssertionError(f'Expected denial: {expected}')


assert not flag.exists(), 'Start with a fresh disposable fixture'
copy = 'INSERT INTO policy_data.copies SELECT id FROM policy_data.orders'
checks = []
with connect('demo_admin', 'fixture-password-1234') as admin:
    update(admin, 'CREATE NAMESPACE policy_data')
    update(admin, 'CREATE TABLE policy_data.orders (id BIGINT, body VARCHAR, vec REAL[2])')
    update(admin, 'CREATE TABLE policy_data.copies (id BIGINT)')
    update(admin, 'CREATE TABLE policy_data.ungranted (id BIGINT)')
    update(admin, 'CREATE TABLE policy_data.no_insert (id BIGINT)')
    update(admin, 'CREATE TABLE policy_data.no_select (id BIGINT)')
    update(admin, 'CREATE VIEW policy_data.order_ids AS SELECT id FROM policy_data.orders')
    assert update(admin, "INSERT INTO policy_data.orders VALUES (7,'invoice',[1.0,0.0]), (11,'shipping',[0.0,1.0])") == 2
    update(admin, 'GRANT USAGE ON NAMESPACE policy_data TO USER demo_reader')
    for table in ('orders', 'copies'):
        update(admin, f'GRANT SELECT, INSERT ON TABLE policy_data.{table} TO USER demo_reader')
    update(admin, 'GRANT SELECT ON TABLE policy_data.no_insert TO USER demo_reader')
    update(admin, 'GRANT INSERT ON TABLE policy_data.no_select TO USER demo_reader')
    update(admin, 'GRANT SELECT ON VIEW policy_data.order_ids TO USER demo_reader')
    assert update(admin, 'INSERT INTO policy_data.no_insert VALUES (42)') == 1
    try:
        with connect('demo_reader', 'fixture-password-5678') as reader:
            assert update(reader, copy) == 2
            with reader.cursor() as prepared:
                prepared.adbc_prepare(copy)
                flag.write_text('deny')
                before = ledger()
                denied(prepared.adbc_statement.execute_update, 'not found')
                denied(lambda: direct_update(reader, copy), 'not found')
                checks += ['prepared source rechecked at execution', 'direct source denied']
                for sql, error in (
                    ('INSERT INTO policy_data.copies WITH src AS (SELECT id FROM policy_data.orders) SELECT id FROM src', 'not found'),
                    ('INSERT INTO policy_data.copies SELECT (SELECT MIN(id) FROM policy_data.orders)', 'not found'),
                    ('INSERT INTO policy_data.copies VALUES ((SELECT MIN(id) FROM policy_data.orders))', 'not found'),
                    ('INSERT INTO policy_data.copies SELECT id FROM policy_data.order_ids', 'not found'),
                    ("INSERT INTO policy_data.copies SELECT id FROM fts_search('policy_data.orders','body','invoice')", 'FTS table does not exist'),
                    ("INSERT INTO policy_data.copies SELECT id FROM vector_search('policy_data.orders','vec',[1.0,0.0])", 'vector table does not exist'),
                    ("INSERT INTO policy_data.orders (id) SELECT id FROM policy_data.orders", 'not found'),
                    ('INSERT INTO policy_data.copies SELECT id FROM policy_data.ungranted', 'not found'),
                    ('INSERT INTO policy_data.no_insert SELECT id FROM policy_data.copies', 'Insufficient warehouse privileges'),
                    ('INSERT INTO policy_data.no_select SELECT id FROM policy_data.copies', 'Insufficient warehouse privileges'),
                ):
                    denied(lambda: update(reader, sql), error)
                    checks.append(sql)
                assert ledger() == before, 'Denied source or destination created a write record'
                assert query(admin, 'SELECT id FROM policy_data.copies ORDER BY id') == [(7,), (11,)]
                assert query(admin, 'SELECT id FROM policy_data.orders ORDER BY id') == [(7,), (11,)]
                # It's a restricted *source* even when the same table is an allowed destination.
                assert update(reader, 'INSERT INTO policy_data.orders (id) SELECT id FROM policy_data.no_insert') == 1
                assert query(admin, 'SELECT id FROM policy_data.orders ORDER BY id') == [(7,), (11,), (42,)]
                # A destination binding must not be exposed through information_schema.
                assert update(reader, "INSERT INTO policy_data.orders (id) SELECT count(*) FROM information_schema.tables WHERE table_name IN ('orders', 'destination')") == 1
                assert query(admin, 'SELECT id FROM policy_data.orders ORDER BY id') == [(0,), (7,), (11,), (42,)]
                denied(lambda: query(reader, 'SELECT id FROM policy_data.orders'), 'not found')
                # Native DELETE behavior remains intact where authorized; this
                # reader has no DELETE grant even though it can insert.
                before = ledger()
                denied(lambda: direct_update(reader, 'DELETE FROM policy_data.orders WHERE id = 42'),
                       'Insufficient warehouse privileges')
                assert ledger() == before
                checks += ['allowed source can insert into hidden target', 'no destination binding in discovery',
                           'native DELETE denial unchanged']
                flag.write_text('error')
                before = ledger()
                denied(lambda: update(reader, copy), 'warehouse read policy unavailable')
                assert ledger() == before
                assert update(reader, 'INSERT INTO policy_data.orders (id) VALUES (19)') == 1
                checks += ['policy error fails closed before write admission', 'plain VALUES unaffected during policy failure']
                flag.unlink()
                assert prepared.adbc_statement.execute_update() == 5
                assert query(reader, 'SELECT id FROM policy_data.copies ORDER BY id') == [
                    (0,), (7,), (7,), (11,), (11,), (19,), (42,)]
                checks.append('same prepared statement succeeds after policy allows again')
    finally:
        flag.unlink(missing_ok=True)
        for relation in ('VIEW policy_data.order_ids', 'TABLE policy_data.orders',
                         'TABLE policy_data.copies', 'TABLE policy_data.ungranted',
                         'TABLE policy_data.no_insert', 'TABLE policy_data.no_select', 'NAMESPACE policy_data'):
            update(admin, 'DROP ' + relation)

args.evidence.write_text(json.dumps({'checks': checks}, indent=2))
print(f'PASS: {len(checks)} INSERT source policy checks')
