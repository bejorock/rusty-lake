"""Verify delegated login against permissions seeded by the default OSS login."""
import argparse
import json
from pathlib import Path

import pyarrow.flight as flight
from adbc_driver_flightsql import DatabaseOptions, dbapi

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('fixture', type=Path)
parser.add_argument('phase', choices=('seed', 'delegated'))
parser.add_argument('--evidence', required=True, type=Path)
args = parser.parse_args()
ca = (args.fixture / 'tls/ca.crt').read_bytes()


def connect(username, password):
    return dbapi.connect('grpc+tls://localhost:59860', autocommit=True, db_kwargs={
        DatabaseOptions.TLS_ROOT_CERTS.value: ca.decode(),
        'username': username, 'password': password,
    })


def query(conn, sql):
    with conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchall()


def update(conn, sql):
    with conn.cursor() as cur:
        cur.adbc_prepare(sql)
        return cur.adbc_statement.execute_update()


def denied(action, expected):
    try:
        action()
    except Exception as error:
        message = str(error).lower()
        assert expected in message, error
        assert 'fixture internal diagnostic' not in message, error
    else:
        raise AssertionError('Operation unexpectedly succeeded')


def rejected_login(username, password, unavailable=False):
    # Flight SDK surfaces the actual handshake status (not a driver wrapper).
    client = flight.FlightClient('grpc+tls://localhost:59860', tls_root_certs=ca)
    expected = flight.FlightUnavailableError if unavailable else flight.FlightUnauthenticatedError
    try:
        client.authenticate_basic_token(username, password)
    except expected as error:
        assert 'fixture internal diagnostic' not in str(error), error
    else:
        raise AssertionError('Login unexpectedly succeeded')
    finally:
        client.close()


def metadata_names(conn):
    return sorted(table['table_name']
                  for catalog in conn.adbc_get_objects(depth='tables').read_all().to_pylist()
                  for schema in catalog['catalog_db_schemas'] or []
                  for table in schema['db_schema_tables'] or [])


if args.phase == 'seed':
    with connect('demo_admin', 'fixture-password-1234') as owner:
        update(owner, 'CREATE NAMESPACE company')
        update(owner, 'CREATE TABLE company.shared (id BIGINT)')
        update(owner, 'CREATE TABLE company.private_docs (id BIGINT)')
        update(owner, 'INSERT INTO company.shared VALUES (7), (11)')
        update(owner, 'INSERT INTO company.private_docs VALUES (101)')
        update(owner, 'GRANT USAGE ON NAMESPACE company TO USER demo_reader')
        update(owner, 'GRANT SELECT ON TABLE company.shared TO USER demo_reader')
    with connect('demo_reader', 'fixture-password-5678') as reader:
        assert query(reader, 'SELECT id FROM company.shared ORDER BY id') == [(7,), (11,)]
        assert metadata_names(reader) == ['shared']
    checks = ['default managed password login', 'existing local grants and metadata']
else:
    rejected_login('demo_admin', 'fixture-password-1234')
    rejected_login('directory-reader', 'wrong credential')
    rejected_login('unlinked', 'fixture-unlinked')
    rejected_login('unavailable', 'fixture-unavailable', unavailable=True)
    rejected_login('timeout', 'fixture-timeout', unavailable=True)
    with connect('directory-admin', 'fixture-directory-admin') as owner:
        with connect('directory-reader', 'fixture-directory-reader') as reader:
            assert query(reader, 'SELECT id FROM company.shared ORDER BY id') == [(7,), (11,)]
            assert metadata_names(reader) == ['shared']
            assert query(owner, 'SELECT id FROM company.private_docs') == [(101,)]
            denied(lambda: query(reader, 'SELECT id FROM company.private_docs'), 'not found')
            denied(lambda: update(reader, 'INSERT INTO company.shared VALUES (99)'), 'permission')
            denied(lambda: query(reader, 'SHOW USERS'), 'permission')
            update(owner, 'REVOKE SELECT ON TABLE company.shared FROM USER demo_reader')
            denied(lambda: query(reader, 'SELECT id FROM company.shared'), 'not found')
            assert metadata_names(reader) == []
            update(owner, 'GRANT SELECT ON TABLE company.shared TO USER demo_reader')
            assert query(reader, 'SELECT id FROM company.shared ORDER BY id') == [(7,), (11,)]
            update(owner, 'ALTER USER demo_reader DISABLE')
            denied(lambda: query(reader, 'SELECT 1'), 'unauthenticated')
            rejected_login('directory-reader', 'fixture-directory-reader')
            update(owner, 'ALTER USER demo_reader ENABLE')
        with connect('directory-reader', 'fixture-directory-reader') as fresh:
            assert query(fresh, 'SELECT id FROM company.shared ORDER BY id') == [(7,), (11,)]
        update(owner, 'DROP TABLE company.private_docs')
        update(owner, 'DROP TABLE company.shared')
        update(owner, 'DROP NAMESPACE company')
    checks = ['different login names map to existing stable accounts', 'no password fallback',
              'wrong credentials and unknown account rejected', 'provider outage redacted and timeout bounded',
              'read, metadata, write, and admin checks unchanged', 'grant revoke and regrant',
              'disabled account cannot reconnect or reuse existing connection',
              'reenabled account can reconnect']
args.evidence.write_text(json.dumps({'phase': args.phase, 'checks': checks}, indent=2))
print(f'PASS {args.phase}: ' + '; '.join(checks))
