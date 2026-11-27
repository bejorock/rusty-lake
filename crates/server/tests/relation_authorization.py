"""Stock Flight SQL ACL regression. Run only against a disposable protected warehouse."""
import argparse
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.flight as flight
from adbc_driver_flightsql import DatabaseOptions, dbapi

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--port', required=True, type=int)
parser.add_argument('--ca', required=True, type=Path)
parser.add_argument('--phase', required=True, choices=['before', 'after'])
args = parser.parse_args()
password = 'disposable-admin-password'


def connect(user):
    return dbapi.connect(f'grpc+tls://localhost:{args.port}', autocommit=True, db_kwargs={
        DatabaseOptions.TLS_ROOT_CERTS.value: args.ca.read_text(),
        'username': user, 'password': password,
    })


def update(conn, sql, secret=None):
    with conn.cursor() as cur:
        cur.adbc_prepare(sql)
        if secret is not None:
            cur.adbc_statement.bind(pa.record_batch([pa.array([secret])], names=['password']))
        return cur.adbc_statement.execute_update()


def query(conn, sql):
    with conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchall()


def denied(run, expected):
    try:
        run()
    except (dbapi.Error, flight.FlightError) as error:
        assert expected.lower() in str(error).lower(), str(error)
    else:
        raise AssertionError(f'Expected denial: {expected}')


def names(conn):
    tables = set()
    for root in conn.adbc_get_objects(depth='all').read_all().to_pylist():
        for schema in root.get('catalog_db_schemas') or []:
            for table in schema.get('db_schema_tables') or []:
                tables.add(table['table_name'])
    return tables


def docs_ticket():
    client = flight.FlightClient(f'grpc+tls://localhost:{args.port}', tls_root_certs=args.ca.read_bytes())
    options = flight.FlightCallOptions(headers=[client.authenticate_basic_token('acl_reader', password)])
    url = b'type.googleapis.com/arrow.flight.protocol.sql.CommandStatementQuery'
    sql = b'SELECT id FROM acl_data.docs'
    payload = bytes([10, len(sql)]) + sql
    descriptor = flight.FlightDescriptor.for_command(bytes([10, len(url)]) + url + bytes([18, len(payload)]) + payload)
    ticket = client.get_flight_info(descriptor, options).endpoints[0].ticket
    return client, options, ticket


def check_ticket_revocation(owner, reader):
    client, options, ticket = docs_ticket()
    assert update(owner, 'REVOKE SELECT ON TABLE acl_data.docs FROM ROLE acl_readers') == 1
    denied(lambda: client.do_get(ticket, options).read_all(), 'catalog or privileges changed')
    denied(lambda: query(reader, 'SELECT id FROM acl_data.visible'), 'not found')
    assert update(owner, 'GRANT SELECT ON TABLE acl_data.docs TO ROLE acl_readers') == 1
    assert query(reader, 'SELECT id FROM acl_data.visible ORDER BY id') == [(1,), (2,)]
    list(client.do_action(flight.Action('CloseSession', b''), options))


with connect('operator') as admin:
    if args.phase == 'before':
        for user in ('acl_owner', 'acl_reader', 'acl_other'):
            assert update(admin, f'CREATE USER {user} PASSWORD ?', password) == 1
        assert update(admin, 'CREATE ROLE acl_readers') == 1
        assert update(admin, 'GRANT ROLE acl_readers TO USER acl_reader') == 1
        for ns in ('acl_data', 'acl_hidden'):
            assert update(admin, f'CREATE NAMESPACE {ns}') == 0
        assert update(admin, 'GRANT USAGE, CREATE ON NAMESPACE acl_data TO USER acl_owner') == 2
        assert update(admin, 'GRANT USAGE ON NAMESPACE acl_data TO ROLE acl_readers') == 1
        assert update(admin, 'CREATE TABLE acl_hidden.hidden (id BIGINT)') == 0
        assert update(admin, 'INSERT INTO acl_hidden.hidden VALUES (99)') == 1
        assert update(admin, 'CREATE TABLE acl_root (id BIGINT)') == 0
        assert update(admin, 'CREATE VIEW acl_root_view AS SELECT id FROM acl_root') == 0
        assert update(admin, 'INSERT INTO acl_root VALUES (41)') == 1
        assert query(admin, 'SELECT id FROM acl_root_view') == [(41,)]
        with connect('acl_owner') as owner, connect('acl_reader') as reader, connect('acl_other') as other:
            assert update(owner, 'CREATE TABLE acl_data.docs (id BIGINT, body VARCHAR, vec REAL[2])') == 0
            assert update(owner, "INSERT INTO acl_data.docs VALUES (1, 'rust lake', [1.0,0.0]), (2, 'rust cloud', [0.0,1.0])") == 2
            assert update(owner, 'CREATE VIEW acl_data.visible AS SELECT id FROM acl_data.docs') == 0
            # All targets exist, and the reader can traverse acl_data. Denials
            # must come from role administration or ownership checks.
            denied(lambda: update(other, 'GRANT ROLE acl_readers TO USER acl_other'), 'PermissionDenied')
            denied(lambda: update(reader, 'GRANT SELECT ON TABLE acl_data.docs TO USER acl_reader'), 'permission')
            denied(lambda: update(reader, 'ALTER NAMESPACE acl_data OWNER TO USER acl_reader'), 'permission')
            denied(lambda: update(reader, 'ALTER TABLE acl_data.docs OWNER TO USER acl_reader'), 'permission')
            denied(lambda: update(reader, 'ALTER VIEW acl_data.visible OWNER TO USER acl_reader'), 'permission')
            assert query(owner, 'SELECT id FROM acl_data.visible ORDER BY id') == [(1,), (2,)]
            assert not names(other).intersection({'docs', 'visible'})
            denied(lambda: query(admin, 'SELECT * FROM acl_data.docs'), 'not found')
            denied(lambda: query(other, 'SELECT * FROM acl_hidden.hidden'), 'not found')
            denied(lambda: query(reader, 'SELECT * FROM acl_data.docs'), 'not found')
            assert not names(reader).intersection({'docs', 'hidden', 'acl_root', 'visible'})
            assert update(owner, 'GRANT SELECT ON VIEW acl_data.visible TO USER acl_reader') == 1
            denied(lambda: query(reader, 'SELECT * FROM acl_data.visible'), 'not found')
            assert 'visible' not in names(reader)
            denied(lambda: query(reader, "SELECT id FROM fts_search('acl_data.docs','body','rust')"), 'FTS table does not exist')
            denied(lambda: query(reader, "SELECT id FROM vector_search('acl_data.docs','vec',[1.0,0.0]) ORDER BY _distance LIMIT 1"), 'vector table does not exist')
            assert update(owner, 'GRANT SELECT ON TABLE acl_data.docs TO ROLE acl_readers') == 1
            assert names(reader) == {'docs', 'visible'}
            assert query(reader, 'SELECT id FROM acl_data.visible ORDER BY id') == [(1,), (2,)]
            assert query(reader, "SELECT id FROM fts_search('acl_data.docs','body','rust') ORDER BY id") == [(1,), (2,)]
            assert query(reader, "SELECT id FROM vector_search('acl_data.docs','vec',[1.0,0.0]) ORDER BY _distance LIMIT 1") == [(1,)]
            denied(lambda: query(reader, "SELECT * FROM fts_search('acl_hidden.hidden','id','x')"), 'FTS table does not exist')
            denied(lambda: query(reader, "SELECT * FROM read_parquet('/no-external-data.parquet')"), 'read_parquet')
            denied(lambda: query(reader, 'SELECT * FROM "/no-external-data.parquet"'), 'not found')
            denied(lambda: query(reader, 'WITH c AS (SELECT id FROM acl_hidden.hidden) SELECT * FROM c'), 'not found')
            denied(lambda: update(reader, 'DELETE FROM acl_data.docs WHERE id = 1'), 'permission')
            denied(lambda: update(reader, 'INSERT INTO acl_data.docs (id) VALUES (3)'), 'permission')
            assert query(owner, 'SELECT id FROM acl_data.docs ORDER BY id') == [(1,), (2,)]
            assert update(owner, 'GRANT INSERT, DELETE ON TABLE acl_data.docs TO USER acl_reader') == 2
            denied(lambda: update(reader, 'DELETE FROM acl_data.docs WHERE id IN (SELECT id FROM acl_hidden.hidden)'), 'not found')
            denied(lambda: update(reader, 'INSERT INTO acl_data.docs (id) SELECT id FROM acl_hidden.hidden'), 'not found')
            assert update(reader, "INSERT INTO acl_data.docs VALUES (3, 'temporary', [0.5,0.5])") == 1
            assert update(reader, 'DELETE FROM acl_data.docs WHERE id = 3') == 1
            denied(lambda: update(reader, 'DROP TABLE acl_data.docs'), 'permission')
            assert query(owner, 'SELECT id FROM acl_data.docs ORDER BY id') == [(1,), (2,)]
            denied(lambda: update(admin, 'DROP USER acl_owner'), 'docs')
            check_ticket_revocation(owner, reader)
            with reader.cursor() as prepared:
                prepared.adbc_prepare('SELECT id FROM acl_data.docs ORDER BY id')
                assert update(admin, 'REVOKE ROLE acl_readers FROM USER acl_reader') == 1
                denied(prepared.adbc_statement.execute_query, 'catalog or privileges changed')
            assert update(admin, 'GRANT ROLE acl_readers TO USER acl_reader') == 1
            assert update(admin, 'ALTER TABLE acl_data.docs OWNER TO USER acl_owner') == 0
            assert update(admin, 'ALTER VIEW acl_data.visible OWNER TO ROLE acl_readers') == 0
            denied(lambda: update(admin, 'DROP ROLE acl_readers'), 'visible')
    else:
        with connect('acl_owner') as owner, connect('acl_reader') as reader:
            assert names(reader) == {'docs', 'visible'}
            assert query(reader, 'SELECT id FROM acl_data.visible ORDER BY id') == [(1,), (2,)]
            assert update(reader, 'DROP VIEW acl_data.visible') == 0
            with reader.cursor() as prepared:
                prepared.adbc_prepare('SELECT id FROM acl_data.docs')
                client, options, ticket = docs_ticket()
                try:
                    assert update(owner, 'DROP TABLE acl_data.docs') == 0
                    assert update(owner, 'CREATE TABLE acl_data.docs (id BIGINT)') == 0
                    assert update(owner, 'INSERT INTO acl_data.docs VALUES (7)') == 1
                    denied(lambda: query(reader, 'SELECT id FROM acl_data.docs'), 'not found')
                    assert names(reader) == set()
                    assert update(owner, 'GRANT SELECT ON TABLE acl_data.docs TO ROLE acl_readers') == 1
                    assert query(reader, 'SELECT id FROM acl_data.docs') == [(7,)]
                    denied(prepared.adbc_statement.execute_query, 'catalog or privileges changed')
                    denied(lambda: client.do_get(ticket, options).read_all(), 'catalog or privileges changed')
                finally:
                    list(client.do_action(flight.Action('CloseSession', b''), options))
            assert update(owner, 'DROP TABLE acl_data.docs') == 0
        assert update(admin, 'DROP ROLE acl_readers') == 1
        assert update(admin, 'DROP USER acl_owner') == 1
        assert update(admin, 'DROP USER acl_reader') == 1
        assert update(admin, 'DROP USER acl_other') == 1
        assert update(admin, 'DROP VIEW acl_root_view') == 0
        assert update(admin, 'DROP TABLE acl_root') == 0
        assert update(admin, 'DROP TABLE acl_hidden.hidden') == 0
        assert update(admin, 'DROP NAMESPACE acl_hidden') == 0
        assert update(admin, 'DROP NAMESPACE acl_data') == 0
print(json.dumps({'relation_authorization': args.phase, 'passed': True}))
