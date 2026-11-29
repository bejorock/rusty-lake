"""Check deny-only policy on a fresh, disposable protected TLS demo."""
import argparse
import json
from pathlib import Path

import pyarrow.flight as flight
from adbc_driver_flightsql import DatabaseOptions, dbapi

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('fixture', type=Path)
parser.add_argument('--evidence', required=True, type=Path)
args = parser.parse_args()
ca = (args.fixture / 'tls/ca.crt').read_bytes()
flag = args.fixture / 'read-policy'
uri = 'grpc+tls://localhost:59860'


def connect(user, password):
    return dbapi.connect(uri, autocommit=True, db_kwargs={
        DatabaseOptions.TLS_ROOT_CERTS.value: ca.decode(), 'username': user, 'password': password,
    })


def update(conn, sql):
    with conn.cursor() as cur:
        cur.adbc_prepare(sql)
        return cur.adbc_statement.execute_update()


def query(conn, sql):
    with conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchall()


def denied(action, expected):
    try:
        action()
    except (dbapi.Error, flight.FlightError) as error:
        assert expected.lower() in str(error).lower(), error
        assert 'fixture internal policy diagnostic' not in str(error), error
    else:
        raise AssertionError(f'Expected denial: {expected}')


def names(conn):
    return {table['table_name']
            for catalog in conn.adbc_get_objects(depth='tables').read_all().to_pylist()
            for schema in catalog['catalog_db_schemas'] or []
            for table in schema['db_schema_tables'] or []}


def any_command(command, value=b''):
    url = b'type.googleapis.com/arrow.flight.protocol.sql.' + command
    assert len(url) < 128 and len(value) < 128
    return bytes([10, len(url)]) + url + (bytes([18, len(value)]) + value if value else b'')


def issue(client, options, command, value=b''):
    descriptor = flight.FlightDescriptor.for_command(any_command(command, value))
    return client.get_flight_info(descriptor, options).endpoints[0].ticket


assert not flag.exists(), 'Start with a fresh disposable fixture'
read = 'SELECT id FROM policy_data.orders ORDER BY id'
vector = "SELECT id FROM vector_search('policy_data.orders','vec',[1.0,0.0]) ORDER BY _distance LIMIT 1"
fts = "SELECT id FROM fts_search('policy_data.orders','body','invoice') ORDER BY id"
with connect('demo_admin', 'fixture-password-1234') as admin:
    update(admin, 'CREATE NAMESPACE policy_data')
    update(admin, 'CREATE TABLE policy_data.orders (id BIGINT, body VARCHAR, vec REAL[2])')
    update(admin, 'CREATE TABLE policy_data.public_docs (id BIGINT)')
    update(admin, 'CREATE TABLE policy_data.ungranted (id BIGINT)')
    update(admin, 'CREATE VIEW policy_data.order_ids AS SELECT id FROM policy_data.orders')
    assert update(admin, "INSERT INTO policy_data.orders VALUES (7,'invoice',[1.0,0.0]), (11,'shipping',[0.0,1.0])") == 2
    assert update(admin, 'INSERT INTO policy_data.public_docs VALUES (42)') == 1
    update(admin, 'GRANT USAGE ON NAMESPACE policy_data TO USER demo_reader')
    update(admin, 'GRANT SELECT, INSERT ON TABLE policy_data.orders TO USER demo_reader')
    update(admin, 'GRANT SELECT ON TABLE policy_data.public_docs TO USER demo_reader')
    update(admin, 'GRANT SELECT ON VIEW policy_data.order_ids TO USER demo_reader')
    with connect('demo_reader', 'fixture-password-5678') as reader:
        assert names(reader) == {'orders', 'public_docs', 'order_ids'}
        assert query(reader, read) == [(7,), (11,)]
        assert query(reader, fts) == [(7,)]
        assert query(reader, vector) == [(7,)]
        denied(lambda: query(reader, 'SELECT * FROM policy_data.ungranted'), 'not found')
        client = flight.FlightClient(uri, tls_root_certs=ca)
        options = flight.FlightCallOptions(headers=[client.authenticate_basic_token(
            'demo_reader', 'fixture-password-5678')])
        try:
            with reader.cursor() as prepared:
                prepared.adbc_prepare(read)
                sql = read.encode()
                ticket = issue(client, options, b'CommandStatementQuery', bytes([10, len(sql)]) + sql)
                metadata_ticket = issue(client, options, b'CommandGetTables')
                flag.write_text('deny')
                denied(prepared.adbc_statement.execute_query, 'catalog or privileges changed')
                denied(lambda: client.do_get(ticket, options).read_all(), 'catalog or privileges changed')
                denied(lambda: client.do_get(metadata_ticket, options).read_all(), 'catalog or privileges changed')
                denied(lambda: query(reader, read), 'not found')
                denied(lambda: query(reader, 'SELECT id FROM policy_data.order_ids'), 'not found')
                denied(lambda: query(reader, fts), 'FTS table does not exist')
                denied(lambda: query(reader, vector), 'vector table does not exist')
                assert names(reader) == {'public_docs'}
                assert query(reader, "SELECT table_name FROM information_schema.tables WHERE table_name IN ('orders','order_ids','public_docs')") == [('public_docs',)]
                assert query(reader, 'SELECT id FROM policy_data.public_docs') == [(42,)]
                assert query(admin, read) == [(7,), (11,)]
                assert update(reader, "INSERT INTO policy_data.orders VALUES (19,'shipment',[0.0,1.0])") == 1
                denied(lambda: query(reader, read), 'not found')
                flag.write_text('error')
                denied(lambda: query(reader, 'SELECT 1'), 'warehouse read policy unavailable')
                denied(lambda: names(reader), 'warehouse read policy unavailable')
                flag.unlink()
                assert query(reader, read) == [(7,), (11,), (19,)]
                assert names(reader) == {'orders', 'public_docs', 'order_ids'}
                denied(lambda: query(reader, 'SELECT * FROM policy_data.ungranted'), 'not found')
        finally:
            flag.unlink(missing_ok=True)
            list(client.do_action(flight.Action('CloseSession', b''), options))
            client.close()
    for relation in ('VIEW policy_data.order_ids', 'TABLE policy_data.orders',
                     'TABLE policy_data.public_docs', 'TABLE policy_data.ungranted', 'NAMESPACE policy_data'):
        update(admin, 'DROP ' + relation)

checks = ['native grants remain the upper bound', 'new query and both discovery paths hide denied table',
          'dependent view and FTS/vector reads denied', 'prepared, query, and metadata tickets rechecked',
          'other relation and account remain readable', 'write permissions unchanged',
          'policy error redacted and fails closed', 'new queries and discovery restored after policy withdrawal']
args.evidence.write_text(json.dumps({'checks': checks}, indent=2))
print('PASS: ' + '; '.join(checks))
