"""Check the downstream demo with stock ADBC and PyArrow over TLS."""
import argparse
from pathlib import Path

import pyarrow.flight as flight
from adbc_driver_flightsql import DatabaseOptions, dbapi

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('fixture', type=Path)
root = parser.parse_args().fixture
ca = (root / 'tls/ca.crt').read_bytes()
uri = 'grpc+tls://localhost:59860'
admin_password = 'fixture-password-1234'


def connect(user, password):
    return dbapi.connect(uri, autocommit=True, db_kwargs={
        DatabaseOptions.TLS_ROOT_CERTS.value: ca.decode(),
        'username': user, 'password': password,
    })


def query(conn, sql):
    with conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchall()


def update(conn, sql):
    with conn.cursor() as cur:
        cur.adbc_prepare(sql)
        return cur.adbc_statement.execute_update()


def deny(run, expected):
    try:
        run()
    except (dbapi.Error, flight.FlightError, NotImplementedError) as err:
        assert expected.lower() in str(err).lower(), str(err)
    else:
        raise AssertionError(f'Expected denial: {expected}')


def objects(conn):
    return {
        (catalog['catalog_name'], schema['db_schema_name'], table['table_name'])
        for catalog in conn.adbc_get_objects(depth='all').read_all().to_pylist()
        for schema in catalog.get('catalog_db_schemas') or []
        for table in schema.get('db_schema_tables') or []
    }


def ticket(client, options):
    # Flight SQL CommandStatementQuery inside the standard protobuf Any.
    url = b'type.googleapis.com/arrow.flight.protocol.sql.CommandStatementQuery'
    sql = b'SELECT id FROM partner.sales.items'
    payload = bytes([10, len(sql)]) + sql
    descriptor = flight.FlightDescriptor.for_command(bytes([10, len(url)]) + url + bytes([18, len(payload)]) + payload)
    return client.get_flight_info(descriptor, options).endpoints[0].ticket


with connect('demo_admin', admin_password) as admin, connect('demo_reader', 'fixture-password-5678') as reader:
    assert objects(admin).issuperset({('partner', 'sales', 'items'), ('partner', 'sales', 'files')})
    assert not any(catalog == 'partner' for catalog, _, _ in objects(reader))
    assert query(admin, 'SELECT id FROM partner.sales.files ORDER BY id') == [(3,), (7,)]
    assert query(admin, 'SELECT count(*) FROM partner.sales.items') == [(2,)]
    assert query(admin, 'SELECT partner_plus_one(id), partner_async(id) FROM partner_rows(1) ORDER BY id') == [(2, 11), (4, 13)]
    deny(lambda: query(reader, 'SELECT id FROM partner.sales.items'), 'not found')
    deny(lambda: query(reader, 'SELECT id FROM partner_rows(1)'), 'partner_rows')
    deny(lambda: query(admin, 'SELECT id FROM partner_rows(2)'), 'approved fixture ID 1')
    deny(lambda: update(admin, 'CREATE NAMESPACE partner'), 'reserved by an extension')
    deny(lambda: update(admin, 'INSERT INTO partner.sales.items VALUES (8)'), 'not found')
    assert update(admin, 'CREATE TABLE demo_native (id BIGINT)') == 0
    try:
        assert update(admin, 'INSERT INTO demo_native VALUES (2), (7)') == 2
        assert query(admin, 'SELECT n.id, p.id FROM demo_native n JOIN partner.sales.items p ON n.id=p.id') == [(2, 2)]
        assert query(admin, 'SELECT n.id, p.id FROM demo_native n JOIN partner.sales.files p ON n.id=p.id') == [(7, 7)]
        deny(lambda: update(admin, 'INSERT INTO demo_native SELECT id FROM partner.sales.items'), 'not found')
        deny(lambda: update(admin, 'CREATE VIEW demo_external_view AS SELECT id FROM partner.sales.items'), 'not found')
        assert query(admin, 'SELECT id FROM demo_native ORDER BY id') == [(2,), (7,)]
        client = flight.FlightClient(uri, tls_root_certs=ca)
        options = flight.FlightCallOptions(headers=[client.authenticate_basic_token('demo_admin', admin_password)])
        marker = root / 'visible'
        try:
            old = ticket(client, options)
            with admin.cursor() as prepared:
                prepared.adbc_prepare('SELECT id FROM partner.sales.items ORDER BY id')
                marker.unlink()
                deny(lambda: client.do_get(old, options).read_all(), 'Extension source access changed')
                deny(prepared.adbc_statement.execute_query, 'Extension source access changed')
                assert not any(catalog == 'partner' for catalog, _, _ in objects(admin))
        finally:
            marker.touch()
            list(client.do_action(flight.Action('CloseSession', b''), options))
        assert query(admin, 'SELECT id FROM partner.sales.items ORDER BY id') == [(2,), (4,)]
    finally:
        assert update(admin, 'DROP TABLE demo_native') == 0

print('PASS: worker functions, custom and native scans, Lance joins, scoped metadata, read-only admission, and prepared/ticket revocation')
