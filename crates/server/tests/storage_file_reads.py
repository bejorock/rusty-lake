"""Flight SQL regression for a disposable protected warehouse with raw file reads enabled.

Seed fixture-raw-files/{sales/ids.csv,sales/orders.parquet,sales-other/ids.csv,blocked/ids.csv}.
CSV sales/ids.csv contains value=41,42; Parquet sales/orders.parquet contains value=42,99.
Give the storage identity GetObject on sales/* and sales-other/* only (no ListBucket).
"""
import argparse
from pathlib import Path
import subprocess

from adbc_driver_flightsql import DatabaseOptions, dbapi
import pyarrow as pa
import pyarrow.flight as flight

PASSWORD = 'disposable-admin-password'
ROOT = 's3://fixture-raw-files/'
CSV = f"SELECT value FROM read_csv('{ROOT}sales/ids.csv') ORDER BY value"
PARQUET = f"SELECT value FROM read_parquet('{ROOT}sales/orders.parquet') ORDER BY value"
GRANT = f"GRANT READ ON STORAGE '{ROOT}sales/' TO ROLE file_readers"
REVOKE = f"REVOKE READ ON STORAGE '{ROOT}sales/' FROM ROLE file_readers"


def connect(port, ca, user):
    return dbapi.connect(f'grpc+tls://localhost:{port}', autocommit=True, db_kwargs={
        DatabaseOptions.TLS_ROOT_CERTS.value: ca.read_text(),
        'username': user, 'password': PASSWORD,
    })


def update(conn, sql, secret=None):
    with conn.cursor() as cur:
        cur.adbc_prepare(sql)
        if secret is not None:
            cur.adbc_statement.bind(pa.record_batch([pa.array([secret])], names=['password']))
        return cur.adbc_statement.execute_update()


def storage_update(args, user, sql, *, allowed=True):
    # Storage grant commands use direct Flight SQL updates, not prepared updates.
    result = subprocess.run([args.cli, '--uri', f'https://localhost:{args.port}', '--user', user,
                             '--ca-cert', args.ca, '--password-file', '-', '--update', sql],
                            input=PASSWORD + '\n', text=True, capture_output=True, timeout=45)
    if allowed:
        assert result.returncode == 0, result.stderr
    else:
        assert result.returncode != 0 and 'Storage grant administration denied' in result.stderr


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


def field(tag, data):
    length = len(data)
    size = bytearray()
    while length >= 128:
        size.append((length & 127) | 128)
        length >>= 7
    size.append(length)
    return bytes([tag]) + size + data


def unused_ticket(client, options, sql):
    # Flight SQL's CommandStatementQuery inside google.protobuf.Any.
    url = b'type.googleapis.com/arrow.flight.protocol.sql.CommandStatementQuery'
    descriptor = flight.FlightDescriptor.for_command(field(10, url) + field(18, field(10, sql.encode())))
    return client.get_flight_info(descriptor, options).endpoints[0].ticket


def check(args):
    with connect(args.port, args.ca, 'operator') as admin:
        for user in ('file_reader', 'file_other'):
            assert update(admin, f'CREATE USER {user} PASSWORD ?', PASSWORD) == 1
        assert update(admin, 'CREATE ROLE file_readers') == 1
        assert update(admin, 'GRANT ROLE file_readers TO USER file_reader') == 1
        assert update(admin, 'CREATE TABLE native_ids (value BIGINT)') == 0
        assert update(admin, 'INSERT INTO native_ids VALUES (42), (53)') == 2
        assert update(admin, 'GRANT SELECT ON TABLE native_ids TO ROLE file_readers') == 1
        with connect(args.port, args.ca, 'file_reader') as reader, connect(args.port, args.ca, 'file_other') as other:
            denied(lambda: query(reader, CSV), 'Storage read is not granted')
            storage_update(args, 'file_reader', GRANT, allowed=False)
            storage_update(args, 'operator', GRANT)
            assert query(reader, CSV) == [(41,), (42,)]
            assert query(reader, PARQUET) == [(42,), (99,)]
            join = (f"WITH p AS (SELECT value FROM READ_PARQUET('{ROOT}sales/orders.parquet')) "
                    'SELECT p.value FROM p JOIN native_ids AS n ON n.value = p.value')
            assert query(reader, join) == [(42,)]
            denied(lambda: query(other, CSV), 'Storage read is not granted')
            denied(lambda: query(reader, f"SELECT * FROM read_csv('{ROOT}sales-other/ids.csv')"),
                   'Storage read is not granted')
            denied(lambda: query(reader, "SELECT * FROM read_csv('file:///tmp/ids.csv')"),
                   'literal canonical')

            storage_update(args, 'operator', f"GRANT READ ON STORAGE '{ROOT}blocked/' TO ROLE file_readers")
            denied(lambda: query(reader, f"SELECT * FROM read_csv('{ROOT}blocked/ids.csv')"),
                   'Cannot open admitted file for reading')

            with flight.FlightClient(f'grpc+tls://localhost:{args.port}', tls_root_certs=args.ca.read_bytes()) as client:
                options = flight.FlightCallOptions(headers=[client.authenticate_basic_token('file_reader', PASSWORD)])
                ticket = unused_ticket(client, options, CSV)
                with reader.cursor() as prepared:
                    prepared.adbc_prepare(PARQUET)
                    storage_update(args, 'operator', REVOKE)
                    denied(prepared.adbc_statement.execute_query, 'Storage read is not granted')
                    denied(lambda: client.do_get(ticket, options).read_all(), 'Storage read is not granted')
                list(client.do_action(flight.Action('CloseSession', b''), options))
            denied(lambda: query(reader, CSV), 'Storage read is not granted')
            assert query(reader, 'SELECT value FROM native_ids ORDER BY value') == [(42,), (53,)]


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--port', required=True, type=int)
    parser.add_argument('--ca', required=True, type=Path)
    parser.add_argument('--cli', required=True, type=Path)
    check(parser.parse_args())
    print('Stock Flight SQL raw file reads passed')
