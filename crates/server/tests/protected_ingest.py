"""Stock ADBC create ingestion, for a disposable managed TLS preview only."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import os
from pathlib import Path
import subprocess
import tempfile
from threading import Event
import uuid

import pyarrow as pa
from adbc_driver_flightsql import DatabaseOptions, dbapi

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--port', required=True, type=int)
parser.add_argument('--ca', required=True, type=Path)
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


def reject(action, text):
    try:
        action()
    except dbapi.Error as exc:
        assert text.lower() in str(exc).lower(), str(exc)
    else:
        raise AssertionError(f'Expected rejection: {text}')


def ingest(conn, target, data, mode='create'):
    parts = target.split('.')
    location = {} if len(parts) == 1 else {'catalog_name': parts[0], 'db_schema_name': '.'.join(parts[1:-1])}
    with conn.cursor() as cur:
        return cur.adbc_ingest(parts[-1], data, mode=mode, **location)


batch = pa.record_batch({'id': [1, 2], 'label': ['one', None]})
with connect('operator') as admin:
    for name in ('upload_owner', 'upload_reader'):
        assert update(admin, f'CREATE USER {name} PASSWORD ?', password) == 1
    assert update(admin, 'CREATE NAMESPACE landing') == 0
    assert update(admin, 'CREATE NAMESPACE landing.raw') == 0
    assert update(admin, 'GRANT USAGE ON NAMESPACE landing TO USER upload_owner') == 1
    assert update(admin, 'GRANT USAGE, CREATE ON NAMESPACE landing.raw TO USER upload_owner') == 2
    assert update(admin, 'GRANT USAGE ON NAMESPACE landing TO USER upload_reader') == 1
    assert update(admin, 'GRANT USAGE ON NAMESPACE landing.raw TO USER upload_reader') == 1
    with ExitStack() as sessions:
        owner = sessions.enter_context(connect('upload_owner'))
        reader = sessions.enter_context(connect('upload_reader'))
        # USAGE alone cannot create in a namespace; ordinary users cannot create at root.
        reject(lambda: ingest(reader, 'landing.raw.denied_upload', batch), 'privileges')
        reject(lambda: ingest(owner, 'root_denied_upload', batch), 'privileges')
        assert ingest(admin, 'root_admin_upload', batch) == 2
        assert query(admin, 'SELECT id FROM root_admin_upload ORDER BY id') == [(1,), (2,)]
        assert ingest(owner, 'landing.raw.uploaded', batch) == 2
        assert query(owner, 'SELECT id, label FROM landing.raw.uploaded ORDER BY id') == [(1, 'one'), (2, None)]
        reject(lambda: query(reader, 'SELECT id FROM landing.raw.uploaded'), 'not found')
        reject(lambda: query(admin, 'SELECT id FROM landing.raw.uploaded'), 'not found')
        assert update(owner, 'GRANT SELECT ON TABLE landing.raw.uploaded TO USER upload_reader') == 1
        assert query(reader, 'SELECT id FROM landing.raw.uploaded ORDER BY id') == [(1,), (2,)]
        reject(lambda: ingest(owner, 'landing.raw.uploaded', batch), 'exists')
        for mode in ('append', 'replace'):
            reject(lambda: ingest(owner, 'landing.raw.uploaded', batch, mode), 'Only create ingestion')
        assert query(owner, 'SELECT COUNT(*) FROM landing.raw.uploaded') == [(2,)]

        # A slow upload cannot reserve the namespace or preserve revoked access.
        def check_stalled_upload(table, revoke_sql, expected):
            waiting, release = Event(), Event()

            def batches():
                yield batch
                waiting.set()
                assert release.wait(15), 'upload test was never released'
                yield batch

            def slow_upload():
                with connect('upload_owner') as uploader:
                    payload = pa.RecordBatchReader.from_batches(batch.schema, batches())
                    reject(lambda: ingest(uploader, table, payload), expected)

            with ThreadPoolExecutor(max_workers=1) as pool:
                future = pool.submit(slow_upload)
                try:
                    assert waiting.wait(15), 'driver did not start streaming'
                    assert not future.done()
                    assert query(reader, 'SELECT COUNT(*) FROM landing.raw.uploaded') == [(2,)]
                    assert update(admin, revoke_sql) == 1
                finally:
                    release.set()
                future.result(timeout=15)

        check_stalled_upload('landing.raw.stalled_upload',
                             'REVOKE CREATE ON NAMESPACE landing.raw FROM USER upload_owner',
                             'privileges')
        reject(lambda: query(owner, 'SELECT id FROM landing.raw.stalled_upload'), 'not found')
        assert update(admin, 'GRANT CREATE ON NAMESPACE landing.raw TO USER upload_owner') == 1
        check_stalled_upload('landing.raw.disabled_upload', 'ALTER USER upload_owner DISABLE',
                             'Account session is no longer active')
        assert update(admin, 'ALTER USER upload_owner ENABLE') == 1
        # The old session cannot be reused after disable/enable.
        owner.close()
        owner = sessions.enter_context(connect('upload_owner'))
        reject(lambda: query(owner, 'SELECT id FROM landing.raw.disabled_upload'), 'not found')

        # The existing client request ID remains scoped to the stable account.
        with tempfile.NamedTemporaryFile(suffix='.arrow') as payload:
            with pa.ipc.new_stream(payload, batch.schema) as stream:
                stream.write_batch(batch)
            payload.flush()
            request_id = str(uuid.uuid4())

            def cli(user):
                cmd = ['target/debug/client-cli', '--uri', f'https://localhost:{args.port}',
                       '--ca-cert', str(args.ca), '--user', user, '--password-file', '-',
                       '--ingest', 'landing.raw.deduplicated', payload.name]
                return subprocess.run(cmd, input=password + '\n', text=True, capture_output=True,
                                      env={**os.environ, 'ERICA_REQUEST_ID': request_id}, timeout=30)

            for _ in range(2):
                result = cli('upload_owner')
                assert result.returncode == 0 and 'Ingested rows: 2' in result.stdout, (result.stdout, result.stderr)
            assert update(admin, 'GRANT CREATE ON NAMESPACE landing.raw TO USER upload_reader') == 1
            assert ingest(reader, 'landing.raw.reader_upload', batch) == 2
            result = cli('upload_reader')
            assert result.returncode != 0 and 'Request ID is not available to this caller' in result.stderr, (result.stdout, result.stderr)
            assert update(reader, 'DROP TABLE landing.raw.reader_upload') == 0
            assert query(owner, 'SELECT COUNT(*) FROM landing.raw.deduplicated') == [(2,)]
        for name in ('uploaded', 'deduplicated'):
            assert update(owner, f'DROP TABLE landing.raw.{name}') == 0
        assert update(admin, 'DROP TABLE root_admin_upload') == 0
    assert update(admin, 'DROP USER upload_owner') == 1
    assert update(admin, 'DROP USER upload_reader') == 1
    assert update(admin, 'DROP NAMESPACE landing.raw') == 0
    assert update(admin, 'DROP NAMESPACE landing') == 0
print(json.dumps({'protected_ingest': 'passed'}))
