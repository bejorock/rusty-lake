"""Exercise owner-only compaction and sorted rewrites on a fresh local TLS preview.

Use a disposable PostgreSQL database bootstrapped with the fixture operator,
a disposable Lance root, and a matching Ballista scheduler and executor.
"""
import argparse
import json
from pathlib import Path
import uuid

from adbc_driver_flightsql import DatabaseOptions, dbapi

from protected_indexes import query, reject, submit_update, update


TABLE = 'maint_data.eu.raw.docs'
ALIAS = 'maint_data."eu.raw".docs'
COMPACT = f"CALL compact_table('{ALIAS}', 100)"
REWRITE = f"CALL rewrite_table('{TABLE}', 'body', 2)"
ROWS = [(3, 'a'), (5, 'z'), (1, None)]


def assert_rows(conn):
    assert query(conn, f'SELECT id, body FROM {TABLE} ORDER BY body ASC NULLS LAST') == ROWS


def lifecycle(connect, password, submit):
    with connect('operator') as admin:
        for name in ('maint_owner', 'maint_reader', 'maint_member'):
            assert update(admin, f'CREATE USER {name} PASSWORD ?', password) == 1
        assert update(admin, 'CREATE ROLE maint_ops') == 1
        assert update(admin, 'GRANT ROLE maint_ops TO USER maint_member') == 1
        for ns in ('maint_data', 'maint_data.eu', 'maint_data.eu.raw'):
            assert update(admin, f'CREATE NAMESPACE {ns}') == 0
            for name in ('maint_owner', 'maint_reader', 'maint_member'):
                assert update(admin, f'GRANT USAGE ON NAMESPACE {ns} TO USER {name}') == 1
        assert update(admin, 'GRANT CREATE ON NAMESPACE maint_data.eu.raw TO USER maint_owner') == 1
        with connect('maint_owner') as owner, connect('maint_reader') as reader, connect('maint_member') as member:
            assert update(owner, f'CREATE TABLE {TABLE} (id BIGINT, body VARCHAR)') == 0
            assert update(owner, f"INSERT INTO {TABLE} VALUES (5,'z'), (4,'delete')") == 2
            assert update(owner, f"INSERT INTO {TABLE} VALUES (1,NULL), (3,'a')") == 2
            assert update(owner, f'DELETE FROM {TABLE} WHERE id = 4') == 1
            assert update(owner, f'GRANT SELECT, INSERT, DELETE ON TABLE {TABLE} TO USER maint_reader') == 3
            for sql in (COMPACT, REWRITE):
                reject(lambda: update(reader, sql))
                reject(lambda: update(admin, sql))
            assert_rows(reader)
            request_id = str(uuid.uuid4())
            result = submit('maint_owner', COMPACT, request_id)
            assert result.returncode == 0, result.stderr
            assert_rows(owner)
            assert update(owner, f'CREATE INDEX body_fts ON {TABLE} USING INVERTED (body)') == 0
            for sql in (COMPACT, REWRITE):
                reject(lambda: update(owner, sql), 'requires a table without indexes')
            assert update(owner, f"CALL drop_fts_index('{TABLE}', 'body_fts')") == 0

            # Preparation is not admission, even for equivalent SQL path spellings.
            with owner.cursor() as prepared:
                prepared.adbc_prepare(REWRITE)
                assert update(admin, f'ALTER TABLE {ALIAS} OWNER TO ROLE maint_ops') == 0
                reject(prepared.adbc_statement.execute_update)
            reject(lambda: update(owner, COMPACT))
            assert update(admin, 'REVOKE USAGE ON NAMESPACE maint_data.eu FROM USER maint_member') == 1
            reject(lambda: update(member, REWRITE))
            assert update(admin, 'GRANT USAGE ON NAMESPACE maint_data.eu TO USER maint_member') == 1
            replay = submit('maint_owner', COMPACT, request_id)
            assert replay.returncode == 0, replay.stderr
            other = submit('maint_member', COMPACT, request_id)
            assert other.returncode != 0 and 'Request ID is not available to this caller' in other.stderr, other.stderr
            assert update(member, REWRITE) == 0
            assert_rows(member)
            assert_rows(reader)
            assert update(admin, 'REVOKE ROLE maint_ops FROM USER maint_member') == 1
            reject(lambda: update(member, COMPACT))
            assert update(admin, 'GRANT ROLE maint_ops TO USER maint_member') == 1
            assert update(member, f'DROP TABLE {TABLE}') == 0
    print(json.dumps({'protected_maintenance': 'passed', 'compaction_request_id': request_id}), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--port', required=True, type=int)
    parser.add_argument('--ca', required=True, type=Path)
    parser.add_argument('--cli', type=Path, default=Path('target/debug/client-cli').resolve())
    args = parser.parse_args()
    password = 'disposable-admin-password'
    pem = args.ca.read_text()

    def connect(user):
        return dbapi.connect(f'grpc+tls://localhost:{args.port}', autocommit=True, db_kwargs={
            DatabaseOptions.TLS_ROOT_CERTS.value: pem, 'username': user, 'password': password,
        })

    def submit(user, sql, request_id):
        return submit_update(args.cli, args.port, args.ca, password, sql, request_id, user)

    lifecycle(connect, password, submit)


if __name__ == '__main__':
    main()
