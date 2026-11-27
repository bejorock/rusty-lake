"""Owner-only FTS/vector lifecycle and interrupted writes on a disposable TLS preview.

Use a dedicated localhost PostgreSQL database initialized with the fixture
operator and a disposable Ballista cluster. For fault phases, only the executor
uses the existing recovery-test-hooks feature and ERICA_INDEX_TEST_CONTROL.
"""
import argparse
import json
import os
from pathlib import Path
import subprocess
import uuid

from adbc_driver_flightsql import DatabaseOptions, dbapi
import pyarrow as pa


def update(conn, sql, password=None):
    with conn.cursor() as cur:
        cur.adbc_prepare(sql)
        if password is not None:
            cur.adbc_statement.bind(pa.record_batch({'password': [password]}))
        return cur.adbc_statement.execute_update()


def query(conn, sql):
    with conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchall()


def reject(action, text='Insufficient warehouse privileges'):
    try:
        action()
    except dbapi.Error as error:
        assert text in str(error), str(error)
    else:
        raise AssertionError(f'Expected rejection: {text}')


TABLE = 'idx_data.eu.raw.docs'
ALIAS = 'idx_data."eu.raw".docs'
CREATE_FTS = f'CREATE INDEX body_idx ON {ALIAS} USING INVERTED(body)'
CREATE_VECTOR = (f'CREATE INDEX vec_idx ON {TABLE} USING IVF_FLAT(v) '
                 "WITH (num_partitions=1, metric='l2')")
OPT_FTS = f"CALL optimize_fts_index('{TABLE}','body_idx')"
OPT_VECTOR = f"CALL optimize_vector_index('{ALIAS}','vec_idx')"
DROP_FTS = f"CALL drop_fts_index('{ALIAS}','body_idx')"
DROP_VECTOR = f"CALL drop_vector_index('{TABLE}','vec_idx')"


def coverage(conn, kind, name):
    return query(conn, f"SELECT indexed_rows, unindexed_rows FROM {kind}_indexes('{TABLE}') "
                       f"WHERE index_name = '{name}'")


def lifecycle(connect, password):
    with connect('operator') as admin:
        for name in ('index_owner', 'index_reader', 'index_member'):
            assert update(admin, f'CREATE USER {name} PASSWORD ?', password) == 1
        assert update(admin, 'CREATE ROLE index_operators') == 1
        assert update(admin, 'GRANT ROLE index_operators TO USER index_member') == 1
        for ns in ('idx_data', 'idx_data.eu', 'idx_data.eu.raw'):
            assert update(admin, f'CREATE NAMESPACE {ns}') == 0
            for name in ('index_owner', 'index_reader', 'index_member'):
                assert update(admin, f'GRANT USAGE ON NAMESPACE {ns} TO USER {name}') == 1
        assert update(admin, 'GRANT CREATE ON NAMESPACE idx_data.eu.raw TO USER index_owner') == 1
        with connect('index_owner') as owner, connect('index_reader') as reader, connect('index_member') as member:
            assert update(owner, f'CREATE TABLE {TABLE} (id BIGINT, body VARCHAR, v REAL[2])') == 0
            assert update(owner, f"INSERT INTO {TABLE} VALUES (1,'rust engine',[1,0]),"
                                 "(2,'rust database',[0,1]),(3,'storage',[-1,0])") == 3
            assert update(owner, f'GRANT SELECT ON TABLE {TABLE} TO USER index_reader') == 1
            for statement in (CREATE_FTS, CREATE_VECTOR, OPT_FTS, OPT_VECTOR, DROP_FTS, DROP_VECTOR):
                reject(lambda: update(reader, statement))
            reject(lambda: update(admin, CREATE_FTS))
            assert update(owner, CREATE_FTS) == 0
            assert update(owner, CREATE_VECTOR) == 0
            assert coverage(reader, 'fts', 'body_idx') == [(3, 0)]
            assert coverage(reader, 'vector', 'vec_idx') == [(3, 0)]
            # Both indexes now exist: a denied drop must leave each intact.
            reject(lambda: update(reader, DROP_FTS))
            reject(lambda: update(reader, DROP_VECTOR))
            assert coverage(reader, 'fts', 'body_idx') == [(3, 0)]
            assert coverage(reader, 'vector', 'vec_idx') == [(3, 0)]
            assert query(reader, f"SELECT id FROM fts_search('{TABLE}','body','rust') ORDER BY id") == [(1,), (2,)]
            assert query(reader, f"SELECT id FROM vector_search_ann('{TABLE}','v',[1,0],2,'l2',1) ORDER BY id") == [(1,), (2,)]
            assert update(owner, f"INSERT INTO {TABLE} VALUES (4,'rust append',[1,0.1])") == 1
            assert coverage(reader, 'fts', 'body_idx') == [(3, 1)]
            assert coverage(reader, 'vector', 'vec_idx') == [(3, 1)]
            assert update(owner, OPT_FTS) == 0
            assert update(owner, OPT_VECTOR) == 0
            assert coverage(reader, 'fts', 'body_idx') == [(4, 0)]
            assert coverage(reader, 'vector', 'vec_idx') == [(4, 0)]
            # Preparation is not a grant; execution must see the transfer.
            with owner.cursor() as prepared:
                prepared.adbc_prepare(DROP_FTS)
                assert update(admin, f'ALTER TABLE {TABLE} OWNER TO ROLE index_operators') == 0
                reject(prepared.adbc_statement.execute_update)
            reject(lambda: update(owner, OPT_VECTOR))
            assert update(admin, 'REVOKE USAGE ON NAMESPACE idx_data.eu FROM USER index_member') == 1
            reject(lambda: update(member, DROP_VECTOR))
            assert update(admin, 'GRANT USAGE ON NAMESPACE idx_data.eu TO USER index_member') == 1
            assert update(member, DROP_FTS) == 0
            assert update(member, DROP_VECTOR) == 0
            assert coverage(reader, 'fts', 'body_idx') == []
            assert coverage(reader, 'vector', 'vec_idx') == []
            assert update(member, CREATE_FTS) == 0
            assert update(member, CREATE_VECTOR) == 0
            assert update(admin, 'REVOKE ROLE index_operators FROM USER index_member') == 1
            reject(lambda: update(member, OPT_FTS))
            assert update(admin, 'GRANT ROLE index_operators TO USER index_member') == 1
            assert update(member, f'DROP TABLE {TABLE}') == 0
    print(json.dumps({'lifecycle': 'passed'}), flush=True)


def fault_case(mode):
    table = f'recovery_{mode}'
    if mode == 'before':
        return table, f'CREATE INDEX fault_fts ON {table} USING INVERTED(body)'
    return table, (f'CREATE INDEX fault_vec ON {table} USING IVF_FLAT(v) '
                   'WITH (num_partitions=1)')


def prepare_fault(connect, password, directory, mode):
    table, sql = fault_case(mode)
    with connect('operator') as admin:
        # Admin owns this fixture table; lifecycle coverage checks that admin
        # status on its own does not authorize another account's table.
        assert update(admin, f'CREATE TABLE {table} (id BIGINT, body VARCHAR, v REAL[2])') == 0
        assert update(admin, f"INSERT INTO {table} VALUES (1,'rust',[1,0]),(2,'engine',[0,1])") == 2
        if mode == 'before':
            assert update(admin, 'CREATE USER recovered_owner PASSWORD ?', password) == 1
    (directory / f'{mode}.json').write_text(json.dumps({'sql': sql, 'id': str(uuid.uuid4())}))


def submit_update(cli, port, ca, password, sql, request_id, user):
    return subprocess.run([str(cli), '--uri', f'https://localhost:{port}', '--ca-cert', str(ca),
                           '--user', user, '--password-file', '-', '--update', sql],
                          input=password + '\n', text=True,
                          env={**os.environ, 'ERICA_REQUEST_ID': request_id},
                          capture_output=True, timeout=100)


def submit(cli, port, ca, password, directory, mode, user='operator'):
    case = json.loads((directory / f'{mode}.json').read_text())
    return submit_update(cli, port, ca, password, case['sql'], case['id'], user)


def verify_fault(connect, cli, port, ca, password, directory, mode):
    table, sql = fault_case(mode)
    kind, name = ('fts', 'fault_fts') if mode == 'before' else ('vector', 'fault_vec')

    def index_rows(conn):
        return query(conn, f"SELECT indexed_rows, unindexed_rows, table_version "
                           f"FROM {kind}_indexes('{table}') WHERE index_name='{name}'")

    with connect('operator') as admin:
        assert query(admin, f'SELECT id FROM {table} ORDER BY id') == [(1,), (2,)]
        initial = index_rows(admin)
        assert initial == ([] if mode == 'before' else [(2, 0, 3)]), initial
        retry = submit(cli, port, ca, password, directory, mode)
        if mode == 'before':
            assert retry.returncode != 0 and 'fenced' in retry.stderr, retry.stderr
        else:
            assert retry.returncode == 0, retry.stderr
        assert index_rows(admin) == initial
        assert update(admin, f'ALTER TABLE {table} OWNER TO USER recovered_owner') == 0
        reject(lambda: update(admin, sql))
    with connect('recovered_owner') as owner:
        if mode == 'before':
            assert update(owner, sql) == 0
            assert index_rows(owner) == [(2, 0, 4)]
        else:
            # The former owner may read its historical outcome, not publish a
            # fresh mutation. The current owner cannot claim that request ID.
            prior_retry = submit(cli, port, ca, password, directory, mode)
            assert prior_retry.returncode == 0, prior_retry.stderr
            current_retry = submit(cli, port, ca, password, directory, mode, 'recovered_owner')
            assert current_retry.returncode != 0, current_retry.stdout
            assert 'Request ID is not available to this caller' in current_retry.stderr, current_retry.stderr
            assert index_rows(owner) == initial
            assert update(owner, f"CALL drop_vector_index('{table}','{name}')") == 0
            assert index_rows(owner) == []
        assert update(owner, f'DROP TABLE {table}') == 0
    print(json.dumps({'recovery': mode, 'passed': True}), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('phase', choices=['lifecycle', 'prepare', 'submit', 'verify'])
    parser.add_argument('--port', required=True, type=int)
    parser.add_argument('--ca', required=True, type=Path)
    parser.add_argument('--directory', required=True, type=Path)
    parser.add_argument('--mode', choices=['before', 'after'], default='before')
    parser.add_argument('--cli', type=Path, default=Path('target/debug/client-cli').resolve())
    args = parser.parse_args()
    password = 'disposable-admin-password'
    pem = args.ca.read_text()

    def connect(user):
        return dbapi.connect(f'grpc+tls://localhost:{args.port}', autocommit=True, db_kwargs={
            DatabaseOptions.TLS_ROOT_CERTS.value: pem, 'username': user, 'password': password,
        })

    if args.phase == 'lifecycle':
        lifecycle(connect, password)
    elif args.phase == 'prepare':
        prepare_fault(connect, password, args.directory, args.mode)
    elif args.phase == 'submit':
        result = submit(args.cli, args.port, args.ca, password, args.directory, args.mode)
        print(json.dumps({'exit': result.returncode, 'stdout': result.stdout, 'stderr': result.stderr}), flush=True)
        assert result.returncode != 0, 'client did not observe interruption'
    else:
        verify_fault(connect, args.cli, args.port, args.ca, password, args.directory, args.mode)


if __name__ == '__main__':
    main()
