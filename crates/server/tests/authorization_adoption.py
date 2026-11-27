"""Adopt legacy resources and check stock Flight SQL access in a disposable pilot."""
import argparse
import json
from pathlib import Path

from protected_indexes import query, reject, update
from adbc_driver_flightsql import DatabaseOptions, dbapi


PASSWORD = 'disposable-admin-password'
TABLE = 'pilot_legacy.orders'
VIEW = 'pilot_legacy.order_ids'


def names(conn):
    return {
        table['table_name']
        for catalog in conn.adbc_get_objects(depth='all').read_all().to_pylist()
        for schema in catalog.get('catalog_db_schemas') or []
        for table in schema.get('db_schema_tables') or []
    }


def verify(connect):
    with connect('pilot_reader') as reader, connect('pilot_denied') as denied:
        assert query(reader, f'SELECT id FROM {VIEW} ORDER BY id') == [(11,), (22,)]
        assert query(reader, f'SELECT id FROM {TABLE} ORDER BY id') == [(11,), (22,)]
        assert names(reader) == {'orders', 'order_ids'}
        assert not names(denied)
        for resource in (TABLE, VIEW):
            reject(lambda: query(denied, f'SELECT id FROM {resource}'), 'not found')
        reject(lambda: query(reader, 'SHOW USERS'), 'administrator')


def check_inventory(before, after):
    assert before['catalog_generation'] == after['catalog_generation']
    assert before['catalog_version'] < after['catalog_version']
    assert not before['pending_operations'] and not after['pending_operations']
    before_resources = {tuple(x['path']): x for x in before['resources']}
    after_resources = {tuple(x['path']): x for x in after['resources']}
    resources = {('pilot_legacy',): 'namespace', ('pilot_legacy', 'orders'): 'table',
                 ('pilot_legacy', 'order_ids'): 'view'}
    assert set(before_resources) == set(after_resources) == set(resources)
    assert not before['roles'] and not before['memberships'] and not before['grants']
    accounts = {entry['username']: entry for entry in after['accounts']}
    assert set(accounts) == {'operator', 'pilot_owner', 'pilot_reader', 'pilot_denied'}
    assert all(set(a) == {'id', 'username', 'enabled', 'is_admin'} and a['enabled']
               for a in accounts.values())
    assert accounts['operator']['is_admin'] and all(not accounts[u]['is_admin']
                                                    for u in accounts if u != 'operator')
    ids = {}
    for path, kind in resources.items():
        assert before_resources[path] == {'kind': kind, 'path': list(path), 'identity': None}
        entry = after_resources[path]
        assert entry['kind'] == kind
        identity = entry['identity']
        assert identity['owner'] == {'User': accounts['pilot_owner']['id']}
        ids[kind] = identity['id']
    assert len(set(ids.values())) == 3
    role, = after['roles']
    assert role['name'] == 'pilot_readers'
    reader = accounts['pilot_reader']['id']
    assert after['memberships'] == [{'role_id': role['id'], 'user_id': reader}]
    assert {(g['resource_kind'], g['resource_id'], g['user_id'], g['role_id'], g['privilege'])
            for g in after['grants']} == {
        ('namespace', ids['namespace'], None, role['id'], 'usage'),
        ('relation', ids['table'], None, role['id'], 'select'),
        ('relation', ids['view'], reader, None, 'select'),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('phase', choices=['seed', 'adopt', 'verify', 'inventory'])
    parser.add_argument('--port', type=int, required=True)
    parser.add_argument('--directory', type=Path, required=True)
    args = parser.parse_args()
    if args.phase == 'inventory':
        def load(name):
            return json.loads((args.directory / name).read_text())
        check_inventory(load('inventory-before.json'), load('inventory-after.json'))
    else:
        pem = (args.directory / 'tls' / 'ca.pem').read_text()

        def connect(user):
            return dbapi.connect(f'grpc+tls://localhost:{args.port}', autocommit=True, db_kwargs={
                DatabaseOptions.TLS_ROOT_CERTS.value: pem, 'username': user, 'password': PASSWORD,
            })

        if args.phase == 'seed':
            with connect('operator') as admin:
                assert update(admin, 'CREATE NAMESPACE pilot_legacy') == 0
                assert update(admin, f'CREATE TABLE {TABLE} (id BIGINT)') == 0
                assert update(admin, f'INSERT INTO {TABLE} VALUES (22),(11)') == 2
                assert update(admin, f'CREATE VIEW {VIEW} AS SELECT id FROM {TABLE}') == 0
                assert query(admin, f'SELECT id FROM {VIEW} ORDER BY id') == [(11,), (22,)]
        elif args.phase == 'adopt':
            with connect('operator') as admin:
                for name in ('pilot_owner', 'pilot_reader', 'pilot_denied'):
                    assert update(admin, f'CREATE USER {name} PASSWORD ?', PASSWORD) == 1
                reject(lambda: query(admin, f'SELECT * FROM {TABLE}'), 'not found')
                assert not names(admin)
                for kind, resource in [('NAMESPACE', 'pilot_legacy'), ('TABLE', TABLE), ('VIEW', VIEW)]:
                    assert update(admin, f'ALTER {kind} {resource} OWNER TO USER pilot_owner') == 0
                assert update(admin, 'CREATE ROLE pilot_readers') == 1
                assert update(admin, 'GRANT ROLE pilot_readers TO USER pilot_reader') == 1
            with connect('pilot_owner') as owner, connect('pilot_reader') as reader:
                assert update(owner, 'GRANT USAGE ON NAMESPACE pilot_legacy TO ROLE pilot_readers') == 1
                assert update(owner, f'GRANT SELECT ON VIEW {VIEW} TO USER pilot_reader') == 1
                reject(lambda: query(reader, f'SELECT id FROM {VIEW}'), 'not found')
                assert not names(reader)
                assert update(owner, f'GRANT SELECT ON TABLE {TABLE} TO ROLE pilot_readers') == 1
            verify(connect)
        else:
            verify(connect)
    print(json.dumps({'phase': args.phase, 'passed': True}))


if __name__ == '__main__':
    main()
