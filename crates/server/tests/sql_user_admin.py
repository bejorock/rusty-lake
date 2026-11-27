"""Stock ADBC user administration against an already bootstrapped disposable TLS frontend."""
import argparse
from pathlib import Path
import subprocess
import uuid

import pyarrow as pa
from adbc_driver_flightsql import DatabaseOptions, dbapi

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--port", type=int, required=True)
parser.add_argument("--ca", type=Path, required=True)
parser.add_argument("--admin", default="operator")
args = parser.parse_args()


def connect(username, password):
    return dbapi.connect(f"grpc+tls://localhost:{args.port}", autocommit=True, db_kwargs={
        DatabaseOptions.TLS_ROOT_CERTS.value: args.ca.read_text(),
        "username": username, "password": password,
    })


def show(connection):
    with connection.cursor() as cursor:
        cursor.execute("SHOW USERS")
        assert [column[0] for column in cursor.description] == ["id", "username", "enabled", "is_admin"]
        return {name: (ident, enabled, admin) for ident, name, enabled, admin in cursor.fetchall()}


def update(connection, sql, *passwords):
    with connection.cursor() as cursor:
        cursor.adbc_prepare(sql)
        if passwords:
            cursor.adbc_statement.bind(pa.record_batch([pa.array(passwords, type=pa.string())], names=["password"]))
        return cursor.adbc_statement.execute_update()


def fails(callback, message, not_in=None):
    try:
        callback()
    except dbapi.Error as exc:
        assert message in str(exc), str(exc)
        assert not_in is None or not_in not in str(exc), "Password echoed in error"
    else:
        raise AssertionError(f"Expected failure: {message}")


name = 'sql_member_' + uuid.uuid4().hex
first = 'disposable-initial-password'
second = 'disposable-replacement-password'
with connect(args.admin, 'disposable-admin-password') as admin:
    assert show(admin)[args.admin][1:] == (True, True)
    fails(lambda: update(admin, f"CREATE USER {name} PASSWORD '{first}'"), 'Passwords must be bound', not_in=first)
    fails(lambda: update(admin, f'CREATE USER {name} PASSWORD ?', first, second), 'Bind exactly one')
    assert name not in show(admin)
    assert update(admin, f'CREATE USER {name} PASSWORD ?', first) == 1
    stable_id, enabled, role = show(admin)[name]
    assert enabled and not role
    fails(lambda: update(admin, f'CREATE USER {name} PASSWORD ?', first), 'Account already exists')
    with connect(name, first) as member:
        fails(lambda: show(member), 'Managed account administrator required')
        fails(lambda: update(member, f'ALTER USER {args.admin} DISABLE'), 'Managed account administrator required')
        fails(lambda: update(member, f'ALTER USER {name} PASSWORD ?', second), 'Managed account administrator required')
        fails(lambda: update(member, f'CREATE USER admin PASSWORD ?', second), 'Managed account administrator required')
        fails(lambda: update(admin, f'ALTER USER {args.admin} DISABLE'), 'existing regular user')
        assert update(admin, f'ALTER USER {name} PASSWORD ?', second) == 1
        with member.cursor() as cursor:
            fails(lambda: cursor.execute('SELECT 1').fetchall(), 'UNAUTHENTICATED')
    fails(lambda: connect(name, first), 'UNAUTHENTICATED')
    with connect(name, second) as member, member.cursor() as cursor:
        assert cursor.execute('SELECT 42').fetchall() == [(42,)]
    assert update(admin, f'ALTER USER {name} DISABLE') == 1
    assert show(admin)[name] == (stable_id, False, False)
    fails(lambda: connect(name, second), 'UNAUTHENTICATED')
    assert update(admin, f'ALTER USER {name} ENABLE') == 1
    assert show(admin)[name] == (stable_id, True, False)
    # Operator promotion cannot be performed with an SQL login; once promoted,
    # a fresh login as that same account can manage users but cannot edit peers.
    with connect(name, second) as member:
        result = subprocess.run(
            [Path('target/debug/server').resolve(), 'users', 'grant-admin', name],
            cwd='/tmp', capture_output=True, text=True, check=True, timeout=20,
        )
        assert 'Granted user administration' in result.stdout
        fails(lambda: show(member), 'UNAUTHENTICATED')
    with connect(name, second) as promoted:
        assert show(promoted)[name] == (stable_id, True, True)
        fails(lambda: update(promoted, f'ALTER USER {args.admin} PASSWORD ?', first), 'existing regular user')
        fails(lambda: update(admin, f'ALTER USER {name} DISABLE'), 'existing regular user')

    drop_name = 'sql_drop_' + uuid.uuid4().hex
    assert update(admin, f'CREATE USER {drop_name} PASSWORD ?', first) == 1
    old_id = show(admin)[drop_name][0]
    with connect(drop_name, first) as member:
        fails(lambda: update(member, f'DROP USER {drop_name}'), 'Managed account administrator required')
        fails(lambda: update(admin, f'DROP USER IF EXISTS {args.admin}'), 'regular user to drop')
        fails(lambda: update(admin, f'DROP USER {name}'), 'regular user to drop')
        assert update(admin, f'DROP USER {drop_name}') == 1
        assert drop_name not in show(admin)
        fails(lambda: connect(drop_name, first), 'UNAUTHENTICATED')
        assert update(admin, f'DROP USER IF EXISTS {drop_name}') == 0
        fails(lambda: update(admin, f'DROP USER {drop_name}'), 'Account not found')
        assert update(admin, f'CREATE USER {drop_name} PASSWORD ?', first) == 1
        assert show(admin)[drop_name][0] != old_id
        with member.cursor() as cursor:
            fails(lambda: cursor.execute('SELECT 1').fetchall(), 'UNAUTHENTICATED')
        with connect(drop_name, first) as replacement, replacement.cursor() as cursor:
            assert cursor.execute('SELECT 42').fetchall() == [(42,)]
        assert update(admin, f'ALTER USER {drop_name} DISABLE') == 1
        assert update(admin, f'DROP USER {drop_name}') == 1
print('PASS: stock Flight SQL admin can list, create, reset, disable, enable and drop; regular user denied; admin accounts protected; recreated usernames get new IDs')
