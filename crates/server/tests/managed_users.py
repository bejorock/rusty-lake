"""Real PostgreSQL + TLS Flight SQL account regression. Use a fresh test database only.

Start the frontend with --auth-managed-users and --auth-max-sessions 2. Run
`before`, restart only that frontend on the same test catalog/database, then run
`after`. Supply the test database's PG_* and ERICA_CONTROL_DATABASE variables.
"""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile
import uuid

from adbc_driver_flightsql import DatabaseOptions, dbapi
import pyarrow.flight as flight

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("phase", choices=["before", "after"])
parser.add_argument("--port", type=int, required=True)
parser.add_argument("--ca", type=Path, required=True)
parser.add_argument("--state", type=Path, required=True)
parser.add_argument("--bin-dir", type=Path, default=Path("target/debug"))
args = parser.parse_args()
bin_dir = args.bin_dir.resolve()
ca_path = args.ca.resolve()
ca = ca_path.read_bytes()
location = f"grpc+tls://localhost:{args.port}"
flight_client = flight.FlightClient(location, tls_root_certs=ca)
operator = "managed_operator"
reporter = "managed_report"
operator_password = "isolated-operator-password"
old = "isolated-reporter-old-password"
new = "isolated-reporter-new-password"


def invoke(binary, commands, password=None, request_id=None):
    env = {**os.environ}
    env.pop("ERICA_REQUEST_ID", None)
    if request_id is not None:
        env["ERICA_REQUEST_ID"] = request_id
    return subprocess.run(
        [bin_dir / binary, *commands], env=env, capture_output=True, text=True,
        input=None if password is None else password + "\n", cwd=tempfile.gettempdir(), timeout=45,
    )


def admin(*command, password=None, error=None):
    result = invoke("server", ["users", *command], password)
    if error is None:
        assert result.returncode == 0, result.stderr
    else:
        assert result.returncode != 0 and error in result.stderr, result.stderr
    return result.stdout


def rows():
    output = admin("list")
    assert output.splitlines()[0] == "ID\tUSERNAME\tSTATUS"
    result = {}
    for line in output.splitlines()[1:]:
        ident, name, status = line.split("\t")
        uuid.UUID(ident)
        result[name] = (ident, status)
    return result


def login(user, password):
    return flight.FlightCallOptions(headers=[flight_client.authenticate_basic_token(user, password)])


def actions(session):
    return {action.type for action in flight_client.list_actions(session)}


def denied(fn):
    try:
        fn()
    except flight.FlightUnauthenticatedError:
        return
    raise AssertionError("Invalid credentials or revoked session were accepted")


def close(session):
    (result,) = flight_client.do_action(flight.Action("CloseSession", b""), session)
    assert result.body.to_pybytes() == b"\x08\x01"


def adbc(user, password):
    return dbapi.connect(location, autocommit=True, db_kwargs={
        DatabaseOptions.TLS_ROOT_CERTS.value: ca.decode(), "username": user, "password": password,
    })


def query(connection, sql):
    with connection.cursor() as cursor:
        return cursor.execute(sql).fetchall()


def update(connection, sql):
    with connection.cursor() as cursor:
        cursor.adbc_prepare(sql)
        return cursor.adbc_statement.execute_update()


def replay(user, password, request, sql, error=None):
    result = invoke("client-cli", [
        "--uri", f"https://localhost:{args.port}", "--ca-cert", str(ca_path), "--user", user,
        "--password-file", "-", "--update", sql,
    ], password, request)
    if error:
        assert result.returncode != 0 and error in result.stderr, result.stderr
    else:
        assert result.returncode == 0 and "Affected rows: 1" in result.stdout, result.stderr


if args.phase == "before":
    assert rows() == {}, "This regression requires an empty, disposable account database"
    admin("create", reporter, password=old, error="users bootstrap")
    admin("bootstrap", operator, password=operator_password)
    admin("bootstrap", reporter, password=old, error="already initialized")
    admin("create", reporter, password=old)
    admin("create", reporter, password=new, error="already exists")
    initial = rows()
    assert set(initial) == {operator, reporter}
    assert initial[operator][0] != initial[reporter][0]
    denied(lambda: login(reporter, new))

    first = login(reporter, old)
    other = login(operator, operator_password)
    assert "CloseSession" in actions(first) & actions(other)
    admin("reset-password", reporter, password=new)
    # The old bearer hasn't made another request, but its slot must be reusable.
    replacement = login(reporter, new)
    denied(lambda: actions(first))
    assert "CloseSession" in actions(other) & actions(replacement)
    admin("enable", reporter)  # A no-op enable must not revoke a valid session.
    assert "CloseSession" in actions(replacement)
    close(replacement)
    denied(lambda: actions(replacement))
    denied(lambda: login(reporter, old))

    table = "accounts_test_" + uuid.uuid4().hex
    with adbc(reporter, new) as connection:
        assert query(connection, "SELECT 42") == [(42,)]
        assert update(connection, f"CREATE TABLE {table} (id BIGINT)") == 0
    request = str(uuid.uuid4())
    sql = f"INSERT INTO {table} VALUES (7)"
    replay(reporter, new, request, sql)
    replay(operator, operator_password, request, sql, "not available to this caller")

    stale = login(reporter, new)
    admin("disable", reporter)
    assert rows()[reporter] == (initial[reporter][0], "disabled")
    denied(lambda: actions(stale))
    denied(lambda: login(reporter, new))
    assert "CloseSession" in actions(other)
    admin("enable", reporter)
    denied(lambda: actions(stale))
    replay(reporter, new, request, sql)
    with adbc(reporter, new) as connection:
        assert query(connection, f"SELECT * FROM {table}") == [(7,)]
    admin("disable", operator)
    denied(lambda: actions(other))
    args.state.write_text(json.dumps({"table": table, "request": request, "accounts": rows()}))
    print("PASS: live bootstrap/create/list, two-user isolation, reset/disable/enable, session slot reuse, ADBC and retry ownership")
else:
    state = json.loads(args.state.read_text())
    assert {name: list(details) for name, details in rows().items()} == state["accounts"]
    denied(lambda: login(operator, operator_password))
    denied(lambda: login(reporter, old))
    table = state["table"]
    replay(reporter, new, state["request"], f"INSERT INTO {table} VALUES (7)")
    with adbc(reporter, new) as connection:
        assert query(connection, f"SELECT * FROM {table}") == [(7,)]
        assert update(connection, f"DROP TABLE {table}") == 0
    print("PASS: account IDs, credentials, disabled status and write-retry ownership survive frontend restart")
