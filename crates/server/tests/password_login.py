"""Exercise password login over TLS against a disposable frontend and Ballista.

Requires PyArrow and the stock ADBC Flight SQL driver. Use a test certificate and
alice/bob accounts in the test frontend. Never run against an existing warehouse.
"""
import argparse
import os
from pathlib import Path
import subprocess
import tempfile
import uuid

from adbc_driver_flightsql import DatabaseOptions, dbapi
import pyarrow as pa
import pyarrow.flight as flight

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--port", type=int, required=True)
parser.add_argument("--ca", type=Path, required=True)
parser.add_argument("--client", type=Path, default=Path("target/debug/client-cli"))
profile = parser.add_mutually_exclusive_group()
profile.add_argument("--lifecycle-only", action="store_true", help="Use a two-session limit and normal TTL")
profile.add_argument("--expiry-only", type=float, metavar="TTL", help="Use a two-session limit and this short TTL")
args = parser.parse_args()
alice = os.environ["ERICA_TEST_ALICE_PASSWORD"]
bob = os.environ["ERICA_TEST_BOB_PASSWORD"]
ca = args.ca.read_bytes()
location = f"grpc+tls://localhost:{args.port}"
tls_options = {DatabaseOptions.TLS_ROOT_CERTS.value: ca.decode()}
client = flight.FlightClient(location, tls_root_certs=ca)
table = "login_" + uuid.uuid4().hex


def denied(fn, error_type, message=None):
    try:
        fn()
    except error_type as exc:
        if message is not None:
            assert message in str(exc), type(exc).__name__
    else:
        raise AssertionError("Request unexpectedly succeeded")


def credentials(username, password):
    return {**tls_options, "username": username, "password": password}


def update(connection, sql):
    with connection.cursor() as cur:
        cur.adbc_prepare(sql)
        return cur.adbc_statement.execute_update()


def query(connection, sql):
    with connection.cursor() as cur:
        return cur.execute(sql).fetchall()


def cli(username, *commands, request_id=None, ca_file=args.ca, tls=True):
    password = {"alice": alice, "bob": bob}[username]
    env = dict(os.environ)
    env.pop("ERICA_REQUEST_ID", None)
    # Deliberately wrong fallbacks prove the supplied connection flags win.
    env.update(FLIGHT_SQL_USER="wrong-user", FLIGHT_SQL_URI="http://127.0.0.1:1", FLIGHT_SQL_PASSWORD="wrong-password")
    env.pop("FLIGHT_SQL_CA_CERT", None)
    if request_id is not None:
        env["ERICA_REQUEST_ID"] = request_id
    flags = ["--uri", f"{'https' if tls else 'http'}://localhost:{args.port}", "--user", username]
    if ca_file is not None:
        env["FLIGHT_SQL_CA_CERT"] = "/nonexistent-test-ca.pem"
        flags += ["--ca-cert", str(ca_file)]
    def invoke(password_path, input_text=None):
        return subprocess.run([args.client.resolve(), *flags, "--password-file", password_path, *commands],
                              env=env, input=input_text, text=True, capture_output=True, timeout=30)
    if request_id is not None:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8") as secret:
            secret.write(password + "\n")
            secret.flush()
            return invoke(secret.name)
    return invoke("-", password + "\n")


def close_session(options):
    # Flight.proto: empty request and CloseSessionResult { status: CLOSED = 1 }.
    result, = client.do_action(flight.Action("CloseSession", b""), options)
    assert result.body.to_pybytes() == b"\x08\x01"


def lifecycle():
    def login():
        header = client.authenticate_basic_token("alice", alice)
        return flight.FlightCallOptions(headers=[header])

    def new_adbc():
        return dbapi.connect(location, autocommit=True, db_kwargs=credentials("alice", alice))

    type_url = b"type.googleapis.com/arrow.flight.protocol.sql.CommandGetCatalogs"
    descriptor = flight.FlightDescriptor.for_command(bytes([10, len(type_url)]) + type_url)
    first, second = login(), login()
    assert "CloseSession" in {action.type for action in client.list_actions(first)}
    ticket = client.get_flight_info(descriptor, first).endpoints[0].ticket
    cap_error = (pa.ArrowInvalid, flight.FlightServerError)
    denied(login, cap_error, "Too many active login sessions")
    close_session(first)
    denied(lambda: client.do_get(ticket, first).read_all(), flight.FlightUnauthenticatedError)
    assert client.get_flight_info(descriptor, second).endpoints

    if args.expiry_only is not None:
        import time

        time.sleep(args.expiry_only + 0.2)
        denied(lambda: client.get_flight_info(descriptor, second), flight.FlightUnauthenticatedError, "expired")
        replacement, remaining = login(), login()
        denied(login, cap_error, "Too many active login sessions")
        close_session(replacement)
        close_session(remaining)
        print("PASS: abandoned session expires and frees a login slot")
        return

    # ADBC's own close must free the only available slot for the next login.
    for _ in range(3):
        with new_adbc() as connection:
            assert query(connection, "SELECT 42") == [(42,)]
            denied(login, cap_error, "Too many active login sessions")
    # So must the CLI's normal exit, including when a statement fails.
    for sql, exit_success in [("SELECT 42", True), ("SELECT * FROM no_such_table", False), ("SELECT 42", True)]:
        result = cli("alice", sql)
        assert (result.returncode == 0) == exit_success, result.stderr
        assert "Too many active login sessions" not in result.stderr
    close_session(second)
    print("PASS: standard CloseSession, independent logins, configurable cap, ADBC/CLI slot reuse")


if args.lifecycle_only or args.expiry_only is not None:
    lifecycle()
    raise SystemExit(0)

# GetFlightInfo requires valid auth even before the server inspects the descriptor.
probe = flight.FlightDescriptor.for_command(b"")
for headers in [[], [(b"authorization", b"Bearer " + b"x" * 43)],
                [(b"authorization", b"Basic eDp5")]]:
    denied(lambda: client.get_flight_info(probe, flight.FlightCallOptions(headers=headers)),
           flight.FlightUnauthenticatedError)
denied(lambda: client.authenticate_basic_token("alice", "wrong"), flight.FlightUnauthenticatedError)
denied(lambda: client.authenticate_basic_token("missing", "wrong"), flight.FlightUnauthenticatedError)

# Both sessions use the standard Flight handshake. A leaked ticket (even at
# the same username) is useless in another session and wasn't consumed by it.
assert_auth = lambda user, password: flight.FlightCallOptions(headers=[client.authenticate_basic_token(user, password)])
alice_session = assert_auth("alice", alice)
alice_new_session = assert_auth("alice", alice)
bob_session = assert_auth("bob", bob)
catalogs = b"type.googleapis.com/arrow.flight.protocol.sql.CommandGetCatalogs"
# Protobuf Any with its type_url field, with no payload for CommandGetCatalogs.
assert len(catalogs) < 128
catalog_command = flight.FlightDescriptor.for_command(bytes([10, len(catalogs)]) + catalogs)
info = client.get_flight_info(catalog_command, alice_session)
(ticket,) = [endpoint.ticket for endpoint in info.endpoints]
for other in [alice_new_session, bob_session]:
    denied(lambda: client.do_get(ticket, other).read_all(), pa.ArrowKeyError, "missing")
assert "catalog_name" in client.do_get(ticket, alice_session).read_all().column_names

valid = cli("alice", "SELECT 42 AS answer")
assert valid.returncode == 0 and "42" in valid.stdout, "CLI login via flags and stdin failed"
assert cli("alice", "SELECT 1", ca_file=None).returncode != 0, "accepted untrusted CA"
plain = cli("alice", "SELECT 1", tls=False)
assert plain.returncode != 0 and "requires an https://" in plain.stderr

with dbapi.connect(location, autocommit=True, db_kwargs=credentials("alice", alice)) as connection:
    assert query(connection, "SELECT 42 AS answer") == [(42,)]
    denied(lambda: dbapi.connect(location, autocommit=True, db_kwargs=tls_options).cursor().execute("SELECT 1"), dbapi.Error)
    assert update(connection, f"CREATE TABLE {table} (id BIGINT)") == 0
    try:
        request_id = str(uuid.uuid4())
        sql = f"INSERT INTO {table} VALUES (7)"
        first = cli("alice", "--update", sql, request_id=request_id)
        retry = cli("alice", "--update", sql, request_id=request_id)
        assert first.returncode == retry.returncode == 0
        assert "Affected rows: 1" in first.stdout and "Affected rows: 1" in retry.stdout
        cross_user = cli("bob", "--update", sql, request_id=request_id)
        assert cross_user.returncode != 0 and "not available to this caller" in cross_user.stderr
        assert query(connection, f"SELECT * FROM {table}") == [(7,)]
        with dbapi.connect(location, autocommit=True, db_kwargs=credentials("bob", bob)) as other:
            assert query(other, f"SELECT * FROM {table}") == [(7,)], "login is not table authorization"
    finally:
        assert update(connection, f"DROP TABLE {table}") == 0

for session in [alice_session, alice_new_session, bob_session]:
    close_session(session)

print("PASS: TLS trust, missing/invalid credentials, standard ADBC and CLI login, ticket isolation, prepared DDL and write retry ownership")
