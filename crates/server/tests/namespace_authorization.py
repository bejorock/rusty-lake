"""Stock ADBC namespace authorization tests. Use a disposable preview server only."""
import argparse
from pathlib import Path

import pyarrow as pa
from adbc_driver_flightsql import DatabaseOptions, dbapi

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--port", type=int, required=True)
parser.add_argument("--ca", type=Path, required=True)
parser.add_argument("--phase", choices=["before", "after"], required=True)
args = parser.parse_args()
password = "disposable-admin-password"


def connect(name):
    return dbapi.connect(f"grpc+tls://localhost:{args.port}", autocommit=True, db_kwargs={
        DatabaseOptions.TLS_ROOT_CERTS.value: args.ca.read_text(),
        "username": name, "password": password,
    })


def update(conn, sql, *params):
    with conn.cursor() as cur:
        cur.adbc_prepare(sql)
        if params:
            cur.adbc_statement.bind(pa.record_batch([pa.array(params)], names=["password"]))
        return cur.adbc_statement.execute_update()


def denied(fn, expected):
    try:
        fn()
    except dbapi.Error as error:
        # ADBC reports a driver status plus the underlying gRPC status.
        grpc = {"PERMISSION_DENIED": "(PermissionDenied;", "FAILED_PRECONDITION": "(FailedPrecondition;",
                "UNAUTHENTICATED": "(Unauthenticated;"}
        assert grpc.get(expected, expected) in str(error), str(error)
    else:
        raise AssertionError(f"Expected {expected}")


with connect("operator") as admin:
    if args.phase == "before":
        for user in ("alice", "bob"):
            assert update(admin, f"CREATE USER {user} PASSWORD ?", password) == 1
        for role in ("readers", "writers", "team", "forgotten"):
            assert update(admin, f"CREATE ROLE {role}") == 1
        denied(lambda: update(admin, 'CREATE ROLE "Lakehouse_Admin"'), "PERMISSION_DENIED")
        denied(lambda: update(admin, 'GRANT ROLE lakehouse_admin TO USER alice'), "PERMISSION_DENIED")
        assert update(admin, "CREATE NAMESPACE sales") == 0
        assert update(admin, "CREATE NAMESPACE sales.finance") == 0
        assert update(admin, "ALTER NAMESPACE legacy OWNER TO USER operator") == 0
        assert update(admin, "ALTER NAMESPACE legacy.old OWNER TO ROLE forgotten") == 0
        denied(lambda: update(admin, "DROP ROLE forgotten"), '"legacy"."old"')
        assert update(admin, "ALTER NAMESPACE legacy.old OWNER TO USER operator") == 0
        assert update(admin, "DROP ROLE forgotten") == 1
        denied(lambda: update(admin, "DROP NAMESPACE sales"), "not empty")
        for role in ("readers", "writers", "team"):
            assert update(admin, f"GRANT ROLE {role} TO USER alice") == 1
        assert update(admin, "GRANT ROLE team TO USER bob") == 1
        assert update(admin, "GRANT CREATE ON NAMESPACE sales TO ROLE writers") == 1
        with connect("alice") as alice, connect("bob") as bob:
            denied(lambda: update(alice, "CREATE ROLE nope"), "PERMISSION_DENIED")
            denied(lambda: update(alice, "CREATE NAMESPACE at_root"), "PERMISSION_DENIED")
            denied(lambda: update(alice, "CREATE NAMESPACE sales.archive"), "PERMISSION_DENIED")
            assert update(admin, "GRANT USAGE ON NAMESPACE sales TO ROLE readers") == 1
            assert update(alice, "CREATE NAMESPACE sales.archive") == 0
            assert update(alice, "CREATE NAMESPACE sales.archive.year2026") == 0
            assert update(alice, "DROP NAMESPACE sales.archive.year2026") == 0
            denied(lambda: update(alice, "CREATE NAMESPACE sales.finance.wrong"), "PERMISSION_DENIED")
            denied(lambda: update(alice, "DROP NAMESPACE sales.finance"), "PERMISSION_DENIED")
            denied(lambda: update(alice, "ALTER NAMESPACE sales.archive OWNER TO USER bob"), "PERMISSION_DENIED")
            denied(lambda: update(admin, "DROP USER alice"), '"sales"."archive"')
            assert update(alice, "GRANT USAGE, CREATE ON NAMESPACE sales.archive TO USER bob") == 2
            denied(lambda: update(bob, "CREATE NAMESPACE sales.archive.no_traversal"), "PERMISSION_DENIED")
            assert update(admin, "GRANT USAGE ON NAMESPACE sales TO USER bob") == 1
            assert update(bob, "CREATE NAMESPACE sales.archive.bob_child") == 0
            assert update(bob, "DROP NAMESPACE sales.archive.bob_child") == 0
            prepared_sql = "CREATE NAMESPACE sales.revocation_check"
            with alice.cursor() as prepared:
                prepared.adbc_prepare(prepared_sql)
                assert update(admin, "REVOKE ROLE writers FROM USER alice") == 1
                denied(prepared.adbc_statement.execute_update, "PERMISSION_DENIED")
            assert update(admin, "GRANT CREATE ON NAMESPACE sales TO USER alice") == 1
            assert update(alice, prepared_sql) == 0
            assert update(alice, "DROP NAMESPACE sales.revocation_check") == 0
            assert update(alice, "ALTER NAMESPACE sales.archive OWNER TO ROLE team") == 0
            denied(lambda: update(admin, "DROP ROLE team"), '"sales"."archive"')
            denied(lambda: update(admin, "DROP NAMESPACE sales.archive"), "PERMISSION_DENIED")
            assert update(admin, "DROP USER alice") == 1
            denied(lambda: update(alice, "CREATE NAMESPACE sales.archive.ex_user"), "UNAUTHENTICATED")
            assert update(bob, "CREATE NAMESPACE sales.archive.team_child") == 0
            assert update(bob, "DROP NAMESPACE sales.archive.team_child") == 0
        # Legacy catalog DDL and the unrestricted operational catalog are disabled.
        with admin.cursor() as cur:
            denied(lambda: cur.execute("SELECT * FROM system.tables"), "not found")
        denied(lambda: update(admin, "CREATE SCHEMA sales.x"), "FAILED_PRECONDITION")
        # Namespace grants do not allow root creation. The administrator can
        # create the same target, proving the refused upload did not publish it.
        batch = pa.table({"id": [1]})
        with connect("bob") as bob, bob.cursor() as cur:
            denied(lambda: cur.adbc_ingest("namespace_root_upload", batch), "PERMISSION_DENIED")
        with admin.cursor() as cur:
            assert cur.adbc_ingest("namespace_root_upload", batch) == 1
            cur.execute("SELECT id FROM namespace_root_upload")
            assert cur.fetchall() == [(1,)]
    else:
        with connect("bob") as bob:
            assert update(bob, "CREATE NAMESPACE sales.archive.after_restart") == 0
            assert update(bob, "DROP NAMESPACE sales.archive.after_restart") == 0
            assert update(bob, "DROP NAMESPACE sales.archive") == 0
            assert update(admin, "DROP ROLE team") == 1
            assert update(admin, "CREATE NAMESPACE sales.archive") == 0
            denied(lambda: update(bob, "CREATE NAMESPACE sales.archive.stale_grant"), "PERMISSION_DENIED")
        assert update(admin, "DROP USER bob") == 1
print(f"Namespace authorization ({args.phase}) passed")
