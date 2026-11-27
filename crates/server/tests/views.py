"""Isolated Flight SQL view smoke test; restart the frontend between phases."""
import argparse
import os
from pathlib import Path
import subprocess
import uuid

parser = argparse.ArgumentParser()
parser.add_argument("phase", choices=("before", "after"))
parser.add_argument("--flight", required=True, help="HTTP Flight endpoint for client-cli")
parser.add_argument("--client", default="target/debug/client-cli")
parser.add_argument("--evidence", type=Path, required=True)
args = parser.parse_args()
args.evidence.mkdir(parents=True, exist_ok=True)


def run(sql, *, update=False, error=None, request_id=None):
    env = dict(os.environ, FLIGHT_SQL_URI=args.flight)
    env.pop("ERICA_REQUEST_ID", None)
    if request_id:
        env["ERICA_REQUEST_ID"] = request_id
    command = [args.client, *(["--update"] if update else []), sql]
    result = subprocess.run(command, env=env, text=True, capture_output=True, timeout=60)
    with (args.evidence / f"{args.phase}.log").open("a") as log:
        log.write(f"\n{sql}\n{result.stdout}{result.stderr}")
    if error is not None:
        assert result.returncode != 0 and error in result.stderr, result
    else:
        assert result.returncode == 0, result
    return result.stdout


def ddl(sql, **kwargs):
    return run(sql, update=True, **kwargs)


def scalar(sql):
    result = run(sql)
    cells = [line.split("|")[1].strip() for line in result.splitlines() if line.startswith("|")]
    assert len(cells) == 2, (sql, cells)
    return cells[1]


def check(sql, expected):
    actual = scalar(sql)
    assert actual == str(expected), (sql, actual, expected)


view_count = "SELECT COUNT(*) AS n FROM view_demo.system.write_operations WHERE table_name = 'customer_totals' AND state = 'committed'"


if args.phase == "before":
    ddl("CREATE DATABASE view_demo")
    ddl("CREATE TABLE view_demo.public.orders (id BIGINT, amount BIGINT)")
    ddl("CREATE TABLE view_demo.public.customers (id BIGINT)")
    ddl("INSERT INTO view_demo.public.orders VALUES (1, 10), (1, 20), (2, 40)")
    ddl("INSERT INTO view_demo.public.customers VALUES (1), (2)")
    create = """CREATE VIEW view_demo.public.customer_totals AS
SELECT o.id, SUM(o.amount) AS total
FROM view_demo.public.orders o JOIN view_demo.public.customers c ON o.id = c.id GROUP BY o.id"""
    initial = int(scalar(view_count))
    request_id = str(uuid.uuid4())
    ddl(create, request_id=request_id)
    ddl(create, request_id=request_id)
    check(view_count, initial + 1)
    (args.evidence / "view-count.txt").write_text(str(initial + 1))
    check("SELECT total FROM view_demo.public.customer_totals WHERE id = 1", 30)
    check("WITH totals AS (SELECT * FROM view_demo.public.customer_totals) SELECT COUNT(*) AS n FROM totals WHERE total >= 30", 2)
    check("SELECT table_type FROM view_demo.information_schema.tables WHERE table_name = 'customer_totals'", "VIEW")
    check("SELECT COUNT(*) AS n FROM view_demo.information_schema.columns WHERE table_name = 'customer_totals'", 2)
    ddl("CREATE TABLE view_demo.public.savings (id BIGINT, amount BIGINT)")
    ddl("INSERT INTO view_demo.public.savings SELECT id, total FROM view_demo.public.customer_totals WHERE id = 2")
    check("SELECT amount FROM view_demo.public.savings", 40)
    ddl("DROP TABLE view_demo.public.savings")
    ddl("CREATE VIEW view_demo.public.first_order AS SELECT amount FROM view_demo.public.orders WHERE amount >= 20 ORDER BY amount LIMIT 1")
    check("SELECT amount FROM view_demo.public.first_order", 20)
    check("SELECT COUNT(*) FROM view_demo.public.first_order WHERE amount > 20", 0)
    ddl("DROP VIEW view_demo.public.first_order")
    ddl("DROP TABLE view_demo.public.orders", error="referenced by a view")
    ddl("DROP TABLE view_demo.public.customer_totals", error="held by a view")
    ddl("CREATE VIEW view_demo.public.nested AS SELECT * FROM view_demo.public.customer_totals", error="customer_totals")
    ddl("INSERT INTO view_demo.public.orders VALUES (1, 5)")
    ddl("DELETE FROM view_demo.public.orders WHERE amount = 20")
    check("SELECT total FROM view_demo.public.customer_totals WHERE id = 1", 15)
    check("SELECT COUNT(*) AS n FROM system.write_operations WHERE state = 'pending'", 0)
else:
    check("SELECT total FROM view_demo.public.customer_totals WHERE id = 1", 15)
    check(view_count, (args.evidence / "view-count.txt").read_text())
    ddl("DROP VIEW view_demo.public.customer_totals")
    ddl("DROP VIEW IF EXISTS view_demo.public.customer_totals")
    ddl("DROP TABLE view_demo.public.orders")
    ddl("DROP TABLE view_demo.public.customers")
    ddl("DROP DATABASE view_demo")
    check("SELECT COUNT(*) AS n FROM system.write_operations WHERE state = 'pending'", 0)
print(f"PASS: {args.phase}")
