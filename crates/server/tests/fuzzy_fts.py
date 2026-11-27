#!/usr/bin/env python3
"""Live fuzzy FTS checks using the normal Rust Flight SQL client.

FLIGHT_SQL_URI selects the service. Creates/drops only a unique test table.
"""
import os
from pathlib import Path
import subprocess
import uuid

CLIENT = Path(__file__).resolve().parents[3] / "target/debug/client-cli"
name = "fuzzy_" + uuid.uuid4().hex[:12]


def call(sql, *, update=False, fails=False):
    result = subprocess.run(
        [str(CLIENT), *(["--update"] if update else []), sql],
        env={k: v for k, v in os.environ.items() if k != "ERICA_REQUEST_ID"},
        text=True, capture_output=True, timeout=90,
    )
    if fails:
        assert result.returncode != 0, result.stdout
        return result.stdout + result.stderr
    assert result.returncode == 0, result.stdout + result.stderr
    return result.stdout


def ids(term, fuzziness=None):
    extra = "" if fuzziness is None else f",{fuzziness}"
    output = call(f"SELECT id FROM fts_search('{name}','body','{term}'{extra}) ORDER BY id")
    return [int(line.strip().strip("|").strip()) for line in output.splitlines()
            if line.strip().startswith("|") and line.strip().strip("|").strip().isdigit()]


try:
    call(f"CREATE TABLE {name} (id BIGINT, body VARCHAR)", update=True)
    call(f"INSERT INTO {name} VALUES (1,'burger'),(2,'pizza'),(3,NULL)", update=True)
    call(f"CREATE INDEX body_fts ON {name} USING INVERTED(body)", update=True)
    assert ids("burger") == [1]
    assert ids("brger") == []
    assert ids("brger", 0) == []
    assert ids("brger", 1) == [1]
    assert ids("brgr", 1) == []
    assert ids("brgr", 2) == [1]
    assert "fuzziness" in call(f"SELECT * FROM fts_search('{name}','body','brger',3)", fails=True)
    call(f"INSERT INTO {name} VALUES (4,'burger')", update=True)
    assert ids("burger") == [1, 4]
    assert "Fuzzy FTS requires full inverted-index coverage" in call(
        f"SELECT * FROM fts_search('{name}','body','brger',1)", fails=True)
    call(f"CALL optimize_fts_index('{name}','body_fts')", update=True)
    assert ids("brger", 1) == [1, 4]
    call(f"DELETE FROM {name} WHERE id=1", update=True)
    assert ids("brger", 1) == [4]
    print("PASS: Flight SQL → Ballista → Lance fuzzy FTS, defaults, validation, coverage, optimize and delete")
finally:
    call(f"DROP TABLE IF EXISTS {name}", update=True)
