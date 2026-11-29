"""Verify the downstream provider over stock TLS Flight SQL and Ballista."""
import argparse
import json
from pathlib import Path
import re
import subprocess
import time

from adbc_driver_flightsql import DatabaseOptions, dbapi

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('fixture', type=Path)
parser.add_argument('phase', choices=('cold', 'warm', 'mismatch', 'version2'))
parser.add_argument('--psql', required=True, type=Path)
parser.add_argument('--worker-log', required=True, action='append', type=Path)
parser.add_argument('--evidence', required=True, type=Path)
args = parser.parse_args()


def cache_rows():
    return json.loads(subprocess.check_output([
        str(args.psql), '-XAt', '-h', '127.0.0.1', '-p', '59801', '-U', 'postgres',
        '-d', 'postgres', '-v', 'ON_ERROR_STOP=1', '-c',
        "SELECT coalesce(json_agg(c ORDER BY c.cache_key),'[]') FROM "
        "(SELECT cache_key,profile::json AS profile,input_text,vector,created_at,updated_at "
        "FROM erica_embedding.cache) c",
    ], text=True))


def calls():
    return [tuple(map(int, match.groups())) for log in args.worker_log
            for match in re.finditer(r'^DEMO_EMBED pid=(\d+) version=(\d+) inputs=(\d+)$',
                                     log.read_text(), re.MULTILINE)]


with dbapi.connect('grpc+tls://localhost:59860', autocommit=True, db_kwargs={
    DatabaseOptions.TLS_ROOT_CERTS.value: (args.fixture / 'tls/ca.crt').read_text(),
    'username': 'demo_admin', 'password': 'fixture-password-1234',
}) as conn:
    def update(sql):
        with conn.cursor() as cur:
            cur.adbc_prepare(sql)
            return cur.adbc_statement.execute_update()

    def query(sql):
        with conn.cursor() as cur:
            cur.execute(sql)
            return cur.fetchall()

    before = len(calls())
    if args.phase == 'cold':
        assert update('CREATE TABLE embed_docs (id BIGINT, body VARCHAR, v REAL[2])') == 0
        for i in range(12):
            label, vector = [('east', '[1.0,0.0]'), ('north', '[0.0,1.0]'),
                             ('west', '[-1.0,0.0]')][i % 3]
            assert update(f"INSERT INTO embed_docs VALUES ({i}, '{label}:{i}', {vector})") == 1
        assert update('INSERT INTO embed_docs VALUES (12, NULL, NULL)') == 1
    sql = "SELECT id, embed('default', body) AS embedded FROM embed_docs ORDER BY id"
    if args.phase == 'mismatch':
        try:
            query(sql)
        except Exception as error:
            assert 'profile differs from planned profile' in str(error), error
        else:
            raise AssertionError('Successfully ran a profile on mismatched workers')
        assert len(calls()) == before
        print('PASS: mismatched profile rejected without invoking the provider')
        raise SystemExit(0)
    scale = 2.0 if args.phase == 'version2' else 1.0
    if args.phase == 'cold':
        query('EXPLAIN ' + sql)
        assert len(calls()) == before, 'EXPLAIN invoked the provider'
    projected = query(sql)
    expected = [(i, [[scale, 0.0], [0.0, scale], [-scale, 0.0]][i % 3])
                for i in range(12)] + [(12, None)]
    assert projected == expected, projected
    search = query("SELECT id, _distance FROM vector_search('embed_docs', 'v', "
                   "embed('default', 'near east:query'), 'l2') "
                   "ORDER BY _distance, id LIMIT 4")
    assert search == [(i, (scale - 1.0) ** 2) for i in (0, 3, 6, 9)], search
    if args.phase == 'cold':
        assert update("CREATE INDEX embed_docs_ann ON embed_docs USING IVF_FLAT (v) "
                      "WITH (num_partitions = 1, metric = 'l2')") == 0
    if args.phase != 'version2':
        ann = query("SELECT id, _distance FROM vector_search_ann('embed_docs', 'v', "
                    "embed('default', 'near east:ann'), 'l2', 1) "
                    "ORDER BY _distance LIMIT 4")
        assert sorted(ann) == search, ann
    expected_calls = {'cold': 14, 'warm': 0, 'version2': 13}[args.phase]
    deadline = time.monotonic() + 8
    while True:
        new = calls()[before:]
        if sum(record[2] for record in new) >= expected_calls:
            break
        assert time.monotonic() < deadline, new
        time.sleep(0.05)
    assert sum(record[2] for record in new) == expected_calls, new
    if new:
        assert len({record[0] for record in new}) == 2, new
        assert {record[1] for record in new} == {int(scale)}, new
    rows = cache_rows()
    if args.phase == 'cold':
        assert len(rows) == 14 and {r['profile']['version'] for r in rows} == {'1'}, rows
    else:
        cold = json.loads((args.evidence / 'cold.json').read_text())['cache_rows']
        assert [r for r in rows if r['profile']['version'] == '1'] == cold
        assert len(rows) == (27 if args.phase == 'version2' else 14)
    (args.evidence / f'{args.phase}.json').write_text(json.dumps({
        'projection': projected, 'search': search, 'provider_calls': new, 'cache_rows': rows,
    }, indent=2))
    print(f'PASS {args.phase}: {len(projected)} projections, {len(search)} neighbors, '
          f'{expected_calls} input(s) to provider, {len(rows)} cache rows')
