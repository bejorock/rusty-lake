# Downstream extensions demo

This is an independent Cargo project. It depends on the public `controller` and `query-runtime` crates, not on private OSS modules. The same demo binary starts a Flight SQL server, a Ballista scheduler, or a Ballista executor. The demo adds two scalar functions, one aggregate, one window function, one table function, one custom scan, one standard Parquet source, and one optional logical optimizer rule. Its data is entirely synthetic and local.

## Run on a disposable fixture

Build from the repository root:

```bash
cargo build --locked --manifest-path examples/downstream-extensions/Cargo.toml
cargo build --locked -p server # OSS operator tool to bootstrap demo accounts
```

Use a private fixture directory with a **disposable** loopback PostgreSQL instance (database `postgres`) and a localhost TLS certificate signed by a test CA. This example is fixed to scheduler `59850`, Flight SQL `59860`, executor `59861`/`59862`, and the executor health port `59863`. Pick a host where those ports are free. Place `server.crt`, `server.key`, and `ca.crt` under `FIXTURE_DIR/tls/`, and create `FIXTURE_DIR/shuffle/`.

1. Set `PG_HOST`, `PG_PORT`, `PG_USER`, and `PG_PASSWORD` for the disposable PostgreSQL instance. Run `target/debug/server --control-database postgres users bootstrap demo_admin` with `fixture-password-1234` on stdin, and `users create demo_reader` with `fixture-password-5678` on stdin. These are test credentials only. From `users list`, take the admin ID and prefix it with `account:`.
2. Run the demo binary with `seed FIXTURE_DIR` to write its Parquet fixture once, and create an empty `FIXTURE_DIR/visible` marker.
3. Run `scheduler FIXTURE_DIR`, `executor FIXTURE_DIR`, and `frontend FIXTURE_DIR account:ADMIN_UUID` in separate terminals, in that order, with the appropriate PostgreSQL environment for the frontend. Run them outside the repository if you have a real deployment `.env` there. Use the demo executable at `examples/downstream-extensions/target/debug/rusty-lake-downstream-extensions-demo` unless you set `CARGO_TARGET_DIR`.
4. With `adbc-driver-flightsql` and `pyarrow` installed, run `python examples/downstream-extensions/verify.py FIXTURE_DIR`. It uses stock clients to check queries, metadata visibility, write isolation and revocation. The test only removes the marker temporarily; this is a fixture policy, not a production authorization mechanism.
5. To verify aggregate execution across two workers, also create `FIXTURE_DIR/shuffle-b/` and start `executor-b FIXTURE_DIR` using ports `59871`–`59873`. Capture each executor's output in a separate log, then run:

   ```bash
   python examples/downstream-extensions/verify_aggregates.py FIXTURE_DIR \
     --worker-log /path/to/worker-a.log --worker-log /path/to/worker-b.log \
     --evidence /path/to/aggregate-results
   ```

   The test checks global and grouped results, the aggregate alias, `FILTER`, NULL and empty input, and rejection in `INSERT` and persisted `CREATE VIEW`. Worker logs confirm partial updates on two processes and a state merge. The weighted average is test code, not an OSS built-in.

6. On the same fixture, verify the test-only window function with `PARTITION BY` and both sort directions. The script checks all output rows against a reference, confirms execution in the worker logs, and verifies that the function cannot be used in writes or persisted views.

   ```bash
   python examples/downstream-extensions/verify_windows.py FIXTURE_DIR \
     --worker-log /path/to/worker-a.log --worker-log /path/to/worker-b.log \
     --evidence /path/to/window-results
   ```

7. Verify window partition-key filters across a Ballista shuffle with the same two workers:

   ```bash
   python examples/downstream-extensions/verify_window_partition_order.py FIXTURE_DIR \
     --worker-log /path/to/worker-a.log --worker-log /path/to/worker-b.log \
     --evidence /path/to/window-partition-order-results
   ```

   The regression checks existing and missing groups, sort direction, composite and NULL keys, and built-in and downstream functions. It records the distributed plan and verifies that the existing-group query scanned all 12 fragments across both workers.

8. Compare read planning with and without the logical optimizer using the same two workers:

   ```bash
   python examples/downstream-extensions/verify_planning.py FIXTURE_DIR baseline \
     --worker-log /path/to/worker-a.log --worker-log /path/to/worker-b.log \
     --evidence /path/to/planning-results
   ```

   Stop only the demo frontend and restart it with `frontend-with-optimizer FIXTURE_DIR account:ADMIN_UUID`. Repeat the command with `optimized` instead of `baseline`, using the same evidence directory. The test verifies the `EXPLAIN` difference, compares rows, and confirms that the join scanned all 12 Lance fragments across both workers. The demo connector itself has one partition.

9. To verify a downstream embedding provider, use a **fresh** isolated fixture with two workers and PostgreSQL on `59801`. Start the frontend and both workers with `DEMO_EMBEDDINGS=1`, and point the workers' `EMBEDDING_CACHE_PG_HOST`, `EMBEDDING_CACHE_PG_PORT`, `EMBEDDING_CACHE_PG_USER` and `EMBEDDING_CACHE_DATABASE` at that disposable cache. Run:

   ```bash
   python examples/downstream-extensions/verify_embeddings.py FIXTURE_DIR cold \
     --psql /path/to/psql --worker-log /path/to/worker-a.log \
     --worker-log /path/to/worker-b.log --evidence /path/to/embedding-results
   ```

   Repeat with `warm` to verify no provider calls. Restart just the frontend with `DEMO_EMBEDDING_VERSION=2` and run `mismatch` to verify rejection on the version 1 workers. Then restart both workers with version 2 and run `version2`, passing the new worker logs. Both profiles share the same database, but use different cache entries. This fixture does not call OpenAI or any remote provider.

10. To verify delegated login, use a fresh fixture and put the pre-provisioned `demo_admin` and `demo_reader` UUIDs from `users list` in `FIXTURE_DIR/identity-admin` and `FIXTURE_DIR/identity-reader`, respectively (one plain UUID per file). With the ordinary demo frontend running, seed local permissions:

   ```bash
   python examples/downstream-extensions/verify_identity.py FIXTURE_DIR seed \
     --evidence /path/to/identity-seed.json
   ```

   Stop only the demo frontend. Start it as `frontend-with-identity FIXTURE_DIR account:ADMIN_UUID`, keeping the same PostgreSQL and warehouse. Repeat the command with `delegated` and a different evidence path. The demo checks that directory-style aliases use the same local grants, that local password fallback is disabled, and that disabled accounts cannot log in or reuse an existing session. Its fixed credentials and identity mappings are test fixtures only.

11. To verify the deny-only warehouse read hook, use a fresh fixture with the `identity-reader` UUID file from step 10. Start the frontend as `frontend-with-read-policy FIXTURE_DIR account:READER_UUID`. Run:

   ```bash
   python examples/downstream-extensions/verify_read_policy.py FIXTURE_DIR \
     --evidence /path/to/read-policy-results.json
   ```

   The script changes a local fixture policy while existing client connections, a prepared query, and issued tickets are live. It checks ordinary SQL, dependent views, search, discovery, and plain `INSERT … VALUES`. The INSERT source test also checks direct and prepared updates and uses `psql` to confirm rejected requests leave no durable write record:

   ```bash
   python examples/downstream-extensions/verify_insert_sources.py FIXTURE_DIR \
     --psql /path/to/psql --evidence /path/to/insert-source-results.json
   ```

12. Stop the disposable processes and discard the fixture.

See [the extension contract](../../docs/architecture/QUERY_EXTENSIONS.md) for the supported APIs and operational boundaries. The demo uses test fixtures, not production credentials or services.
