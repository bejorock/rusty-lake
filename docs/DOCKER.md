# Run rusty-lake with Docker Compose

Use Docker Engine 28 or newer with BuildKit/Buildx and Docker Compose **2.30+**. All commands run from the rusty-lake source checkout. Compose builds one image containing the matching server, scheduler, executor, and client. No host Rust installation is needed. The first build downloads and compiles the Rust dependencies; budget several GB of RAM and tens of GB of disk for the build cache. Set `CARGO_BUILD_JOBS=1` if the compiler is killed under memory pressure.

## Local quickstart

```sh
docker compose up --build -d --wait
docker compose exec -T server client-cli 'SELECT 1 AS value'
docker compose exec -T server client-cli --update 'CREATE TABLE events (id BIGINT)'
docker compose exec -T server client-cli --update 'INSERT INTO events VALUES (42)'
docker compose exec -T server client-cli 'SELECT id FROM events'
```

The last query should return `42`. This configuration is unauthenticated: Flight SQL and the compute services listen on loopback **inside** a shared container network namespace, with no ports published to the host. Use `docker compose exec server client-cli --interactive` for an interactive session. Only run trusted services on the Compose network.

The `warehouse` and `control` named volumes keep the catalog and local write journal. `docker compose down` removes the containers but preserves these volumes. `down -v` deletes their data. Run `docker compose logs server scheduler executor` to troubleshoot. Use a different Compose project (`-p NAME`) for a fresh, independent local warehouse.

## Deploy one protected warehouse

Use the secure override for TLS, managed accounts, [warehouse authorization](ACCESS.md#warehouse-authorization-preview), and a host-published Flight SQL port. Do not reuse the unprotected demo's catalog or control state. This example uses a separate project named `lake-secure`; keep that project name on every command.

1. Create a dedicated, empty PostgreSQL control database and login that can initialize its schemas. It must be reachable from the Compose network over a **trusted private connection**; the application does not use PostgreSQL TLS. `localhost` inside the container is not the Docker host. Do not publish the database to clients.
2. Create a private local directory with `install -d -m 0700 .docker`. Create `.docker/control.env` with mode `0600`. Set its values for your database; the raw env file format takes values literally, without quotes or interpolation:

   ```dotenv
   PG_HOST=db.internal.example
   PG_PORT=5432
   PG_USER=rusty_lake
   PG_PASSWORD=REPLACE_ME
   ERICA_CONTROL_DATABASE=rusty_lake_control
   ```

3. Put the PEM server certificate chain and private key in `.docker/tls/server.pem` and `.docker/tls/server.key`. Use a certificate matching the client hostname (`localhost` below); give only the server's container UID/GID `1200:1200` read access to the private key. For a rootful Linux engine without UID remapping, set the TLS directory owner to `1200:1200` and mode `0700`, and the key to `0600` with the same owner. Under UID remapping, use the corresponding host IDs. Keep the trusted CA certificate and client password on the client side. Only `server` receives the PostgreSQL settings and TLS mount.
4. Build, bootstrap the first managed user, then start the frontend and executor. In Bash:

   ```bash
   lake() { docker compose -p lake-secure -f compose.yaml -f compose.secure.yaml "$@"; }
   lake build server
   lake up -d --wait scheduler
   read -rs -p 'Initial password for alice: ' password; printf '\n' >&2
   printf '%s\n' "$password" | lake run --rm --no-deps -T server server users bootstrap alice
   unset password
   lake up -d --wait
   ```

5. From the host, connect with `client-cli` built from [the same revision](SETUP.md), or use another [Flight SQL client](SQL.md). In Bash, for example:

   ```bash
   read -rs -p 'Password for alice: ' password; printf '\n' >&2
   printf '%s\n' "$password" | client-cli --uri https://localhost:50060 \
     --ca-cert ./lake-ca.pem --user alice --password-file - 'SELECT 1 AS value'
   unset password
   ```

Only TLS Flight SQL is published, on `127.0.0.1:50060` by default. Set `FLIGHT_PORT` to change the host port or `FLIGHT_HOST_IP` to publish on a specific trusted interface. For remote clients, use a matching certificate name and restrict incoming traffic to your clients with network controls. Do not publish the scheduler, worker, or PostgreSQL ports. Docker host and daemon administrators can inspect container environments and mounts; keep access restricted and avoid printing resolved Compose config with real credentials.

### Use S3-compatible storage

Provision a private bucket and set `CATALOG_ROOT=s3://YOUR_BUCKET/warehouse` in the Compose environment **before** bootstrapping a new secured catalog. Give the server and executor the native `S3_*` settings from [shared object storage](SETUP.md#use-shared-object-storage). Use a private `.docker/storage.env` and add `.docker/compose.storage.yaml`:

```yaml
services:
  server:
    env_file:
      - path: .docker/storage.env
        format: raw
  executor:
    env_file:
      - path: .docker/storage.env
        format: raw
```

Add `-f .docker/compose.storage.yaml` to the `lake` function, after the secure override. Paths in an override are relative to `compose.yaml`. Use a reachable endpoint (not host `localhost`), HTTPS, and a dedicated storage identity. The scheduler does not need this native warehouse identity.

For [`read_parquet` and `read_csv`](ACCESS.md#read-parquet-and-csv-from-object-storage), use the secured stack and a **separate**, read-only identity. Add an equivalent private, raw-format `env_file` for `RUSTY_LAKE_FILE_READ_*` to **all three** services (server, scheduler and executor), then issue the required SQL role grants. Never grant raw access to the native warehouse bucket.

### Maintain the stack

Back up the catalog (local volume or object store) and its associated control state together; see [recovery and operations](OPERATIONS.md). Drain clients before stopping or upgrading. Keep the same project name, catalog root and control database on restart. After a restart of the host, run `lake up -d --wait`. For an upgrade, `lake down`, check out the new revision, and run `lake up --build -d --wait`; rebuild all services together, and never add `-v` for a normal upgrade. After a settings change use `up` to recreate affected containers; if the scheduler container is replaced, recreate all three services so they rejoin the same network namespace.
