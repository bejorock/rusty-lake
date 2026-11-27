-- Control schema v1. All application SQL uses qualified names.
CREATE SCHEMA IF NOT EXISTS erica_control;
CREATE TABLE IF NOT EXISTS erica_control.schema_version (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    version integer NOT NULL CHECK (version = 1)
);
INSERT INTO erica_control.schema_version VALUES (true, 1) ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS erica_control.catalog_roots (
    id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    root text NOT NULL UNIQUE,
    epoch bigint NOT NULL DEFAULT 0
);
-- Empty in ordinary installations. Once bound, an updated server refuses
-- to serve the root without preview authorization, using this same database.
CREATE TABLE IF NOT EXISTS erica_control.namespace_preview (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    root text NOT NULL REFERENCES erica_control.catalog_roots(root)
);
CREATE TABLE IF NOT EXISTS erica_control.write_operations (
    root_id integer NOT NULL REFERENCES erica_control.catalog_roots(id),
    id text NOT NULL,
    payload jsonb NOT NULL,
    database_name text GENERATED ALWAYS AS (payload->'key'->>0) STORED NOT NULL,
    schema_name text GENERATED ALWAYS AS (payload->'key'->>1) STORED NOT NULL,
    table_name text GENERATED ALWAYS AS (payload->'key'->>2) STORED NOT NULL,
    state text GENERATED ALWAYS AS (payload->>'state') STORED NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (root_id, id),
    CHECK (id = payload->>'id'),
    CHECK (state IN ('pending', 'committed', 'fenced')),
    CHECK (jsonb_array_length(payload->'key') = 3),
    CHECK ((state = 'committed' AND jsonb_typeof(payload->'rows') = 'number' AND (payload->>'rows')::bigint >= 0)
        OR (state IN ('pending', 'fenced') AND payload->'rows' = 'null'::jsonb))
);
CREATE UNIQUE INDEX IF NOT EXISTS one_write_per_client_request
    ON erica_control.write_operations(root_id, (payload->>'request_id'))
    WHERE payload->>'request_id' IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS one_pending_write_per_destination
    ON erica_control.write_operations(root_id, database_name, schema_name, table_name)
    WHERE state = 'pending';
