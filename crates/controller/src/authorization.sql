-- Warehouse authorization preview. One control database per protected
-- warehouse: managed accounts belong to the database, not a table or schema.
CREATE SCHEMA IF NOT EXISTS erica_access;
CREATE TABLE IF NOT EXISTS erica_access.roles (
    id uuid PRIMARY KEY,
    name text NOT NULL UNIQUE CHECK (lower(name) <> 'lakehouse_admin')
);
CREATE TABLE IF NOT EXISTS erica_access.memberships (
    role_id uuid NOT NULL REFERENCES erica_access.roles(id) ON DELETE CASCADE,
    user_id uuid NOT NULL REFERENCES erica_auth.accounts(id) ON DELETE CASCADE,
    PRIMARY KEY (role_id, user_id)
);
CREATE INDEX IF NOT EXISTS memberships_by_user ON erica_access.memberships(user_id);
CREATE TABLE IF NOT EXISTS erica_access.grants (
    namespace_id uuid NOT NULL,
    user_id uuid REFERENCES erica_auth.accounts(id) ON DELETE CASCADE,
    role_id uuid REFERENCES erica_access.roles(id) ON DELETE CASCADE,
    privilege text NOT NULL CHECK (privilege IN ('usage', 'create')),
    CHECK (num_nonnulls(user_id, role_id) = 1),
    UNIQUE (namespace_id, user_id, privilege),
    UNIQUE (namespace_id, role_id, privilege)
);
-- Keep existing namespace rows and add relation grants separately. IDs are
-- unique across all protected catalog objects in this warehouse.
CREATE TABLE IF NOT EXISTS erica_access.relation_grants (
    relation_id uuid NOT NULL,
    user_id uuid REFERENCES erica_auth.accounts(id) ON DELETE CASCADE,
    role_id uuid REFERENCES erica_access.roles(id) ON DELETE CASCADE,
    privilege text NOT NULL CHECK (privilege IN ('select', 'insert', 'delete')),
    CHECK (num_nonnulls(user_id, role_id) = 1),
    UNIQUE (relation_id, user_id, privilege),
    UNIQUE (relation_id, role_id, privilege)
);
CREATE TABLE IF NOT EXISTS erica_access.role_storage_read_grants (
    role_id uuid NOT NULL REFERENCES erica_access.roles(id) ON DELETE CASCADE,
    bucket text NOT NULL CHECK (length(bucket) BETWEEN 3 AND 63),
    key_prefix text NOT NULL CHECK (length(key_prefix) <= 1024 AND (key_prefix = '' OR right(key_prefix, 1) = '/')),
    PRIMARY KEY (role_id, bucket, key_prefix)
);
