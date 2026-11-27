CREATE SCHEMA IF NOT EXISTS erica_auth;
CREATE TABLE IF NOT EXISTS erica_auth.accounts (
    id uuid PRIMARY KEY,
    username text COLLATE "C" NOT NULL UNIQUE
        CHECK (username ~ '^[A-Za-z0-9_.-]{1,64}$'),
    verifier text NOT NULL,
    enabled boolean NOT NULL DEFAULT true,
    is_admin boolean NOT NULL DEFAULT false,
    revision bigint NOT NULL DEFAULT 1 CHECK (revision > 0)
);
-- Accounts created before SQL administration remain regular users until an
-- operator explicitly grants administration. Never infer a role from a name.
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_attribute
        WHERE attrelid = 'erica_auth.accounts'::regclass AND attname = 'is_admin' AND NOT attisdropped
    ) THEN
        ALTER TABLE erica_auth.accounts ADD COLUMN is_admin boolean NOT NULL DEFAULT false;
    END IF;
END;
$$;
