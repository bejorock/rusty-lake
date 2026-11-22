CREATE SCHEMA IF NOT EXISTS erica_embedding;
CREATE TABLE IF NOT EXISTS erica_embedding.cache (
    cache_key TEXT PRIMARY KEY,
    profile TEXT NOT NULL,
    input_text TEXT NOT NULL,
    vector REAL[] NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);
-- Preserve existing vectors and insertion times when upgrading the initial TTL schema.
-- Initialization runs inside a transaction under the cache initialization lock.
ALTER TABLE erica_embedding.cache ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ;
UPDATE erica_embedding.cache SET updated_at = created_at WHERE updated_at IS NULL;
ALTER TABLE erica_embedding.cache ALTER COLUMN updated_at SET NOT NULL;
-- PostgreSQL also removes the old column's expiration index/check constraint.
ALTER TABLE erica_embedding.cache DROP COLUMN IF EXISTS expires_at;
CREATE INDEX IF NOT EXISTS embedding_cache_created_at ON erica_embedding.cache(created_at);
CREATE INDEX IF NOT EXISTS embedding_cache_updated_at ON erica_embedding.cache(updated_at);
