-- Migration: Upgrade legacy raw-only PostgreSQL loza_events table to projected core columns.
--
-- Prerequisites:
--   - Existing loza_events table with columns (id BIGSERIAL PRIMARY KEY, ts TIMESTAMPTZ, raw JSONB).
--   - While unmigrated, keep legacy_raw_only: true in collector database/fanout config so
--     sinks and LQL queries continue using the raw-only layout.
--
-- Rollout order:
--   1. Run step 1 (ADD COLUMN IF NOT EXISTS) — metadata-only and fast on PostgreSQL 11+.
--   2. Remove legacy_raw_only: true (or set it to false) so new ingests populate projected columns.
--   3. Run step 2 to backfill historical plaintext rows from raw.
--      (For large tables, batch the UPDATE by id ranges to avoid long locks and bloat.
--       If EncryptRaw was enabled on historical rows, raw is ciphertext and cannot be backfilled via raw->>.)
--   4. Run step 3 to create the indexes (in production, prefer CREATE INDEX CONCURRENTLY
--      outside a transaction block to avoid blocking writes).

-- Step 1: Add projected core columns.
ALTER TABLE loza_events
    ADD COLUMN IF NOT EXISTS collector   TEXT,
    ADD COLUMN IF NOT EXISTS environment TEXT,
    ADD COLUMN IF NOT EXISTS service     TEXT,
    ADD COLUMN IF NOT EXISTS level       TEXT,
    ADD COLUMN IF NOT EXISTS trace_id    TEXT,
    ADD COLUMN IF NOT EXISTS event_id    TEXT;

-- Step 2: Backfill projected core columns from plaintext JSONB raw payloads.
UPDATE loza_events
SET
    collector   = COALESCE(collector, raw->>'collector'),
    environment = COALESCE(environment, raw->>'environment'),
    service     = COALESCE(service, raw->>'service'),
    level       = COALESCE(level, raw->>'level'),
    trace_id    = COALESCE(trace_id, raw->>'trace_id'),
    event_id    = COALESCE(event_id, raw->>'event_id')
WHERE collector IS NULL
   OR environment IS NULL
   OR service IS NULL
   OR level IS NULL
   OR trace_id IS NULL
   OR event_id IS NULL;

-- Step 3: Create composite B-tree indexes and GIN index on raw.
CREATE INDEX IF NOT EXISTS idx_loza_events_scope_ts
    ON loza_events (collector, environment, ts DESC);

CREATE INDEX IF NOT EXISTS idx_loza_events_scope_service_ts
    ON loza_events (collector, environment, service, ts DESC);

CREATE INDEX IF NOT EXISTS idx_loza_events_scope_trace_id
    ON loza_events (collector, environment, trace_id)
    WHERE trace_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_loza_events_raw_gin
    ON loza_events USING GIN (raw jsonb_path_ops);
