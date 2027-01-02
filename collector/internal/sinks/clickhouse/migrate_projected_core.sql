-- Migration: Upgrade legacy raw-only ClickHouse loza_events table to projected core columns,
-- monthly partitioning, (collector, environment, service, ts) ordering key, and bloom_filter indexes.
--
-- ClickHouse MergeTree tables cannot alter PARTITION BY or ORDER BY in place.
-- This script creates loza_events_v2 with the projected schema, backfills existing plaintext
-- rows from loza_events, and atomically swaps the tables using EXCHANGE TABLES.
--
-- Prerequisites & rollout notes:
--   - While unmigrated, keep legacy_raw_only: true in collector database/fanout config.
--   - Pause writes or drain fanout buffers across the cutover window if strict zero-gap
--     backfill is required.
--   - If EncryptRaw was enabled on historical rows, raw is ciphertext and JSONExtractString
--     will return empty strings; those rows remain preserved in raw.
--   - On ClickHouse setups where EXCHANGE TABLES is unavailable (non-Atomic database engines),
--     use: RENAME TABLE loza_events TO loza_events_legacy, loza_events_v2 TO loza_events;
--   - After verifying queries on the upgraded loza_events table, drop loza_events_v2 (the old table).

-- Step 1: Create the projected target table.
CREATE TABLE IF NOT EXISTS loza_events_v2
(
    ts          DateTime64(3) DEFAULT now64(3),
    collector   LowCardinality(String) DEFAULT '',
    environment LowCardinality(String) DEFAULT '',
    service     LowCardinality(String) DEFAULT '',
    level       LowCardinality(String) DEFAULT '',
    trace_id    String DEFAULT '',
    event_id    String DEFAULT '',
    raw         String,
    INDEX idx_trace_id trace_id TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_event_id event_id TYPE bloom_filter(0.01) GRANULARITY 4
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(ts)
ORDER BY (collector, environment, service, ts);

-- Step 2: Backfill existing rows from legacy loza_events.
INSERT INTO loza_events_v2 (ts, collector, environment, service, level, trace_id, event_id, raw)
SELECT
    ts,
    JSONExtractString(raw, 'collector')   AS collector,
    JSONExtractString(raw, 'environment') AS environment,
    JSONExtractString(raw, 'service')     AS service,
    JSONExtractString(raw, 'level')       AS level,
    JSONExtractString(raw, 'trace_id')    AS trace_id,
    JSONExtractString(raw, 'event_id')    AS event_id,
    raw
FROM loza_events;

-- Step 3: Atomically swap loza_events and loza_events_v2.
EXCHANGE TABLES loza_events AND loza_events_v2;

-- Step 4 (manual after verification): Drop the previous legacy table now named loza_events_v2.
-- DROP TABLE IF EXISTS loza_events_v2;
