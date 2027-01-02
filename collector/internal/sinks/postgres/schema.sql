CREATE TABLE IF NOT EXISTS loza_events
(
    id          BIGSERIAL PRIMARY KEY,
    ts          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    collector   TEXT,
    environment TEXT,
    service     TEXT,
    level       TEXT,
    trace_id    TEXT,
    event_id    TEXT,
    raw         JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_loza_events_scope_ts
    ON loza_events (collector, environment, ts DESC);

CREATE INDEX IF NOT EXISTS idx_loza_events_scope_service_ts
    ON loza_events (collector, environment, service, ts DESC);

CREATE INDEX IF NOT EXISTS idx_loza_events_scope_trace_id
    ON loza_events (collector, environment, trace_id)
    WHERE trace_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_loza_events_raw_gin
    ON loza_events USING GIN (raw jsonb_path_ops);
