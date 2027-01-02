CREATE TABLE IF NOT EXISTS loza_events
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
