CREATE DATABASE IF NOT EXISTS sentinel;

-- Pattern 2 Sink: Self-healing window table using ReplacingMergeTree(version).
-- When a late event updates an already-emitted window, the Go worker inserts a new row
-- with the same (key, window_start) and an incremented `version`.
CREATE TABLE IF NOT EXISTS sentinel.spc_windows
(
    key          LowCardinality(String),
    window_start DateTime64(3, 'UTC'),
    window_end   DateTime64(3, 'UTC'),
    count        Int64,
    mean         Float64,
    std_dev      Float64,
    lcl          Float64,
    ucl          Float64,
    version      UInt64,
    is_retract   UInt8,
    emitted_at   DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMMDD(window_start)
ORDER BY (key, window_start)
TTL toDateTime(window_start) + INTERVAL 30 DAY;

-- Read-time deduplicated view so dashboards immediately reflect late retractions
-- before ClickHouse completes background part merges.
CREATE OR REPLACE VIEW sentinel.spc_windows_latest AS
SELECT
    key,
    window_start,
    window_end,
    count,
    mean,
    std_dev,
    lcl,
    ucl,
    version,
    is_retract,
    emitted_at
FROM sentinel.spc_windows FINAL;

-- Pattern 3 Sink: Side-output audit table for events arriving past (window_end + allowed_lateness)
CREATE TABLE IF NOT EXISTS sentinel.late_events_audit
(
    source_system LowCardinality(String), -- e.g., 'kafka' or 'sap-cdc'
    partition     Int32,
    key           String,
    event_time    DateTime64(3, 'UTC'),
    ingestion_time DateTime64(3, 'UTC'),
    lag_seconds   Float64 MATERIALIZED dateDiff('millisecond', event_time, ingestion_time) / 1000.0,
    value         Float64,
    metadata      Map(String, String)
)
ENGINE = MergeTree()
PARTITION BY toYYYYMMDD(event_time)
ORDER BY (source_system, key, event_time);
