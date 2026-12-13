CREATE DATABASE IF NOT EXISTS analytics;

CREATE TABLE IF NOT EXISTS analytics.events
(
    event_time DateTime,
    event_type LowCardinality(String),
    user_id    UInt64,
    country    LowCardinality(String),
    amount     Decimal(12, 2),

    CONSTRAINT event_type_known
        CHECK event_type IN ('view', 'click', 'add_to_cart', 'purchase', 'refund')
)
ENGINE = MergeTree
-- Monthly partitions: 3 for the seeded data (202609, 202610, 202611).
PARTITION BY toYYYYMM(event_time)
-- Sparse primary index follows the sort order: country, then type, then time.
ORDER BY (country, event_type, event_time);
