-- Rollups over analytics.events. Apply after the table exists, for example:
-- clickhouse-client --multiquery < sql/materialized_views.sql
--
-- AggregatingMergeTree with uniqState, because unique counts cannot be
-- summed after the fact. Read them back with uniqMerge and countMerge.

-- Hourly rollup by event type and country
CREATE MATERIALIZED VIEW IF NOT EXISTS analytics.hourly_stats
ENGINE = AggregatingMergeTree()
ORDER BY (event_type, hour, country)
AS SELECT
    event_type,
    toStartOfHour(timestamp) AS hour,
    country,
    countState()            AS event_count,
    uniqState(user_id)      AS unique_users,
    uniqState(session_id)   AS unique_sessions
FROM analytics.events
GROUP BY event_type, hour, country;

-- Daily active users by country
CREATE MATERIALIZED VIEW IF NOT EXISTS analytics.daily_active_users
ENGINE = AggregatingMergeTree()
ORDER BY (date, country)
AS SELECT
    toDate(timestamp) AS date,
    country,
    uniqState(user_id) AS dau_state
FROM analytics.events
GROUP BY date, country;

-- Example reads:
-- SELECT event_type, hour, countMerge(event_count), uniqMerge(unique_users)
-- FROM analytics.hourly_stats GROUP BY event_type, hour ORDER BY hour;
-- SELECT date, country, uniqMerge(dau_state) AS dau
-- FROM analytics.daily_active_users GROUP BY date, country ORDER BY date;
