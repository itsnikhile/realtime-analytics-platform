-- Hourly rollup materialized view
CREATE MATERIALIZED VIEW IF NOT EXISTS analytics.hourly_stats
ENGINE = SummingMergeTree()
ORDER BY (event_type, hour, country)
AS SELECT
    event_type,
    toStartOfHour(timestamp) AS hour,
    country,
    count()            AS event_count,
    uniq(user_id)      AS unique_users,
    uniq(session_id)   AS unique_sessions
FROM analytics.events
GROUP BY event_type, hour, country;

-- Daily active users
CREATE MATERIALIZED VIEW IF NOT EXISTS analytics.daily_active_users
ENGINE = AggregatingMergeTree()
ORDER BY (date, country)
AS SELECT
    toDate(timestamp) AS date,
    country,
    uniqState(user_id) AS dau_state
FROM analytics.events
GROUP BY date, country;
