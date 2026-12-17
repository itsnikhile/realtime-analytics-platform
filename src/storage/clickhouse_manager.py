"""ClickHouse manager: schema, bulk insert, and the top events query."""
import json
import logging
import os
from typing import Dict, List

logger = logging.getLogger(__name__)

COLUMNS = (
    "event_id", "user_id", "event_type", "session_id",
    "properties", "timestamp", "country", "platform",
)


class ClickHouseManager:
    def __init__(self, host=None, port=None, client=None):
        if client is not None:
            self.client = client
            return
        import clickhouse_driver

        self.client = clickhouse_driver.Client(
            host=host or os.environ.get("CLICKHOUSE_HOST", "localhost"),
            port=int(port or os.environ.get("CLICKHOUSE_PORT", "9000")),
        )

    def create_tables(self):
        # The database has to exist before the table. The old code skipped
        # this, so a fresh ClickHouse would reject the CREATE TABLE.
        self.client.execute("CREATE DATABASE IF NOT EXISTS analytics")
        self.client.execute(
            """
            CREATE TABLE IF NOT EXISTS analytics.events (
                event_id   String,
                user_id    String,
                event_type LowCardinality(String),
                session_id String,
                properties String,
                timestamp  DateTime64(3),
                country    LowCardinality(String),
                platform   LowCardinality(String),
                date       Date MATERIALIZED toDate(timestamp)
            ) ENGINE = MergeTree()
            PARTITION BY toYYYYMM(timestamp)
            ORDER BY (event_type, timestamp, user_id)
            TTL timestamp + INTERVAL 90 DAY
            """
        )
        logger.info("ClickHouse database and tables ready")

    def bulk_insert(self, events: List[Dict]) -> int:
        """Insert a batch. Raises on failure so callers never lose events quietly."""
        if not events:
            return 0
        rows = [
            (
                e["event_id"], e["user_id"], e["event_type"], e["session_id"],
                json.dumps(e.get("properties", {})), e["timestamp"],
                e.get("country", ""), e.get("platform", ""),
            )
            for e in events
        ]
        # Name the columns. The table has a ninth materialized column that
        # must not be part of the insert.
        self.client.execute(
            f"INSERT INTO analytics.events ({', '.join(COLUMNS)}) VALUES", rows
        )
        return len(rows)

    def query_top_events(self, hours: int = 1) -> List[Dict]:
        if not isinstance(hours, int) or isinstance(hours, bool) or not 1 <= hours <= 24 * 365:
            raise ValueError("hours must be an integer between 1 and 8760")
        result = self.client.execute(
            "SELECT event_type, count() AS cnt, uniq(user_id) AS users "
            "FROM analytics.events "
            "WHERE timestamp >= now() - INTERVAL %(hours)s HOUR "
            "GROUP BY event_type ORDER BY cnt DESC LIMIT 10",
            {"hours": hours},
        )
        return [
            {"event_type": r[0], "count": r[1], "unique_users": r[2]} for r in result
        ]
