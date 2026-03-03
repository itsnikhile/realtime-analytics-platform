"""ClickHouse manager — schema, bulk insert, query optimization."""
import logging
from typing import List,Dict
logger=logging.getLogger(__name__)
class ClickHouseManager:
    def __init__(self,host="localhost",port=9000):
        try:
            import clickhouse_driver
            self.client=clickhouse_driver.Client(host=host,port=port)
            self._available=True
        except Exception as e:
            logger.warning(f"ClickHouse not available: {e}")
            self._available=False
    def create_tables(self):
        if not self._available: return
        self.client.execute("""
        CREATE TABLE IF NOT EXISTS analytics.events (
            event_id   String, user_id String,
            event_type LowCardinality(String),
            session_id String, properties String,
            timestamp  DateTime64(3),
            country    LowCardinality(String),
            platform   LowCardinality(String),
            date       Date MATERIALIZED toDate(timestamp)
        ) ENGINE=MergeTree() PARTITION BY toYYYYMM(timestamp)
        ORDER BY (event_type,timestamp,user_id)
        TTL timestamp + INTERVAL 90 DAY
        """)
        logger.info("ClickHouse tables created")
    def bulk_insert(self,events:List[Dict]):
        if not self._available: return
        rows=[(e["event_id"],e["user_id"],e["event_type"],e["session_id"],
               str(e.get("properties",{})),e["timestamp"],e.get("country",""),e.get("platform","")) for e in events]
        self.client.execute("INSERT INTO analytics.events VALUES",rows)
    def query_top_events(self,hours:int=1)->List[Dict]:
        if not self._available: return []
        result=self.client.execute(f"SELECT event_type,count() as cnt,uniq(user_id) as users FROM analytics.events WHERE timestamp>=now()-INTERVAL {hours} HOUR GROUP BY event_type ORDER BY cnt DESC LIMIT 10")
        return [{"event_type":r[0],"count":r[1],"unique_users":r[2]} for r in result]
