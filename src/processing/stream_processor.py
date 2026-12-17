"""Stream processor: consumes Kafka events and batches them into ClickHouse.

Offset rule: the Kafka offset is committed only after ClickHouse accepts the
batch. If the insert fails, the buffer is kept and nothing is committed, so
the events are redelivered instead of lost.
"""
import json
import logging
import os
import time
from typing import Dict, List

logger = logging.getLogger(__name__)


def _deserialize(raw):
    try:
        value = json.loads(raw.decode())
    except (ValueError, UnicodeDecodeError, AttributeError):
        return None
    return value if isinstance(value, dict) else None


class StreamProcessor:
    def __init__(self, bootstrap=None, topic=None, consumer=None, clickhouse=None,
                 flush_size=10000, flush_interval=5.0):
        if consumer is not None:
            self.consumer = consumer
        else:
            from kafka import KafkaConsumer

            self.consumer = KafkaConsumer(
                topic or os.environ.get("KAFKA_TOPIC", "analytics.events.raw"),
                bootstrap_servers=bootstrap or os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
                value_deserializer=_deserialize,
                group_id="clickhouse-ingestor",
                auto_offset_reset="latest",
                enable_auto_commit=False,
                max_poll_records=5000,
            )
        if clickhouse is not None:
            self.ch = clickhouse
        else:
            from src.storage.clickhouse_manager import ClickHouseManager

            self.ch = ClickHouseManager()
        self.buffer: List[Dict] = []
        self.flush_size = flush_size
        self.flush_interval = flush_interval
        self.bad_messages = 0
        self._last_flush = time.time()

    def flush(self) -> int:
        """Insert the buffer, then commit. On insert failure, keep everything."""
        if not self.buffer:
            return 0
        inserted = self.ch.bulk_insert(self.buffer)
        count = len(self.buffer)
        self.buffer = []
        self._last_flush = time.time()
        self.consumer.commit()
        logger.info("Flushed batch of %s events", f"{count:,}")
        return inserted

    def handle(self, value) -> bool:
        """Buffer one event. Returns False for malformed messages."""
        if not isinstance(value, dict) or "event_id" not in value:
            self.bad_messages += 1
            logger.warning("Skipping malformed message (%s so far)", self.bad_messages)
            return False
        self.buffer.append(value)
        if len(self.buffer) >= self.flush_size:
            self.flush()
        return True

    def maybe_flush(self):
        if self.buffer and time.time() - self._last_flush > self.flush_interval:
            self.flush()

    def process(self):
        """Poll loop. The poll timeout means a quiet topic still flushes."""
        try:
            while True:
                records = self.consumer.poll(timeout_ms=1000)
                for messages in records.values():
                    for msg in messages:
                        self.handle(msg.value)
                self.maybe_flush()
        except KeyboardInterrupt:
            logger.info("Stopping processor, flushing %s buffered events", len(self.buffer))
            self.flush()
