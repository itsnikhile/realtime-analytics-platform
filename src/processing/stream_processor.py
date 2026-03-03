"""Stream processor — consumes Kafka events, batches to ClickHouse."""
import json,time,logging
from typing import List,Dict
from kafka import KafkaConsumer
from src.storage.clickhouse_manager import ClickHouseManager
logger=logging.getLogger(__name__)
class StreamProcessor:
    def __init__(self,bootstrap="localhost:9092",topic="analytics.events.raw"):
        self.consumer=KafkaConsumer(topic,bootstrap_servers=bootstrap,
            value_deserializer=lambda v:json.loads(v.decode()),
            group_id="clickhouse-ingestor",auto_offset_reset="latest",max_poll_records=5000)
        self.ch=ClickHouseManager()
        self.buffer:List[Dict]=[]
        self.flush_size=10000
        self.flush_interval=5
    def process(self):
        last_flush=time.time()
        for msg in self.consumer:
            self.buffer.append(msg.value)
            if len(self.buffer)>=self.flush_size or time.time()-last_flush>self.flush_interval:
                self.ch.bulk_insert(self.buffer)
                logger.info(f"Flushed {len(self.buffer):,} events to ClickHouse")
                self.buffer.clear()
                last_flush=time.time()
            self.consumer.commit()
