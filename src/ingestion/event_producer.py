"""Event producer: publishes synthetic analytics events to Kafka."""
import json
import logging
import os
import random
import time
import uuid
from datetime import datetime, timezone

logger = logging.getLogger(__name__)

EVENT_TYPES = ["page_view", "click", "purchase", "signup", "search", "add_to_cart", "checkout"]
COUNTRIES = ["US", "UK", "DE", "FR", "IN", "JP", "BR", "CA"]
PLATFORMS = ["web", "ios", "android"]


def make_event(rng=None):
    """Build one synthetic event. Pure function, no Kafka needed."""
    rng = rng or random
    uid = f"U{rng.randint(1, 100000):06d}"
    return {
        "event_id": uuid.uuid4().hex,
        "user_id": uid,
        "event_type": rng.choice(EVENT_TYPES),
        "session_id": f"S{rng.randint(1, 1000000):08d}",
        "properties": {"page": f"/p/{rng.randint(1, 100)}", "duration_ms": rng.randint(100, 5000)},
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "country": rng.choice(COUNTRIES),
        "platform": rng.choice(PLATFORMS),
    }


class EventProducer:
    def __init__(self, bootstrap=None, topic=None, producer=None):
        self.topic = topic or os.environ.get("KAFKA_TOPIC", "analytics.events.raw")
        if producer is not None:
            self.producer = producer
        else:
            from kafka import KafkaProducer

            self.producer = KafkaProducer(
                bootstrap_servers=bootstrap or os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
                value_serializer=lambda v: json.dumps(v).encode(),
                key_serializer=lambda k: k.encode(),
                # gzip ships with kafka-python. The old snappy setting needed
                # python-snappy, which was never in requirements.
                compression_type="gzip",
                batch_size=65536,
                linger_ms=10,
            )

    def produce(self, count=None, rate_per_second=1000, rng=None):
        """Send events. count=None runs until interrupted. Always flushes."""
        sent = 0
        delay = 1.0 / rate_per_second if rate_per_second else 0
        try:
            while count is None or sent < count:
                event = make_event(rng)
                future = self.producer.send(self.topic, key=event["user_id"], value=event)
                sent += 1
                if sent % 1000 == 0:
                    future.get(timeout=10)
                    logger.info("Produced %s events", f"{sent:,}")
                if delay:
                    time.sleep(delay)
        except KeyboardInterrupt:
            logger.info("Stopping producer after %s events", f"{sent:,}")
        finally:
            self.producer.flush()
        return sent

    def close(self):
        self.producer.flush()
        self.producer.close()
