"""Event producer — publishes analytics events to Kafka."""
import json,time,random,hashlib,logging
from datetime import datetime
from kafka import KafkaProducer
logger=logging.getLogger(__name__)
EVENT_TYPES=["page_view","click","purchase","signup","search","add_to_cart","checkout"]
COUNTRIES=["US","UK","DE","FR","IN","JP","BR","CA"]
PLATFORMS=["web","ios","android"]
class EventProducer:
    def __init__(self,bootstrap="localhost:9092",topic="analytics.events.raw"):
        self.producer=KafkaProducer(bootstrap_servers=bootstrap,
            value_serializer=lambda v:json.dumps(v).encode(),
            key_serializer=lambda k:k.encode(),
            compression_type="snappy",batch_size=65536,linger_ms=10)
        self.topic=topic
    def produce(self,tps=5000):
        count=0
        while True:
            uid=f"U{random.randint(1,100000):06d}"
            event={"event_id":hashlib.md5(f"{uid}{time.time()}".encode()).hexdigest()[:16],"user_id":uid,
                   "event_type":random.choice(EVENT_TYPES),"session_id":f"S{random.randint(1,1000000):08d}",
                   "properties":{"page":f"/p/{random.randint(1,100)}","duration_ms":random.randint(100,5000)},
                   "timestamp":datetime.utcnow().isoformat(),"country":random.choice(COUNTRIES),"platform":random.choice(PLATFORMS)}
            self.producer.send(self.topic,key=uid,value=event)
            count+=1
            if count%50000==0: logger.info(f"Produced {count:,} events")
            time.sleep(1/tps)
