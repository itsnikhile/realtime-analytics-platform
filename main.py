"""Real-Time Analytics Platform
Usage: python main.py [producer|processor|query|demo]
"""
import sys,logging,time,random,hashlib
from datetime import datetime
logging.basicConfig(level=logging.INFO,format="%(asctime)s [%(levelname)s] %(message)s")
logger=logging.getLogger(__name__)
def run_demo():
    from src.storage.clickhouse_manager import ClickHouseManager
    from src.processing.stream_processor import StreamProcessor
    logger.info("Demo: simulating event ingestion...")
    ch=ClickHouseManager()
    ch.create_tables()
    logger.info("ClickHouse ready. Start producer: python main.py producer")
if __name__=="__main__":
    mode=sys.argv[1] if len(sys.argv)>1 else "demo"
    {"demo":run_demo,"producer":lambda:__import__("src.ingestion.event_producer",fromlist=["EventProducer"]).EventProducer().produce(),"query":lambda:logger.info(str(__import__("src.storage.clickhouse_manager",fromlist=["ClickHouseManager"]).ClickHouseManager().query_top_events()))}.get(mode,run_demo)()
