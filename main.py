"""Real-time analytics pipeline.

Usage: python main.py [demo|producer|processor|query]

demo needs no Kafka and no ClickHouse. It generates seeded synthetic events,
runs them through the same batching logic, and prints the rollup.
"""
import logging
import random
import sys
from collections import Counter, defaultdict

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

USAGE = "Usage: python main.py [demo|producer|processor|query]"


class MemorySink:
    """Stands in for ClickHouse in the demo. Counts what it receives."""

    def __init__(self):
        self.batches = 0
        self.events = 0
        self.by_type = Counter()
        self.users_by_type = defaultdict(set)

    def bulk_insert(self, events):
        self.batches += 1
        self.events += len(events)
        for e in events:
            self.by_type[e["event_type"]] += 1
            self.users_by_type[e["event_type"]].add(e["user_id"])
        return len(events)


class _NoCommit:
    def commit(self):
        pass


def run_demo(total=5000, batch_size=1000, seed=42):
    from src.ingestion.event_producer import make_event
    from src.processing.stream_processor import StreamProcessor

    rng = random.Random(seed)
    sink = MemorySink()
    processor = StreamProcessor(consumer=_NoCommit(), clickhouse=sink, flush_size=batch_size)
    for _ in range(total):
        processor.handle(make_event(rng))
    processor.flush()

    print(f"Demo: {total:,} seeded synthetic events, batch size {batch_size:,}, no Kafka or ClickHouse needed")
    print(f"Batches flushed: {sink.batches}, events stored: {sink.events:,}")
    print("Top event types (count, unique users):")
    for event_type, count in sink.by_type.most_common():
        print(f"  {event_type:<12} {count:>6,}  {len(sink.users_by_type[event_type]):>6,}")
    return sink


def run_producer():
    from src.ingestion.event_producer import EventProducer

    EventProducer().produce()


def run_processor():
    from src.processing.stream_processor import StreamProcessor
    from src.storage.clickhouse_manager import ClickHouseManager

    ClickHouseManager().create_tables()
    StreamProcessor().process()


def run_query():
    from src.storage.clickhouse_manager import ClickHouseManager

    for row in ClickHouseManager().query_top_events(hours=24):
        print(row)


MODES = {"demo": run_demo, "producer": run_producer, "processor": run_processor, "query": run_query}


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    mode = argv[0] if argv else "demo"
    if mode not in MODES or len(argv) > 1:
        print(USAGE, file=sys.stderr)
        return 2
    MODES[mode]()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
