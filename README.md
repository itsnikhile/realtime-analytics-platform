# Real-Time Analytics Platform

[![CI](https://github.com/itsnikhile/realtime-analytics-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/itsnikhile/realtime-analytics-platform/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.11%20%7C%203.12-3776AB?style=flat-square&logo=python&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-blue?style=flat-square)
![Kafka](https://img.shields.io/badge/Kafka-events-231F20?style=flat-square&logo=apachekafka&logoColor=white)
![ClickHouse](https://img.shields.io/badge/ClickHouse-MergeTree-FFCC01?style=flat-square&logo=clickhouse&logoColor=black)

A real-time analytics pipeline in Python: a synthetic event producer publishes to Kafka, a stream processor batches events into ClickHouse, and materialized views keep hourly and daily rollups up to date.

Built by [Nikhil E](https://github.com/itsnikhile), AI and Data Engineer.

![How it works](docs/assets/how-it-works.gif)

## What This Project Does

This is a working pipeline design, not a deployed platform. The producer generates synthetic product events (page views, clicks, purchases, signups, searches, add to cart, checkout) and sends them to a Kafka topic keyed by user. The processor consumes the topic, buffers events, and batch inserts them into a ClickHouse MergeTree table. Two materialized views roll the raw events up into hourly stats and daily active users.

The demo runs the same generation and batching logic in memory, so you can see it work with no Kafka and no ClickHouse installed. Running the full pipeline needs both services, and the setup for that is below.

## Highlights

- Batching with a safety rule: the Kafka offset is committed only after ClickHouse accepts the batch. If the insert fails, the buffer is kept and the events are redelivered instead of lost.
- Flush by size or time: every 10,000 events or 5 seconds, whichever comes first. The poll loop has a timeout, so a quiet topic still flushes.
- ClickHouse schema built for time series scans: MergeTree, monthly partitions, LowCardinality columns for event type, country, and platform, and a 90 day TTL.
- Rollups that stay correct: the views use AggregatingMergeTree with uniqState, so unique user counts merge properly instead of being summed.
- Malformed messages are skipped and counted instead of crashing the consumer.
- Configuration through environment variables, with local defaults. See `.env.example`.

![No silent data loss](docs/assets/offset-safety.gif)

## Demo

No services needed. The demo generates 5,000 seeded synthetic events, runs them through the processor batching logic into an in-memory sink, and prints the rollup:

```bash
python main.py demo
```

Output from an actual run (seed 42, so your numbers will match):

```text
Demo: 5,000 seeded synthetic events, batch size 1,000, no Kafka or ClickHouse needed
Batches flushed: 5, events stored: 5,000
Top event types (count, unique users):
  signup          729     723
  checkout        726     725
  click           723     716
  search          717     716
  add_to_cart     711     710
  purchase        703     699
  page_view       691     688
```

## Architecture

![Architecture Diagram](architecture.svg)

1. `EventProducer` builds synthetic events and sends them to the `analytics.events.raw` topic, keyed by user id so one user's events stay in order on a partition.
2. `StreamProcessor` consumes with manual offset commits, buffers events, and flushes on size or time.
3. `ClickHouseManager` creates the `analytics` database and `events` table, batch inserts with a named column list, and answers the top events query.
4. `sql/materialized_views.sql` defines the hourly stats and daily active users rollups. Apply it once the table exists.

## Quick Start

Demo only, nothing to install beyond Python:

```bash
git clone https://github.com/itsnikhile/realtime-analytics-platform
cd realtime-analytics-platform
python main.py demo
```

Full pipeline, with Kafka and ClickHouse running:

```bash
pip install -r requirements.txt
cp .env.example .env   # adjust hosts if yours are not on localhost

python main.py processor   # creates the schema, then consumes and batches
python main.py producer    # in a second terminal, starts sending events
python main.py query       # top event types from the last 24 hours
```

Apply the rollup views after the table exists:

```bash
clickhouse-client --multiquery < sql/materialized_views.sql
```

Configuration is read from environment variables: `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC`, `CLICKHOUSE_HOST`, and `CLICKHOUSE_PORT`. Defaults point at localhost.

## Project Structure

```text
realtime-analytics-platform/
    main.py                        CLI: demo, producer, processor, query
    architecture.svg               pipeline diagram
    sql/
        materialized_views.sql     hourly stats and daily active users
    src/
        ingestion/
            event_producer.py      synthetic events to Kafka
        processing/
            stream_processor.py    batching consumer, offset safety
        storage/
            clickhouse_manager.py  schema, bulk insert, top events query
    scripts/
        make_readme_gifs.py        regenerates the README GIFs
    docs/assets/                   README GIFs
    tests/
        test_pipeline.py           unit tests with fakes, no services needed
```

## Tech Stack

Python, kafka-python, ClickHouse (clickhouse-driver), MergeTree and AggregatingMergeTree, materialized views, pytest, GitHub Actions.

## Testing and CI

Tests use fakes for Kafka and ClickHouse, so they run anywhere:

```bash
pip install pytest
python -m pytest tests/ -q
```

They cover the offset commit order, insert failure keeping the buffer, interval flush on a quiet topic, malformed message handling, database creation before the table, named insert columns with JSON properties, and query parameter validation. CI runs the tests and the demo on Python 3.11 and 3.12 for every push and pull request.

## Roadmap

- A Superset dashboard layer on top of the rollup views. It is planned, not included yet.
- A Docker Compose file for local Kafka and ClickHouse.
- Dead letter topic for malformed messages instead of skip and count.

## License

MIT. See [LICENSE](LICENSE).
