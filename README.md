# DE-Stream: Kafka + Flink + Cassandra (with Faker Publisher)

End-to-end streaming demo that pushes synthetic clickstream-style events from a Python Faker publisher into Kafka, processes them with PyFlink, and stores curated records in Cassandra.

![Architecture diagram showing Faker -> Kafka -> Flink -> Cassandra](image/0.png)

## Table of Contents
- [Overview](#overview)
- [Architecture](#architecture)
- [Components](#components)
- [Data Transformations](#data-transformations)
- [Getting Started](#getting-started)
- [Validation](#validation)
- [Monitoring & Screenshots](#monitoring--screenshots)
- [Configuration](#configuration)
- [Repository Layout](#repository-layout)
- [Troubleshooting](#troubleshooting)
- [Local Development](#local-development)
- [Stop & Cleanup](#stop--cleanup)

## Overview
- **Stack**: Kafka (KRaft), Apache Flink (JobManager/TaskManager + Python job), Cassandra, and a Python Faker publisher.
- **Orchestration**: Docker Compose builds every image locally and wires up service dependencies.
- **Flow**: Faker publisher → Kafka topic `events` (5 partitions) → PyFlink streaming job → Cassandra table `de_stream.events`.

## Architecture
Kafka buffers JSON events produced by the publisher. PyFlink reads those events, enriches/cleans the payload, and writes batched records into Cassandra using a custom Python sink with metrics. The diagram above (stored in `image/0.png`) illustrates the hop-by-hop flow.

## Components
| Service | Purpose |
| --- | --- |
| `kafka` & `kafka-init` | Single-node Kafka in KRaft mode. `kafka-init` waits for broker readiness and creates the `events` topic with 5 partitions. |
| `publisher` | Stateless Python producer that emits Faker events at `EVENTS_PER_SEC` (default 50) and uses `user_id` as the Kafka key. |
| `flink-jobmanager` / `flink-taskmanager` | Custom PyFlink image (1.18.1) with Cassandra driver & Kafka connectors. Runs the job that consumes Kafka and writes Cassandra. |
| `flink-submit` | Helper container that submits `flink/app/flink_to_cassandra.py` once all dependencies are healthy. |
| `cassandra` & `init-cassandra` | Cassandra 4.1 node plus bootstrap script that creates the `de_stream` keyspace/table. |

## Data Transformations
Within `flink/app/flink_to_cassandra.py` every event goes through the following steps:
- `user_id` is hashed using SHA-256 to pseudonymize identities while maintaining deterministic joins.
- `event_type` and `country` are uppercased; `city` is converted to title case for consistent presentation.
- `amount` receives a +10% VAT, rounded to two decimals, and the pipeline filters out non-positive amounts.
- `event_time` is parsed into a `TIMESTAMP_LTZ(3)` value.
- Cassandra writes are buffered in Python and flushed either when the batch hits `CASSANDRA_BATCH_SIZE` (default 50) or the flush interval elapses. Each flush logs throughput/latency metrics.

## Getting Started
1. **Build images**
   ```bash
   docker compose build
   ```
2. **Start infrastructure (Kafka, Cassandra, Flink, init jobs)**
   ```bash
   docker compose up -d kafka cassandra init-cassandra kafka-init \
     flink-jobmanager flink-taskmanager flink-submit
   ```
3. **Start the publisher once everything is healthy**
   ```bash
   docker compose up -d publisher
   ```
   Or run it manually:
   ```bash
   docker run -d --name publisher --network de-stream_default \
     -e KAFKA_BROKER=kafka:9092 -e KAFKA_TOPIC=events -e EVENTS_PER_SEC=50 \
     de-stream/publisher:latest
   ```
4. **Check service UIs**
   - Flink JobManager web UI: http://localhost:8081
   - Kafka broker bootstrap: `localhost:9092` (containers use `kafka:9092`)
   - Cassandra CQL: `localhost:9042`

## Validation
1. Open a Cassandra shell:
   ```bash
   docker compose exec cassandra cqlsh
   ```
2. Run:
   ```sql
   USE de_stream;
   SELECT * FROM events LIMIT 5;
   ```
   You should see transformed rows with hashed user IDs, normalized text fields, and VAT-adjusted amounts.

## Monitoring & Screenshots
- Follow streaming logs:
  - Flink TaskManager: `docker compose logs -f flink-taskmanager`
  - Flink submitter: `docker compose logs -f flink-submit`
  - Publisher: `docker compose logs -f publisher`
  - Kafka initializer: `docker compose logs -f kafka-init`
- Flink metrics (throughput, latency, writes) are emitted every ~5s and also persisted to `flink/app/logs/flink_job.log`.

![Screenshot of the Flink dashboard while the job processes Kafka events](image/1.png)

![Sample Cassandra query showing curated events landing in de_stream.events](image/2.png)

## Configuration
| Component | Environment variables |
| --- | --- |
| Publisher | `KAFKA_BROKER` (`kafka:9092`), `KAFKA_TOPIC` (`events`), `EVENTS_PER_SEC` (`50`) |
| Flink job | `KAFKA_BROKER` (`kafka:9092`), `KAFKA_TOPIC` (`events`), `CASSANDRA_HOST` (`cassandra`), `FLINK_PARALLELISM` (`5`), `LOG_DIR` (`/opt/app/logs`), `CASSANDRA_BATCH_SIZE`, `CASSANDRA_FLUSH_INTERVAL`, `METRICS_LOG_INTERVAL` |
| Spark demo (optional) | `spark/app/.env` provides `KAFKA_BROKER`, `KAFKA_TOPIC`, `CASSANDRA_HOST`, `CHECKPOINT_LOCATION`, `STARTING_OFFSETS` |

You can override these either by editing the `.env` file(s) or passing `environment:` overrides in `docker-compose.yml`.

## Repository Layout
```
.
├── cassandra/          # Schema and bootstrap script
├── flink/              # Custom PyFlink image, config, and job
├── kafka/              # Topic initialization helper
├── publisher/          # Faker-based Kafka producer
├── spark/              # Optional PySpark Structured Streaming sample
├── image/              # Architecture & UI screenshots used in README
└── docker-compose.yml  # Service definitions and dependencies
```

## Troubleshooting
- **Publisher timeouts**: ensure `kafka-init` logs “Topic has a leader” before starting the publisher. If Kafka fails repeatedly, rebuild with `docker compose down -v && docker compose up -d --build`.
- **Missing keyspace/table**: check `init-cassandra` logs; it should print “Applying schema…” then exit 0 before Flink runs.
- **First run feels slow**: Flink and Spark download dependencies the first time; subsequent startups are faster.

## Local Development
- The PyFlink job lives at `flink/app/flink_to_cassandra.py`—you can iterate locally by running `flink run -py` against the cluster.
- The `spark/app/stream_to_cassandra.py` script mirrors the same transformations using Structured Streaming (handy for experimenting outside Flink). Requirements are listed in `spark/app/requirements.txt`, and `.env` loading is automatic when `python-dotenv` is installed.

## Stop & Cleanup
- Stop services: `docker compose down`
- Stop and remove volumes (wipes Cassandra data): `docker compose down -v`
