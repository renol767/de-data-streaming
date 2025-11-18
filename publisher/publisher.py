import json
import os
import random
import signal
import sys
import time
import uuid
from datetime import datetime

from faker import Faker
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError, NoBrokersAvailable, KafkaTimeoutError


def ensure_topic(broker: str, topic: str, partitions: int = 1, rf: int = 1, timeout_sec: int = 60):
    start = time.time()
    last_err = None
    while time.time() - start < timeout_sec:
        try:
            admin = KafkaAdminClient(bootstrap_servers=broker, client_id="publisher-admin")
            try:
                admin.create_topics([NewTopic(name=topic, num_partitions=partitions, replication_factor=rf)])
                print(f"Created topic '{topic}'")
            except TopicAlreadyExistsError:
                pass
            finally:
                admin.close()
            return True
        except (NoBrokersAvailable, KafkaTimeoutError) as e:
            last_err = e
            time.sleep(2)
        except Exception as e:
            last_err = e
            time.sleep(2)
    print(f"Warning: could not ensure topic '{topic}': {last_err}")
    return False


def wait_for_metadata(producer: KafkaProducer, topic: str, timeout_sec: int = 60):
    start = time.time()
    while time.time() - start < timeout_sec:
        try:
            parts = producer.partitions_for(topic)
            if parts:
                return True
        except Exception:
            pass
        time.sleep(1)
    return False


def main():
    broker = os.environ.get("KAFKA_BROKER", "kafka:9092")
    topic = os.environ.get("KAFKA_TOPIC", "events")
    eps = float(os.environ.get("EVENTS_PER_SEC", "50"))  # default 50 eps

    fake = Faker()

    # Ensure topic exists (idempotent) and broker reachable
    ensure_topic(broker, topic)

    producer = KafkaProducer(
        bootstrap_servers=broker,
        key_serializer=lambda v: v.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        linger_ms=50,
        acks="all",
        retries=5,
        retry_backoff_ms=1000,
        request_timeout_ms=60000,
        max_block_ms=120000,
        api_version=(3, 6, 0),
        metadata_max_age_ms=5000,
    )

    if not wait_for_metadata(producer, topic, timeout_sec=60):
        print(f"Warning: metadata for topic '{topic}' not ready; will try to send anyway")

    running = True

    def handle_sigterm(signum, frame):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, handle_sigterm)
    signal.signal(signal.SIGTERM, handle_sigterm)

    print(f"Publisher connected to {broker}, producing to topic '{topic}' at {eps} eps")
    sleep_per_event = 1.0 / eps if eps > 0 else 0

    event_types = ["purchase", "click", "view", "signup"]
    # Fixed set of user_ids to keep ordering per user (100 users)
    user_ids = [f"user_{i:04d}" for i in range(1, 101)]

    while running:
        try:
            uid = random.choice(user_ids)
            event = {
                "event_id": str(uuid.uuid4()),
                "user_id": uid,
                "event_type": random.choice(event_types),
                "amount": round(random.uniform(1, 500), 2),
                "event_time": datetime.utcnow().isoformat(timespec="seconds") + "Z",
            }

            # Add some location context (fall back to Faker city/country)
            loc = fake.location_on_land()
            try:
                city = str(loc[2]) if len(loc) > 2 and loc[2] else fake.city()
                country = str(loc[4]) if len(loc) > 4 and loc[4] else fake.country()
            except Exception:
                city = fake.city()
                country = fake.country()
            event["city"] = city
            event["country"] = country

            # Use user_id as the Kafka message key to preserve per-user ordering
            future = producer.send(topic, key=uid, value=event)
            # Wait on the send to avoid piling up if broker is slow
            future.get(timeout=60)

            if sleep_per_event > 0:
                time.sleep(sleep_per_event)
        except Exception as e:
            print(f"Error producing event: {e}", file=sys.stderr)
            time.sleep(1)

    print("Shutting down publisher...")
    try:
        producer.flush(5)
    finally:
        producer.close()


if __name__ == "__main__":
    main()
