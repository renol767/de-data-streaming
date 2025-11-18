#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP=${BOOTSTRAP:-kafka:9092}
TOPIC=${TOPIC:-events}

echo "[kafka-init] Waiting for Kafka at ${BOOTSTRAP}..."
for i in {1..120}; do
  if /opt/bitnami/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --list >/dev/null 2>&1; then
    echo "[kafka-init] Kafka is reachable."
    break
  fi
  echo "[kafka-init] Not ready yet ($i), retrying..."
  sleep 2
done

if ! /opt/bitnami/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --list >/dev/null 2>&1; then
  echo "[kafka-init] ERROR: Kafka not reachable after waiting."
  exit 1
fi

echo "[kafka-init] Creating topic '${TOPIC}' if not exists..."
/opt/bitnami/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" \
  --create --if-not-exists --topic "$TOPIC" --replication-factor 1 --partitions 5 || true

echo "[kafka-init] Waiting for topic leader..."
for i in {1..60}; do
  desc=$(/opt/bitnami/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --describe --topic "$TOPIC" 2>/dev/null || true)
  echo "$desc"
  if [[ -n "$desc" && "$desc" != *"Leader: -1"* ]]; then
    echo "[kafka-init] Topic '$TOPIC' has a leader."
    break
  fi
  echo "[kafka-init] Topic not ready, waiting... ($i)"
  sleep 2
done

echo "[kafka-init] Listing topics:"
/opt/bitnami/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --list
echo "[kafka-init] Done."
