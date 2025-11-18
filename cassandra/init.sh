#!/usr/bin/env bash
set -euo pipefail

for i in {1..60}; do
  echo "[init-cassandra] Waiting for Cassandra... ($i)";
  if cqlsh cassandra -e 'DESCRIBE CLUSTER' >/dev/null 2>&1; then
    break
  fi
  sleep 2
done

if ! cqlsh cassandra -e 'DESCRIBE CLUSTER' >/dev/null 2>&1; then
  echo "[init-cassandra] Cassandra not reachable after waiting"
  exit 1
fi

echo "[init-cassandra] Applying schema..."
cqlsh cassandra -f /init.cql
echo "[init-cassandra] Done"

