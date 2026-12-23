#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka:9094}"
TOPICS_BIN="/opt/kafka/bin/kafka-topics.sh"

create_topic() {
  local name="$1"
  local partitions="$2"
  local retention_ms="$3"
  "$TOPICS_BIN" \
    --bootstrap-server "$BOOTSTRAP" \
    --create \
    --if-not-exists \
    --topic "$name" \
    --partitions "$partitions" \
    --replication-factor 1 \
    --config "cleanup.policy=delete" \
    --config "retention.ms=$retention_ms"
  echo "topic ready: $name (partitions=$partitions)"
}

create_topic telemetry.raw 3 86400000
create_topic telemetry.metrics 3 86400000
create_topic telemetry.alerts 3 604800000
create_topic telemetry.sessions 3 604800000
create_topic telemetry.stats 3 86400000
create_topic telemetry.dlq 3 604800000

echo "all telemetry topics are ready"
