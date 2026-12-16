#!/usr/bin/env bash
set -euo pipefail

CONTAINER_NAME="${1:-nyc-taxi-kafka}"
TOPIC_NAME="${2:-taxi-trips}"
PARTITIONS="${3:-3}"
REPLICATION_FACTOR="${4:-1}"

echo "Creating Kafka topic '${TOPIC_NAME}' (${PARTITIONS} partitions, replication factor ${REPLICATION_FACTOR})..."

docker exec "${CONTAINER_NAME}" kafka-topics \
  --create \
  --if-not-exists \
  --topic "${TOPIC_NAME}" \
  --bootstrap-server localhost:9092 \
  --partitions "${PARTITIONS}" \
  --replication-factor "${REPLICATION_FACTOR}"

echo "Describing topic '${TOPIC_NAME}':"
docker exec "${CONTAINER_NAME}" kafka-topics \
  --describe \
  --topic "${TOPIC_NAME}" \
  --bootstrap-server localhost:9092
