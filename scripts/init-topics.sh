#!/bin/sh
set -e

echo "Creating topics..."
/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:19092 \
  --create --if-not-exists --topic events \
  --partitions 3 --replication-factor 3 \
  --config min.insync.replicas=2

/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:19092 \
  --create --if-not-exists --topic events.dlt \
  --partitions 3 --replication-factor 3

echo "Topics created successfully."