#!/bin/sh
# Create the topic the producer writes to. Safe to run again.
#   Runs inside the kafka-1 container, so it uses the DOCKER door (kafka-1:19092), not localhost.
#   12 partitions: up to 12 parallel readers, and divides evenly across 3 brokers
#   3 copies of each partition; a write needs 2 of them (min.insync.replicas) to succeed
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092 \
  --create --if-not-exists --topic vehicle-telemetry \
  --partitions 12 --replication-factor 3 \
  --config min.insync.replicas=2 \
  --config retention.ms=86400000   # keep messages for 1 day

# Dead-letter queue: messages ingest.py rejects, with the reason.
#   3 partitions: bad data should be rare, so little parallelism is needed
#   7 days: time for a human to notice, investigate and fix before Kafka deletes the evidence
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092 \
  --create --if-not-exists --topic vehicle-telemetry-dlq \
  --partitions 3 --replication-factor 3 \
  --config min.insync.replicas=2 \
  --config retention.ms=604800000  # keep messages for 7 days

for t in vehicle-telemetry vehicle-telemetry-dlq; do
  docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092 --describe --topic $t
done
