#!/bin/sh
set -eu

brokers=${KAFKA_BROKERS:-localhost:9092}
partitions=${KAFKA_PARTITIONS:-3}
replicas=${KAFKA_REPLICATION_FACTOR:-1}
kafka_topics=${KAFKA_TOPICS_BIN:-kafka-topics.sh}

for topic in goa1002.raw goa1002.telemetry goa1002.dlq; do
    "$kafka_topics" --bootstrap-server "$brokers" --create --if-not-exists \
        --topic "$topic" --partitions "$partitions" --replication-factor "$replicas"
done
