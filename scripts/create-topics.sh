#!/bin/bash
# Create Kafka topics for streaming pipeline

KAFKA_CONTAINER="kafka"
TOPICS=("transactions" "fraud_alerts" "metrics" "user_events")

echo "Creating Kafka topics..."

for topic in "${TOPICS[@]}"
do
    echo "Creating topic: $topic"
    docker exec $KAFKA_CONTAINER kafka-topics \
        --create \
        --topic $topic \
        --bootstrap-server localhost:9092 \
        --partitions 3 \
        --replication-factor 1 \
        --if-not-exists
done

echo "Listing all topics:"
docker exec $KAFKA_CONTAINER kafka-topics \
    --list \
    --bootstrap-server localhost:9092

echo "Topics created successfully!"
