#!/bin/bash

# Consume messages from a Kafka topic

KAFKA_CONTAINER="groww-kafka"
BOOTSTRAP_SERVER="localhost:9092"

# Default topic
TOPIC=${1:-"groww-stocks-data"}

echo "Consuming messages from topic: $TOPIC"
echo "Press Ctrl+C to stop..."
echo "=========================="

# Check if Kafka container is running
if ! docker ps | grep -q $KAFKA_CONTAINER; then
    echo "Error: Kafka container '$KAFKA_CONTAINER' is not running"
    echo "Please start the services first: docker-compose up -d"
    exit 1
fi

docker exec -it $KAFKA_CONTAINER kafka-console-consumer \
    --bootstrap-server $BOOTSTRAP_SERVER \
    --topic $TOPIC \
    --from-beginning \
    --property print.timestamp=true \
    --property print.key=true \
    --property print.value=true