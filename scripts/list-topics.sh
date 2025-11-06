#!/bin/bash

# List all Kafka topics

KAFKA_CONTAINER="groww-kafka"
BOOTSTRAP_SERVER="localhost:9092"

echo "Listing all Kafka topics..."

# Check if Kafka container is running
if ! docker ps | grep -q $KAFKA_CONTAINER; then
    echo "Error: Kafka container '$KAFKA_CONTAINER' is not running"
    echo "Please start the services first: docker-compose up -d"
    exit 1
fi

docker exec $KAFKA_CONTAINER kafka-topics --list --bootstrap-server $BOOTSTRAP_SERVER

echo ""
echo "Topic details:"
echo "=============="

# Get details for each topic
topics=$(docker exec $KAFKA_CONTAINER kafka-topics --list --bootstrap-server $BOOTSTRAP_SERVER)

for topic in $topics; do
    echo ""
    echo "Topic: $topic"
    docker exec $KAFKA_CONTAINER kafka-topics --describe --bootstrap-server $BOOTSTRAP_SERVER --topic $topic
done