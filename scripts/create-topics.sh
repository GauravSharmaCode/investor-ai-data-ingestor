#!/bin/bash

# Create Kafka topics for Groww data ingestion

KAFKA_CONTAINER="groww-kafka"
BOOTSTRAP_SERVER="localhost:9092"

echo "Creating Kafka topics..."

# Check if Kafka container is running
if ! docker ps | grep -q $KAFKA_CONTAINER; then
    echo "Error: Kafka container '$KAFKA_CONTAINER' is not running"
    echo "Please start the services first: docker-compose up -d"
    exit 1
fi

# Function to create topic
create_topic() {
    local topic_name=$1
    local partitions=$2
    local replication_factor=$3
    
    echo "Creating topic: $topic_name"
    docker exec $KAFKA_CONTAINER kafka-topics --create \
        --bootstrap-server $BOOTSTRAP_SERVER \
        --topic $topic_name \
        --partitions $partitions \
        --replication-factor $replication_factor \
        --if-not-exists
}

# Create topics
create_topic "groww-stocks-data" 3 1
create_topic "groww-orders-data" 3 1  
create_topic "groww-positions-data" 2 1
create_topic "groww-api-data" 2 1

echo "Topics created successfully!"
echo ""
echo "Listing all topics:"
docker exec $KAFKA_CONTAINER kafka-topics --list --bootstrap-server $BOOTSTRAP_SERVER