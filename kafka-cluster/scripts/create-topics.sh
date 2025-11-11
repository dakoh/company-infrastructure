#!/bin/bash
# company-infrastructure/kafka-cluster/scripts/create-topics.sh

set -e

echo "📨 Creating SmartDoc-AI Kafka Topics"
echo "==================================="

KAFKA_BROKER="localhost:9092"

create_topic() {
    local topic_name=$1
    local partitions=${2:-3}
    local replication=${3:-2}
    
    echo -n "Creating topic $topic_name... "
    
    docker exec kafka-cluster-kafka-1-1 kafka-topics.sh \
        --create \
        --topic "$topic_name" \
        --partitions "$partitions" \
        --replication-factor "$replication" \
        --bootstrap-server "$KAFKA_BROKER" \
        --if-not-exists
    
    echo "✅ DONE"
}

echo ""
echo "Creating essential topics..."
echo "---------------------------"

# Main pipeline topics
create_topic "smartdoc.files.ingested" 3 2
create_topic "smartdoc.files.processed" 3 2  
create_topic "smartdoc.files.analyzed" 3 2

# Error handling topics
create_topic "smartdoc.processing.errors" 3 2
create_topic "smartdoc.dead.letter" 3 2

# Monitoring topics
create_topic "smartdoc.metrics" 3 2
create_topic "smartdoc.audit" 3 2

echo ""
echo "📋 Topic Listing"
echo "---------------"

docker exec kafka-cluster-kafka-1-1 kafka-topics.sh \
    --list \
    --bootstrap-server "$KAFKA_BROKER" \
    | grep "smartdoc"

echo ""
echo "📊 Topic Details"
echo "--------------"

for topic in smartdoc.files.ingested smartdoc.files.processed smartdoc.files.analyzed; do
    echo ""
    echo "Topic: $topic"
    docker exec kafka-cluster-kafka-1-1 kafka-topics.sh \
        --describe \
        --topic "$topic" \
        --bootstrap-server "$KAFKA_BROKER"
done

echo ""
echo "✅ All Kafka topics created successfully!"