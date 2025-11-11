#!/bin/bash

# Kafka Cluster Deployment Script
# Starts central Kafka cluster for all company projects

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
NETWORKS_DIR="$PROJECT_ROOT/shared-networks"
KAFKA_DIR="$PROJECT_ROOT/kafka-cluster"

echo "==========================================="
echo "Starting Kafka Cluster Deployment"
echo "==========================================="

# Check if required directories exist
check_directory() {
    if [ ! -d "$1" ]; then
        echo "Error: Directory $1 not found"
        exit 1
    fi
}

check_directory "$NETWORKS_DIR"
check_directory "$KAFKA_DIR"

# Function to check if Docker is running
check_docker() {
    if ! docker info > /dev/null 2>&1; then
        echo "Error: Docker is not running"
        exit 1
    fi
}

# Function to create shared networks
create_networks() {
    echo "Creating shared Docker networks..."
    cd "$NETWORKS_DIR"
    
    if ! docker compose up -d; then
        echo "Error: Failed to create shared networks"
        exit 1
    fi
    
    echo "Shared networks created successfully"
}

# Function to check if network exists
check_network() {
    if ! docker network inspect "$1" > /dev/null 2>&1; then
        return 1
    fi
    return 0
}

# Function to deploy Kafka cluster
deploy_kafka() {
    echo "Starting Kafka cluster..."
    cd "$KAFKA_DIR"
    
    # Build and start Kafka services
    echo "Starting Zookeeper and Kafka brokers..."
    docker compose up -d
    
    # Wait for cluster to be ready
    wait_for_kafka_cluster
    
    # Create initial topics for SmartDoc-AI
    create_smartdoc_topics
    
    echo "Kafka cluster deployment completed"
}

# Function to wait for Kafka cluster to be ready
wait_for_kafka_cluster() {
    echo "Waiting for Kafka cluster to be ready..."
    local max_attempts=30
    local attempt=1
    
    until docker exec kafka-broker-1 kafka-topics --bootstrap-server kafka-1:9092 --list > /dev/null 2>&1; do
        if [ $attempt -eq $max_attempts ]; then
            echo "Error: Kafka cluster not ready after $max_attempts attempts"
            exit 1
        fi
        
        echo "Attempt $attempt/$max_attempts: Kafka cluster not ready, retrying in 5 seconds..."
        sleep 5
        attempt=$((attempt + 1))
    done
    
    echo "Kafka cluster is ready"
}

# Function to create initial topics for SmartDoc-AI
create_smartdoc_topics() {
    echo "Creating initial topics for SmartDoc-AI..."
    
    local topics=(
        "smartdoc.files.ingested"
        "smartdoc.files.processed"
        "smartdoc.files.rejected"
        "smartdoc.files.analyzed"
        "smartdoc.processing.errors"
    )
    
    for topic in "${topics[@]}"; do
        echo "Creating topic: $topic"
        docker exec kafka-broker-1 kafka-topics \
            --bootstrap-server kafka-1:9092 \
            --create \
            --topic "$topic" \
            --partitions 3 \
            --replication-factor 2 \
            --if-not-exists || true
    done
    
    echo "Initial topics created successfully"
}

# Function to display cluster information
show_cluster_info() {
    echo "==========================================="
    echo "Kafka Cluster Deployment Completed"
    echo "==========================================="
    echo "Cluster Components:"
    echo "  - Zookeeper:    kafka-zookeeper:2181"
    echo "  - Kafka Brokers: kafka-1:9092, kafka-2:9092, kafka-3:9092"
    echo "  - Kafka UI:     http://localhost:8080"
    echo ""
    echo "Available Topics:"
    docker exec kafka-broker-1 kafka-topics \
        --bootstrap-server kafka-1:9092 \
        --list
    echo ""
    echo "Cluster Health:"
    docker compose ps
    echo ""
    echo "To view logs: docker compose logs -f"
    echo "To stop cluster: docker compose down"
    echo "==========================================="
}

# Main deployment function
main() {
    check_docker
    
    # Create networks if they don't exist
    if ! check_network "kafka-cluster-net" || ! check_network "monitoring-net"; then
        create_networks
    else
        echo "Shared networks already exist"
    fi
    
    deploy_kafka
    show_cluster_info
}

# Handle script arguments
case "${1:-}" in
    --help|-h)
        echo "Usage: $0 [OPTIONS]"
        echo ""
        echo "Options:"
        echo "  -h, --help       Show this help message"
        echo "  --no-topics      Skip creating initial topics"
        echo "  --networks-only  Only create shared networks"
        echo ""
        echo "Deploys central Kafka cluster with shared networks"
        exit 0
        ;;
    --no-topics)
        echo "Skipping topic creation..."
        check_docker
        create_networks
        deploy_kafka_without_topics
        show_cluster_info
        ;;
    --networks-only)
        echo "Creating shared networks only..."
        check_docker
        create_networks
        echo "Shared networks created successfully"
        ;;
    *)
        main
        ;;
esac

# Alternative function without topic creation
deploy_kafka_without_topics() {
    echo "Starting Kafka cluster (without topic creation)..."
    cd "$KAFKA_DIR"
    docker compose up -d
    wait_for_kafka_cluster
}