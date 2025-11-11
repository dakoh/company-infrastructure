#!/bin/bash

# SmartDoc-AI Deployment Script
# Starts SmartDoc services with central infrastructure dependencies

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
SMARTDOC_DIR="$PROJECT_ROOT/smartdoc-ai"
NETWORKS_DIR="$PROJECT_ROOT/shared-networks"
KAFKA_DIR="$PROJECT_ROOT/kafka-cluster"

echo "==========================================="
echo "Starting SmartDoc-AI Deployment"
echo "==========================================="

# Check if required directories exist
check_directory() {
    if [ ! -d "$1" ]; then
        echo "Error: Directory $1 not found"
        exit 1
    fi
}

check_directory "$SMARTDOC_DIR"
check_directory "$NETWORKS_DIR"
check_directory "$KAFKA_DIR"

# Function to check if Docker is running
check_docker() {
    if ! docker info > /dev/null 2>&1; then
        echo "Error: Docker is not running"
        exit 1
    fi
}

# Function to check if networks exist
check_network() {
    if ! docker network inspect "$1" > /dev/null 2>&1; then
        echo "Error: Docker network $1 not found. Please run shared networks first."
        exit 1
    fi
}

# Function to wait for Kafka to be ready
wait_for_kafka() {
    echo "Waiting for Kafka cluster to be ready..."
    local max_attempts=30
    local attempt=1
    
    until docker exec kafka-broker-1 kafka-topics --bootstrap-server kafka-1:9092 --list > /dev/null 2>&1; do
        if [ $attempt -eq $max_attempts ]; then
            echo "Error: Kafka cluster not ready after $max_attempts attempts"
            exit 1
        fi
        
        echo "Attempt $attempt/$max_attempts: Kafka not ready, retrying in 5 seconds..."
        sleep 5
        attempt=$((attempt + 1))
    done
    
    echo "Kafka cluster is ready"
}

# Main deployment function
deploy_smartdoc() {
    echo "Starting SmartDoc-AI services..."
    
    # Change to smartdoc directory
    cd "$SMARTDOC_DIR"
    
    # Build and start services
    echo "Building SmartDoc services..."
    docker compose build
    
    echo "Starting SmartDoc services..."
    docker compose up -d
    
    # Wait for services to be healthy
    echo "Waiting for services to be healthy..."
    sleep 10
    
    # Check service status
    echo "Service status:"
    docker compose ps
    
    echo "==========================================="
    echo "SmartDoc-AI Deployment Completed"
    echo "==========================================="
    echo "Services:"
    echo "  - File Ingestor: http://localhost:8000"
    echo "  - LLM Parser:    http://localhost:8001" 
    echo "  - Health Check:  http://localhost:8000/health"
    echo ""
    echo "To view logs: docker compose logs -f"
    echo "To stop: docker compose down"
    echo "==========================================="
}

# Main execution
main() {
    check_docker
    
    echo "Checking infrastructure dependencies..."
    check_network "smartdoc-net"
    check_network "kafka-cluster-net"
    
    wait_for_kafka
    deploy_smartdoc
}

# Handle script arguments
case "${1:-}" in
    --help|-h)
        echo "Usage: $0 [OPTIONS]"
        echo ""
        echo "Options:"
        echo "  -h, --help    Show this help message"
        echo "  --no-wait     Skip waiting for Kafka"
        echo ""
        echo "Deploys SmartDoc-AI services with infrastructure checks"
        exit 0
        ;;
    --no-wait)
        echo "Skipping Kafka readiness check..."
        check_docker
        deploy_smartdoc
        ;;
    *)
        main
        ;;
esac