#!/bin/bash

# Complete Company Infrastructure Deployment Script
# Deploys all components: networks, Kafka cluster, and SmartDoc-AI

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

echo "==========================================="
echo "Company Infrastructure Deployment"
echo "==========================================="

# Color codes for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Logging functions
log_info() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

log_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

log_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Check if required directories exist
check_directory() {
    if [ ! -d "$1" ]; then
        log_error "Directory $1 not found"
        exit 1
    fi
}

# Function to check if Docker is running
check_docker() {
    if ! docker info > /dev/null 2>&1; then
        log_error "Docker is not running"
        exit 1
    fi
}

# Function to check if a service is running
is_service_running() {
    local service_name=$1
    if docker ps --format "table {{.Names}}" | grep -q "$service_name"; then
        return 0
    else
        return 1
    fi
}

# Function to deploy shared networks
deploy_networks() {
    log_info "Deploying shared Docker networks..."
    cd "$PROJECT_ROOT/shared-networks"
    
    if docker compose up -d; then
        log_success "Shared networks deployed successfully"
    else
        log_error "Failed to deploy shared networks"
        exit 1
    fi
}

# Function to deploy Kafka cluster
deploy_kafka() {
    log_info "Deploying Kafka cluster..."
    cd "$PROJECT_ROOT/kafka-cluster"
    
    if docker compose up -d; then
        log_success "Kafka cluster deployed successfully"
    else
        log_error "Failed to deploy Kafka cluster"
        exit 1
    fi
    
    # Wait for Kafka to be ready
    wait_for_kafka
}

# Function to wait for Kafka cluster
wait_for_kafka() {
    log_info "Waiting for Kafka cluster to be ready..."
    local max_attempts=30
    local attempt=1
    
    until docker exec kafka-broker-1 kafka-topics --bootstrap-server kafka-1:9092 --list > /dev/null 2>&1; do
        if [ $attempt -eq $max_attempts ]; then
            log_error "Kafka cluster not ready after $max_attempts attempts"
            exit 1
        fi
        
        log_info "Attempt $attempt/$max_attempts: Kafka not ready, retrying in 5 seconds..."
        sleep 5
        attempt=$((attempt + 1))
    done
    
    log_success "Kafka cluster is ready"
}

# Function to deploy SmartDoc-AI
deploy_smartdoc() {
    log_info "Deploying SmartDoc-AI services..."
    cd "$PROJECT_ROOT/smartdoc-ai"
    
    # Build services
    log_info "Building SmartDoc services..."
    if docker compose build; then
        log_success "SmartDoc services built successfully"
    else
        log_error "Failed to build SmartDoc services"
        exit 1
    fi
    
    # Start services
    log_info "Starting SmartDoc services..."
    if docker compose up -d; then
        log_success "SmartDoc services started successfully"
    else
        log_error "Failed to start SmartDoc services"
        exit 1
    fi
}

# Function to check deployment health
check_deployment_health() {
    log_info "Checking deployment health..."
    
    local all_healthy=true
    
    # Check Kafka services
    local kafka_services=("kafka-zookeeper" "kafka-broker-1" "kafka-broker-2" "kafka-broker-3" "kafka-ui")
    for service in "${kafka_services[@]}"; do
        if is_service_running "$service"; then
            log_success "$service is running"
        else
            log_error "$service is not running"
            all_healthy=false
        fi
    done
    
    # Check SmartDoc services
    local smartdoc_services=("smartdoc-file-ingestor" "smartdoc-ocr-processor" "smartdoc-llm-parser")
    for service in "${smartdoc_services[@]}"; do
        if is_service_running "$service"; then
            log_success "$service is running"
        else
            log_error "$service is not running"
            all_healthy=false
        fi
    done
    
    if [ "$all_healthy" = true ]; then
        log_success "All services are running healthy"
    else
        log_warning "Some services may not be healthy. Check logs with: docker compose logs"
    fi
}

# Function to display deployment summary
show_deployment_summary() {
    echo ""
    echo "==========================================="
    echo "DEPLOYMENT SUMMARY"
    echo "==========================================="
    echo "Infrastructure Components:"
    echo "  ✅ Shared Docker Networks"
    echo "  ✅ Kafka Cluster (3 brokers + zookeeper)"
    echo "  ✅ Kafka UI Dashboard"
    echo "  ✅ SmartDoc-AI Application"
    echo ""
    echo "Access Points:"
    echo "  - File Ingestor API:  http://localhost:8000"
    echo "  - LLM Parser API:     http://localhost:8001"
    echo "  - Kafka UI:           http://localhost:8080"
    echo "  - File Ingestor Health: http://localhost:8000/health"
    echo ""
    echo "Management Commands:"
    echo "  - View all logs:    docker compose logs -f (in respective directories)"
    echo "  - Stop all:         ./scripts/stop-all.sh"
    echo "  - Restart SmartDoc: ./scripts/start-smartdoc.sh"
    echo ""
    echo "Next Steps:"
    echo "  1. Upload files to: company-infrastructure/smartdoc-ai/data/input/"
    echo "  2. Monitor processing via Kafka UI"
    echo "  3. Check service logs if issues occur"
    echo "==========================================="
}

# Function to stop all services
stop_all_services() {
    log_info "Stopping all services..."
    
    cd "$PROJECT_ROOT/smartdoc-ai"
    docker compose down
    
    cd "$PROJECT_ROOT/kafka-cluster"
    docker compose down
    
    cd "$PROJECT_ROOT/shared-networks"
    docker compose down
    
    log_success "All services stopped"
}

# Main deployment function
main() {
    log_info "Starting complete infrastructure deployment..."
    check_docker
    
    # Check required directories
    check_directory "$PROJECT_ROOT/shared-networks"
    check_directory "$PROJECT_ROOT/kafka-cluster"
    check_directory "$PROJECT_ROOT/smartdoc-ai"
    
    # Deployment sequence
    deploy_networks
    deploy_kafka
    deploy_smartdoc
    
    # Health check
    sleep 10
    check_deployment_health
    show_deployment_summary
}

# Handle script arguments
case "${1:-}" in
    --help|-h)
        echo "Usage: $0 [OPTIONS]"
        echo ""
        echo "Options:"
        echo "  -h, --help    Show this help message"
        echo "  stop          Stop all infrastructure services"
        echo "  restart       Restart all infrastructure services"
        echo "  status        Show current deployment status"
        echo ""
        echo "Deploys complete company infrastructure:"
        echo "  - Shared Docker networks"
        echo "  - Central Kafka cluster"
        echo "  - SmartDoc-AI application"
        exit 0
        ;;
    stop)
        stop_all_services
        ;;
    restart)
        log_info "Restarting all infrastructure..."
        stop_all_services
        sleep 5
        main
        ;;
    status)
        log_info "Current deployment status:"
        check_deployment_health
        ;;
    *)
        main
        ;;
esac