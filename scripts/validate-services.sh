#!/bin/bash
# company-infrastructure/scripts/validate-services.sh

set -e

echo "🔍 SmartDoc-AI Services Validation"
echo "=================================="

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

cd "$PROJECT_ROOT"

# Colors
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m'

validate_service() {
    local service_name=$1
    local port=$2
    local endpoint=$3
    
    echo -n "Validating $service_name... "
    
    if curl -s -f "http://localhost:$port$endpoint" > /dev/null; then
        echo -e "${GREEN}✓ OK${NC}"
        return 0
    else
        echo -e "${RED}✗ FAILED${NC}"
        return 1
    fi
}

validate_kafka_topic() {
    local topic=$1
    echo -n "Validating Kafka topic $topic... "
    
    if docker exec kafka-cluster-kafka-1-1 kafka-topics.sh --list --bootstrap-server localhost:9092 | grep -q "$topic"; then
        echo -e "${GREEN}✓ EXISTS${NC}"
        return 0
    else
        echo -e "${RED}✗ MISSING${NC}"
        return 1
    fi
}

echo ""
echo "📋 Service Configuration Validation"
echo "----------------------------------"

# Validate environment variables
echo -n "Checking environment variables... "
if [ -f "smartdoc-ai/.env" ]; then
    source "smartdoc-ai/.env"
    if [ -n "$DEEPSEEK_API_KEY" ] && [ -n "$KAFKA_BROKERS" ]; then
        echo -e "${GREEN}✓ OK${NC}"
    else
        echo -e "${RED}✗ INCOMPLETE${NC}"
    fi
else
    echo -e "${RED}✗ MISSING${NC}"
fi

echo ""
echo "🌐 Service Endpoint Validation"
echo "-----------------------------"

validate_service "File-Ingestor" "8000" "/health"
validate_service "OCR-Processor" "8001" "/health" 
validate_service "LLM-Parser" "8002" "/health"

echo ""
echo "📊 Kafka Infrastructure Validation"
echo "---------------------------------"

validate_kafka_topic "smartdoc.files.ingested"
validate_kafka_topic "smartdoc.files.processed"
validate_kafka_topic "smartdoc.files.analyzed"
validate_kafka_topic "smartdoc.processing.errors"

echo ""
echo "🐳 Docker Container Validation"
echo "-----------------------------"

check_container() {
    local container_name=$1
    echo -n "Checking $container_name... "
    
    if docker ps --format "table {{.Names}}" | grep -q "$container_name"; then
        echo -e "${GREEN}✓ RUNNING${NC}"
        return 0
    else
        echo -e "${RED}✗ STOPPED${NC}"
        return 1
    fi
}

check_container "smartdoc-ai-file-ingestor"
check_container "smartdoc-ai-ocr-processor"
check_container "smartdoc-ai-llm-parser"
check_container "kafka-cluster-kafka-1"
check_container "kafka-cluster-zookeeper"

echo ""
echo "🔗 Network Connectivity Validation"
echo "---------------------------------"

echo -n "Checking shared network... "
if docker network ls | grep -q "smartdoc-network"; then
    echo -e "${GREEN}✓ ACTIVE${NC}"
else
    echo -e "${RED}✗ MISSING${NC}"
fi

echo ""
echo "📈 Resource Usage Check"
echo "----------------------"

echo "Container Resource Usage:"
docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}" | head -10

echo ""
echo -e "${GREEN}✅ Service validation completed!${NC}"