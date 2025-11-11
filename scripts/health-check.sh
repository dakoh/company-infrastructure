#!/bin/bash
# company-infrastructure/scripts/health-check.sh

set -e

echo "🏥 SmartDoc-AI Infrastructure Health Check"
echo "=========================================="

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

cd "$PROJECT_ROOT"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

check_service() {
    local name=$1
    local url=$2
    local expected_code=${3:-200}
    
    if curl -f -s -o /dev/null -w "%{http_code}" "$url" | grep -q "$expected_code"; then
        echo -e "✅ ${GREEN}$name: HEALTHY${NC}"
        return 0
    else
        echo -e "❌ ${RED}$name: UNHEALTHY${NC}"
        return 1
    fi
}

check_kafka_topic() {
    local topic=$1
    if docker exec kafka-cluster-kafka-1-1 kafka-topics.sh --list --bootstrap-server localhost:9092 | grep -q "$topic"; then
        echo -e "✅ ${GREEN}Kafka Topic $topic: EXISTS${NC}"
        return 0
    else
        echo -e "❌ ${RED}Kafka Topic $topic: MISSING${NC}"
        return 1
    fi
}

echo ""
echo "🔍 Checking Services Health..."
echo "-----------------------------"

# Check SmartDoc-AI services
check_service "File-Ingestor" "http://localhost:8000/health" || true
check_service "OCR-Processor" "http://localhost:8001/health" || true
check_service "LLM-Parser" "http://localhost:8002/health" || true

echo ""
echo "📊 Checking Kafka Cluster..."
echo "---------------------------"

# Check Kafka brokers
if docker ps | grep -q "kafka-cluster-kafka-1"; then
    echo -e "✅ ${GREEN}Kafka Broker 1: RUNNING${NC}"
else
    echo -e "❌ ${RED}Kafka Broker 1: STOPPED${NC}"
fi

if docker ps | grep -q "kafka-cluster-kafka-2"; then
    echo -e "✅ ${GREEN}Kafka Broker 2: RUNNING${NC}"
else
    echo -e "❌ ${RED}Kafka Broker 2: STOPPED${NC}"
fi

if docker ps | grep -q "kafka-cluster-kafka-3"; then
    echo -e "✅ ${GREEN}Kafka Broker 3: RUNNING${NC}"
else
    echo -e "❌ ${RED}Kafka Broker 3: STOPPED${NC}"
fi

# Check Zookeeper
if docker ps | grep -q "kafka-cluster-zookeeper"; then
    echo -e "✅ ${GREEN}Zookeeper: RUNNING${NC}"
else
    echo -e "❌ ${RED}Zookeeper: STOPPED${NC}"
fi

echo ""
echo "📨 Checking Kafka Topics..."
echo "---------------------------"

# Check essential topics
check_kafka_topic "smartdoc.files.ingested" || true
check_kafka_topic "smartdoc.files.processed" || true
check_kafka_topic "smartdoc.files.analyzed" || true
check_kafka_topic "smartdoc.processing.errors" || true

echo ""
echo "🌐 Checking Network Connectivity..."
echo "---------------------------------"

# Check if services can communicate
if docker network inspect smartdoc-network > /dev/null 2>&1; then
    echo -e "✅ ${GREEN}SmartDoc Network: ACTIVE${NC}"
else
    echo -e "❌ ${RED}SmartDoc Network: MISSING${NC}"
fi

echo ""
echo "📈 Container Status Summary"
echo "---------------------------"
docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}" | head -10

echo ""
echo -e "${YELLOW}Health Check completed!${NC}"