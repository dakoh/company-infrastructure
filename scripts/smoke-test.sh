#!/bin/bash
# company-infrastructure/scripts/smoke-test.sh

set -e

echo "🚀 SmartDoc-AI Smoke Test"
echo "========================"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

cd "$PROJECT_ROOT"

# Colors
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m'

FAILED_TESTS=0
PASSED_TESTS=0

run_test() {
    local test_name=$1
    local command=$2
    
    echo -n "Running $test_name... "
    
    if eval "$command" > /dev/null 2>&1; then
        echo -e "${GREEN}✓ PASS${NC}"
        ((PASSED_TESTS++))
        return 0
    else
        echo -e "${RED}✗ FAIL${NC}"
        ((FAILED_TESTS++))
        return 1
    fi
}

echo ""
echo "1. 🏥 Basic Health Checks"
echo "------------------------"

run_test "File-Ingestor Health" "curl -f -s http://localhost:8000/health"
run_test "OCR-Processor Health" "curl -f -s http://localhost:8001/health"
run_test "LLM-Parser Health" "curl -f -s http://localhost:8002/health"

echo ""
echo "2. 📊 Service Status Checks"
echo "--------------------------"

run_test "File-Ingestor Status" "curl -f -s http://localhost:8000/status"
run_test "OCR-Processor Status" "curl -f -s http://localhost:8001/status" 
run_test "LLM-Parser Status" "curl -f -s http://localhost:8002/status"

echo ""
echo "3. 🔗 API Endpoint Checks"
echo "-----------------------"

run_test "File-Ingestor Root" "curl -f -s http://localhost:8000/"
run_test "OCR-Processor Root" "curl -f -s http://localhost:8001/"
run_test "LLM-Parser Root" "curl -f -s http://localhost:8002/"

echo ""
echo "4. 📨 Kafka Connectivity"
echo "----------------------"

run_test "Kafka Broker 1" "docker exec kafka-cluster-kafka-1-1 kafka-topics.sh --list --bootstrap-server localhost:9092 > /dev/null"
run_test "Kafka Topics Exist" "docker exec kafka-cluster-kafka-1-1 kafka-topics.sh --list --bootstrap-server localhost:9092 | grep -q 'smartdoc'"

echo ""
echo "5. 🔄 Cross-Service Communication"
echo "-------------------------------"

# Test that services can communicate with each other
run_test "Network Connectivity" "docker network inspect smartdoc-network > /dev/null"

echo ""
echo "📊 Test Summary"
echo "--------------"

TOTAL_TESTS=$((PASSED_TESTS + FAILED_TESTS))

if [ $FAILED_TESTS -eq 0 ]; then
    echo -e "${GREEN}🎉 ALL TESTS PASSED ($PASSED_TESTS/$TOTAL_TESTS)${NC}"
    echo ""
    echo "✅ Smoke test completed successfully!"
    echo "✅ Infrastructure is ready for use"
    exit 0
else
    echo -e "${RED}❌ SOME TESTS FAILED ($PASSED_TESTS/$TOTAL_TESTS passed)${NC}"
    echo ""
    echo "⚠️  Check the following:"
    echo "   - Are all services running? (./scripts/health-check.sh)"
    echo "   - Are there any Docker container issues?"
    echo "   - Check service logs for errors"
    exit 1
fi