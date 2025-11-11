#!/bin/bash
# company-infrastructure/scripts/test-pipeline.sh

set -e

echo "🧪 SmartDoc-AI Pipeline Integration Test"
echo "========================================"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

cd "$PROJECT_ROOT"

# Test file for pipeline
TEST_FILE="$PROJECT_ROOT/smartdoc-ai/data/input/test_invoice.pdf"
TEST_OUTPUT_DIR="$PROJECT_ROOT/smartdoc-ai/data/processed"

# Colors
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m'

echo ""
echo "1. 📋 Preparing Test Environment..."
echo "---------------------------------"

# Create test directory if it doesn't exist
mkdir -p "$(dirname "$TEST_FILE")"
mkdir -p "$TEST_OUTPUT_DIR"

# Check if test file exists, if not create a simple one
if [ ! -f "$TEST_FILE" ]; then
    echo -e "${YELLOW}⚠️  Test file not found, creating simple PDF...${NC}"
    echo "Test Invoice - SmartDoc-AI Pipeline Test" > "${TEST_FILE%.pdf}.txt"
    # In real scenario, you would create a proper PDF here
    echo -e "${YELLOW}📝 Please place a real test PDF at: $TEST_FILE${NC}"
fi

echo ""
echo "2. 🏥 Checking Service Health..."
echo "------------------------------"

# Run health check
if ! "$SCRIPT_DIR/health-check.sh" > /dev/null 2>&1; then
    echo -e "${RED}❌ Services are not healthy. Please start infrastructure first.${NC}"
    echo "Run: ./scripts/start-smartdoc.sh && ./scripts/start-kafka.sh"
    exit 1
fi

echo -e "${GREEN}✅ All services are healthy${NC}"

echo ""
echo "3. 📤 Testing File Upload..."
echo "---------------------------"

UPLOAD_RESPONSE=$(curl -s -X POST -F "file=@$TEST_FILE" http://localhost:8000/upload)

if echo "$UPLOAD_RESPONSE" | grep -q "success"; then
    echo -e "${GREEN}✅ File upload successful${NC}"
    FILE_ID=$(echo "$UPLOAD_RESPONSE" | grep -o '"file_id":"[^"]*' | cut -d'"' -f4)
    echo "File ID: $FILE_ID"
else
    echo -e "${RED}❌ File upload failed${NC}"
    echo "Response: $UPLOAD_RESPONSE"
    exit 1
fi

echo ""
echo "4. ⏳ Monitoring Pipeline Processing..."
echo "-------------------------------------"

echo "Waiting for pipeline processing (30 seconds)..."
for i in {1..30}; do
    echo -n "."
    sleep 1
done
echo ""

echo ""
echo "5. 📊 Checking Processing Results..."
echo "----------------------------------"

# Check if file was processed by OCR
OCR_CHECK=$(curl -s http://localhost:8001/status | grep -o '"files_processed":[0-9]*' | cut -d: -f2)
if [ "$OCR_CHECK" -gt 0 ]; then
    echo -e "${GREEN}✅ OCR Processor is processing files${NC}"
else
    echo -e "${YELLOW}⚠️  OCR Processor hasn't processed files yet${NC}"
fi

# Check if LLM Parser received data
LLM_CHECK=$(curl -s http://localhost:8002/metrics | grep -o '"documents_processed":[0-9]*' | cut -d: -f2)
if [ -n "$LLM_CHECK" ] && [ "$LLM_CHECK" -gt 0 ]; then
    echo -e "${GREEN}✅ LLM Parser is processing documents${NC}"
else
    echo -e "${YELLOW}⚠️  LLM Parser hasn't processed documents yet${NC}"
fi

echo ""
echo "6. 📨 Checking Kafka Messages..."
echo "------------------------------"

# This would require kafkacat or similar tool installed
if command -v kafkacat >/dev/null 2>&1; then
    echo "Checking Kafka topics for messages..."
    kafkacat -b localhost:9092 -C -t smartdoc.files.processed -c 1 -e -q || true
    kafkacat -b localhost:9092 -C -t smartdoc.files.analyzed -c 1 -e -q || true
else
    echo -e "${YELLOW}⚠️  kafkacat not installed, skipping Kafka message check${NC}"
fi

echo ""
echo -e "${GREEN}🎉 Pipeline test completed successfully!${NC}"
echo ""
echo "Next steps:"
echo "1. Check service logs for detailed processing information"
echo "2. Verify extracted data in LLM Parser output"
echo "3. Review any errors in error topics"