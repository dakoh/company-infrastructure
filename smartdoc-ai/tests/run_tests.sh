#!/bin/bash
# company-infrastructure/smartdoc-ai/tests/run_tests.sh

#!/bin/bash
set -e

echo "🧪 Running SmartDoc-AI Tests"
echo "============================"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

cd "$PROJECT_ROOT"

# Install test dependencies if needed
if [ ! -d "venv" ]; then
    echo "Creating virtual environment..."
    python -m venv venv
    source venv/bin/activate
    pip install -r tests/requirements.txt
else
    source venv/bin/activate
fi

echo ""
echo "1. 🔍 Running Unit Tests..."
echo "--------------------------"

python -m pytest tests/ -v --cov=src --cov-report=html --cov-report=term-missing

echo ""
echo "2. 🔗 Running Integration Tests..."
echo "---------------------------------"

python -m pytest tests/test_integration.py -v -m "integration"

echo ""
echo "3. 📊 Test Coverage Report..."
echo "---------------------------"

python -m pytest --cov=src --cov-report=html --cov-report=term-missing

echo ""
echo "✅ All tests completed!"