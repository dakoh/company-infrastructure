#!/bin/bash
# company-infrastructure/scripts/stop-all.sh

set -e

echo "🛑 Stopping SmartDoc-AI Infrastructure..."
echo "=========================================="

# Load environment variables
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

cd "$PROJECT_ROOT"

# Stop SmartDoc-AI services
echo "📦 Stopping SmartDoc-AI services..."
cd smartdoc-ai
docker-compose down --remove-orphans

# Stop Kafka cluster
echo "📊 Stopping Kafka cluster..."
cd ../kafka-cluster
docker-compose down --remove-orphans

# Stop monitoring if exists
if [ -d "../monitoring" ] && [ -f "../monitoring/docker-compose.yml" ]; then
    echo "📈 Stopping monitoring stack..."
    cd ../monitoring
    docker-compose down --remove-orphans
fi

# Stop reverse proxy if exists
if [ -d "../reverse-proxy" ] && [ -f "../reverse-proxy/docker-compose.yml" ]; then
    echo "🌐 Stopping reverse proxy..."
    cd ../reverse-proxy
    docker-compose down --remove-orphans
fi

# Remove unused networks
echo "🧹 Cleaning up unused networks..."
docker network prune -f

echo ""
echo "✅ All services stopped successfully!"
echo ""
echo "Remaining running containers:"
docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"