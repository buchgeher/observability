#!/bin/bash
set -e

GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

ok()   { echo -e "  ${GREEN}[OK]${NC}  $*"; }
fail() { echo -e "  ${RED}[FAIL]${NC} $*"; }
info() { echo -e "  ${BLUE}[INFO]${NC} $*"; }
warn() { echo -e "  ${YELLOW}[WARN]${NC} $*"; }

echo ""
echo -e "${YELLOW}==> Checking prerequisites${NC}"

if command -v docker &>/dev/null; then
  ok "docker found"
else
  fail "docker not found — please install Docker Desktop / Docker Engine"
  exit 1
fi

if ! docker info &>/dev/null 2>&1; then
  fail "Docker daemon is not running. Please start Docker."
  exit 1
fi
ok "Docker daemon is running"

echo ""
echo -e "${YELLOW}==> Starting full stack via Docker Compose${NC}"
cd "$REPO_ROOT"
docker compose down -v --remove-orphans 2>/dev/null || true
docker compose up -d --build

echo ""
echo -e "${YELLOW}==> Waiting for services to become healthy...${NC}"
sleep 10

echo ""
echo -e "${GREEN}====================================================${NC}"
echo -e "${GREEN}  Observability Stack & Microservices Ready!        ${NC}"
echo -e "${GREEN}====================================================${NC}"
echo ""
echo "  Applications & Interfaces:"
echo "    • API Gateway:     http://localhost:8080"
echo "    • Swagger Docs:    http://localhost:8080/docs"
echo "    • Kafbat UI:       http://localhost:9091"
echo ""
echo "  Observability Stack:"
echo "    • Grafana:         http://localhost:3000  (user: admin / pass: admin)"
echo "    • Prometheus:      http://localhost:9090"
echo "    • Tempo:           http://localhost:3200"
echo "    • Loki:            http://localhost:3100"
echo "    • OTel Collector:  http://localhost:4318 (HTTP) / localhost:4317 (gRPC)"
echo ""
echo "  Run Labs:"
echo "    bash scripts/labs/lab1-trigger.sh   # Generate structured logs for Loki"
echo "    bash scripts/labs/lab2-trigger.sh   # Generate distributed traces for Tempo"
echo "    bash scripts/labs/lab3-trigger.sh   # Generate metrics for Prometheus & Grafana"
echo "    bash scripts/labs/lab4-trigger.sh   # Error spike simulation"
echo ""
