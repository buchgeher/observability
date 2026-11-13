#!/bin/bash
# Lab 1: Generate log entries visible in Grafana Loki
BASE_URL="http://localhost:8080"

echo "Lab 1 — Generating log entries"
echo "================================"
echo ""

echo "Step 1: Normal INFO logs (5 entries per call)..."
for i in {1..3}; do
  curl -s $BASE_URL/api/lab/logs | jq -r .message 2>/dev/null || curl -s $BASE_URL/api/lab/logs
  echo ""
  sleep 0.5
done

echo ""
echo "Step 2: Degraded scenario with WARN + ERROR logs (7 entries per call)..."
for i in {1..3}; do
  curl -s $BASE_URL/api/lab/logs/noisy | jq -r .message 2>/dev/null || curl -s $BASE_URL/api/lab/logs/noisy
  echo ""
  sleep 0.5
done

echo ""
echo "Step 3: Triggering error endpoint (generates error log + error span)..."
for i in {1..3}; do
  curl -s $BASE_URL/api/orders/broken > /dev/null
  sleep 0.3
done

echo ""
echo "Done! Now go to Grafana (http://localhost:3000) → Explore → choose datasource 'Loki'."
echo "Query logs, e.g.:"
echo '  {service_name="api-gateway"}'
echo "Or filter by log level / severity in Loki."
