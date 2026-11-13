#!/bin/bash
# Lab 4: Trigger alert threshold
BASE_URL="http://localhost:8080"

echo "Lab 4 — Triggering Alert / High Error Rate"
echo "==========================================="
echo "Generating high error load to test Grafana alerting or dashboard thresholds..."
echo ""

for i in {1..25}; do
  curl -s -X POST $BASE_URL/api/orders \
    -H "Content-Type: application/json" \
    -d "{\"item\": \"Alert-Test-$i\", \"quantity\": 1}" > /dev/null
  curl -s $BASE_URL/api/orders/broken > /dev/null
  echo -n "."
  sleep 0.2
done

echo ""
echo "Done! Check Grafana (http://localhost:3000) dashboards and Prometheus metrics for the error spike."
