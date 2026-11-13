#!/bin/bash
# Lab 2: Generate distributed traces across all services
BASE_URL="http://localhost:8080"

echo "Lab 2 — Generating distributed traces"
echo "======================================="
echo "(api-gateway → order-service → inventory-service → Kafka → fulfillment-service)"
echo ""

echo "Step 1: Successful orders (Widget is in stock)..."
for i in {1..6}; do
  RESPONSE=$(curl -s -X POST $BASE_URL/api/orders \
    -H "Content-Type: application/json" \
    -d "{\"item\": \"Widget\", \"quantity\": $i}")
  ORDER_ID=$(echo $RESPONSE | jq -r '.id // "error"' 2>/dev/null || echo "$RESPONSE")
  STATUS=$(echo $RESPONSE | jq -r '.status // .error' 2>/dev/null || echo "ok")
  echo "  Widget x$i → $ORDER_ID ($STATUS)"
  sleep 0.8
done

echo ""
echo "Step 2: Out-of-stock order (Thingamajig has 0 stock → 409)..."
RESPONSE=$(curl -s -X POST $BASE_URL/api/orders \
  -H "Content-Type: application/json" \
  -d '{"item": "Thingamajig", "quantity": 1}')
echo "  Thingamajig → $(echo $RESPONSE | jq -r '.error // .status' 2>/dev/null || echo "$RESPONSE")"

echo ""
echo "Step 3: Error endpoint (generates error span)..."
for i in {1..3}; do
  curl -s $BASE_URL/api/orders/broken > /dev/null
done
echo "  /api/orders/broken called 3 times"

echo ""
echo "Done! In Grafana (http://localhost:3000) → Explore → choose datasource 'Tempo'."
echo "Search for traces (Search tab) by Service Name:"
echo "  Service: api-gateway  or  order-service"
echo ""
echo "Click into a trace to see the full distributed waterfall span graph:"
echo "  api-gateway → order-service → inventory-service (HTTP)"
echo "                             → postgres (otelsql)"
echo "                             → kafka (publish)"
echo "                                  → fulfillment-service (async consumer)"
