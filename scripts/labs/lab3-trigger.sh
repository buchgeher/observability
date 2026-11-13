#!/bin/bash
# Lab 3: Generate business metrics across all services
BASE_URL="http://localhost:8080"

echo "Lab 3 — Generating metrics data"
echo "=================================="
echo "(Counter, Histogram, Gauge, UpDownCounter across all services)"
echo ""

echo "Step 1: Orders with varied quantities (fills order.quantity histogram)..."
for qty in 1 1 2 1 5 10 2 1 3 25 1 2 1 50 1; do
  ITEM="Widget"
  RESPONSE=$(curl -s -X POST $BASE_URL/api/orders \
    -H "Content-Type: application/json" \
    -d "{\"item\": \"$ITEM\", \"quantity\": $qty}")
  ORDER_ID=$(echo $RESPONSE | jq -r '.id // "error"' 2>/dev/null || echo "$RESPONSE")
  STATUS=$(echo $RESPONSE | jq -r '.status // .error' 2>/dev/null || echo "ok")
  echo "  $ITEM x$qty → $ORDER_ID ($STATUS)"
  sleep 0.5
done

echo ""
echo "Step 2: Gadget orders (different item attribute in metrics)..."
for qty in 1 2 1 3; do
  RESPONSE=$(curl -s -X POST $BASE_URL/api/orders \
    -H "Content-Type: application/json" \
    -d "{\"item\": \"Gadget\", \"quantity\": $qty}")
  ORDER_ID=$(echo $RESPONSE | jq -r '.id // "error"' 2>/dev/null || echo "$RESPONSE")
  STATUS=$(echo $RESPONSE | jq -r '.status // .error' 2>/dev/null || echo "ok")
  echo "  Gadget x$qty → $ORDER_ID ($STATUS)"
  sleep 0.5
done

echo ""
echo "Step 3: Out-of-stock orders (increments orders.rejected.total)..."
for i in {1..5}; do
  RESPONSE=$(curl -s -X POST $BASE_URL/api/orders \
    -H "Content-Type: application/json" \
    -d '{"item": "Thingamajig", "quantity": 1}')
  echo "  Thingamajig → $(echo $RESPONSE | jq -r '.error // .status' 2>/dev/null || echo "$RESPONSE")"
  sleep 0.3
done

echo ""
echo "Step 4: Error endpoint (increments gateway.upstream_errors.total)..."
for i in {1..3}; do
  curl -s $BASE_URL/api/orders/broken > /dev/null
done
echo "  /api/orders/broken called 3 times"

echo ""
echo "Done! In Grafana (http://localhost:3000):"
echo "  1. Open Dashboards → 'Order & Fulfillment Overview'"
echo "  2. Or in Explore → 'Prometheus' run queries like:"
echo "     - app_orders_created_total"
echo "     - app_orders_rejected_total"
echo "     - app_inventory_stock_level"
echo "     - app_fulfillment_in_flight"
echo "     - histogram_quantile(0.95, sum(rate(app_fulfillment_duration_bucket[1m])) by (le))"
