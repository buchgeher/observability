# OpenTelemetry & Grafana Observability Showcase

Hands-on training application covering distributed tracing, metrics, structured logging, and dashboards with **OpenTelemetry (OTel)**, **Grafana**, **Prometheus**, **Tempo**, and **Loki**.

---

## 🏗️ Architecture

```
                                  ┌──▶ OTel Collector (4317/4318)
                                  │         │
┌──────────────┐     HTTP         │         ├── Traces ──▶ Grafana Tempo (3200)
│ Client / Lab ├──────────────┐   │         ├── Metrics ─▶ Prometheus (9090)
└──────────────┘              ▼   │         └── Logs ────▶ Grafana Loki (3100)
                         api-gateway (8080)
                              │
               ┌──────────────┴──────────────┐
               ▼ (HTTP)                      ▼ (HTTP)
         order-service (8081)         inventory-service (8082, PHP/Laravel)
          ├── PostgreSQL (5432)
          └── Kafka (9092)
               │
               ▼ (Async Consumer)
         fulfillment-service (Go)
```

- **OpenTelemetry Instrumentation**:
  - `api-gateway` (Go): OTel HTTP middleware (`otelhttp`), structured logs (`otelslog`), OTLP trace, metric, log exporters.
  - `order-service` (Go): `otelsql` DB tracing, Sarama Kafka header trace context propagation, custom order counters & histograms.
  - `inventory-service` (PHP / Laravel): OTel PHP autoload SDK, custom stock gauge, OTLP HTTP JSON exporter.
  - `fulfillment-service` (Go): Sarama consumer group with OTel trace context extraction, in-flight up-down counters, duration histograms.
- **Observability Backend**:
  - **OTel Collector**: Central ingestion point via standard OTLP (gRPC: 4317, HTTP: 4318).
  - **Grafana Tempo**: Distributed trace storage and waterfall visualization.
  - **Prometheus**: Time-series database scraping Prometheus metrics from OTel Collector.
  - **Grafana Loki**: Log aggregation with full trace correlation (`trace_id` -> Tempo deep-link).
  - **Grafana**: Unified single pane of glass UI pre-provisioned with Prometheus, Tempo, and Loki datasources and an Overview Dashboard.

---

## 📦 Pre-pull Docker Images (Before the Lecture)

To save time during the lecture, please pull all required infrastructure images in advance at home:

```bash
docker pull otel/opentelemetry-collector-contrib:0.114.0
docker pull prom/prometheus:v3.0.0
docker pull grafana/tempo:2.6.1
docker pull grafana/loki:3.2.1
docker pull grafana/grafana:11.3.0
docker pull postgres:16-alpine
docker pull apache/kafka:3.9.0
docker pull ghcr.io/kafbat/kafka-ui:v1.1.0
```

---

## 🚀 Quick Start

### Prerequisites
- [Docker & Docker Compose](https://www.docker.com/) running locally.

### Start the Complete Stack
```bash
bash scripts/setup.sh
# or: docker compose up -d --build
```

### Access UIs
| Service | URL | Credentials |
|---|---|---|
| **Grafana** | [http://localhost:3000](http://localhost:3000) | `admin` / `admin` |
| **API Gateway** | [http://localhost:8080](http://localhost:8080) | - |
| **Swagger UI** | [http://localhost:8080/docs](http://localhost:8080/docs) | - |
| **Kafbat UI (Kafka)** | [http://localhost:9091](http://localhost:9091) | - |
| **Prometheus** | [http://localhost:9090](http://localhost:9090) | - |

---

## 🧪 Hands-On Labs

### Lab 1: Structured Logging with Trace Correlation (Loki)
Generate log entries across info, warning, and error levels:
```bash
bash scripts/labs/lab1-trigger.sh
```
*In Grafana:* Open **Explore** → select **Loki** → query `{service_name="api-gateway"}`. Notice how log entries contain structured attributes and correlated `trace_id`s that link directly to Tempo traces.

### Lab 2: Distributed Tracing & Asynchronous Context Propagation (Tempo)
Generate successful orders, out-of-stock errors, and synthetic faults:
```bash
bash scripts/labs/lab2-trigger.sh
```
*In Grafana:* Open **Explore** → select **Tempo** → Search by service `api-gateway` or `order-service`. View the complete waterfall span graph:
`api-gateway` ➔ `order-service` ➔ `inventory-service` (HTTP) ➔ `postgres` (SQL) ➔ `kafka` (Produce) ➔ `fulfillment-service` (Async Consumer).

### Lab 3: Business & Operational Metrics (Prometheus & Grafana)
Send a sequence of orders with various quantities:
```bash
bash scripts/labs/lab3-trigger.sh
```
*In Grafana:* Open **Dashboards** → **Order & Fulfillment Overview**. Observe:
- `orders.created.total` (Counter)
- `orders.rejected.total` (Counter)
- `inventory.stock_level` (Gauge)
- `fulfillment.in_flight` (UpDownCounter)
- `fulfillment.duration` (Histogram p95)

### Lab 4: Alerting & Fault Simulation
```bash
bash scripts/labs/lab4-trigger.sh
```
Triggers a flood of error orders to test error-rate thresholds and alert conditions.

---

## 🛑 Tear Down
To stop and clean up all containers and volumes:
```bash
docker compose down -v
```
