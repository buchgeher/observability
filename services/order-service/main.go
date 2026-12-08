package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/IBM/sarama"
	"github.com/XSAM/otelsql"
	"github.com/google/uuid"
	_ "github.com/lib/pq"
	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	otelloglobal "go.opentelemetry.io/otel/log/global"
	otelmetric "go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"
)

// Order represents a customer order.
type Order struct {
	ID        string    `json:"id"`
	Item      string    `json:"item"`
	Quantity  int       `json:"quantity"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
}

// kafkaHeaderCarrier adapts sarama ProducerMessage headers to OTel TextMapCarrier.
type kafkaHeaderCarrier struct {
	headers *[]sarama.RecordHeader
}

func (c kafkaHeaderCarrier) Get(key string) string {
	for _, h := range *c.headers {
		if string(h.Key) == key {
			return string(h.Value)
		}
	}
	return ""
}

func (c kafkaHeaderCarrier) Set(key string, value string) {
	*c.headers = append(*c.headers, sarama.RecordHeader{
		Key:   []byte(key),
		Value: []byte(value),
	})
}

func (c kafkaHeaderCarrier) Keys() []string {
	keys := make([]string, len(*c.headers))
	for i, h := range *c.headers {
		keys[i] = string(h.Key)
	}
	return keys
}

type createOrderRequest struct {
	Item     string `json:"item"`
	Quantity int    `json:"quantity"`
}

// checkInventory calls the inventory-service synchronously.
func checkInventory(ctx context.Context, httpClient *http.Client, inventoryURL, item string, quantity int) (bool, int, error) {
	body, err := json.Marshal(map[string]interface{}{
		"item":     item,
		"quantity": quantity,
	})
	if err != nil {
		return false, 0, fmt.Errorf("marshal inventory request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, inventoryURL+"/inventory/check", bytes.NewReader(body))
	if err != nil {
		return false, 0, fmt.Errorf("create inventory request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := httpClient.Do(req)
	if err != nil {
		return false, 0, fmt.Errorf("call inventory-service: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}()

	return resp.StatusCode < 400, resp.StatusCode, nil
}

// orderMetrics holds the business metric instruments for order creation.
type orderMetrics struct {
	ordersCreated  otelmetric.Int64Counter
	ordersRejected otelmetric.Int64Counter
	orderQuantity  otelmetric.Int64Histogram
}

func handleCreateOrder(w http.ResponseWriter, r *http.Request, db *sql.DB, producer sarama.SyncProducer, httpClient *http.Client, inventoryURL string, m orderMetrics) {
	var req createOrderRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, `{"error":"invalid request body"}`, http.StatusBadRequest)
		return
	}
	if req.Item == "" {
		http.Error(w, `{"error":"item is required"}`, http.StatusBadRequest)
		return
	}

	// Check inventory synchronously before creating the order.
	available, statusCode, err := checkInventory(r.Context(), httpClient, inventoryURL, req.Item, req.Quantity)
	if err != nil {
		slog.WarnContext(r.Context(), "inventory-service unreachable, proceeding without stock check", "error", err)
	} else if statusCode == http.StatusConflict {
		slog.InfoContext(r.Context(), "order rejected: out of stock", "item", req.Item, "quantity", req.Quantity)
		// Mark span as error so SLO tracking counts this as a bad event.
		trace.SpanFromContext(r.Context()).SetStatus(codes.Error, "out of stock")
		// Counter: track rejected orders by reason — helps identify stock planning issues.
		m.ordersRejected.Add(r.Context(), 1, otelmetric.WithAttributes(
			attribute.String("reason", "out_of_stock"),
			attribute.String("order.item", req.Item),
		))
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusConflict)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": "out of stock"})
		return
	} else if !available {
		slog.WarnContext(r.Context(), "inventory-service returned unexpected status, proceeding", "status_code", statusCode)
	}

	order := Order{
		ID:        uuid.NewString(),
		Item:      req.Item,
		Quantity:  req.Quantity,
		Status:    "created",
		CreatedAt: time.Now().UTC(),
	}

	// INSERT into PostgreSQL — otelsql automatically creates a child span with
	// db.system=postgresql, db.operation=INSERT, db.statement=<the query>.
	_, err = db.ExecContext(r.Context(),
		`INSERT INTO orders (id, item, quantity, status, created_at)
		 VALUES ($1, $2, $3, $4, $5)`,
		order.ID, order.Item, order.Quantity, order.Status, order.CreatedAt,
	)
	if err != nil {
		slog.ErrorContext(r.Context(), "failed to insert order", "error", err, "order_id", order.ID)
		http.Error(w, `{"error":"internal error"}`, http.StatusInternalServerError)
		return
	}

	orderJSON, err := json.Marshal(order)
	if err != nil {
		slog.ErrorContext(r.Context(), "failed to marshal order", "error", err)
		http.Error(w, `{"error":"internal error"}`, http.StatusInternalServerError)
		return
	}

	msg := &sarama.ProducerMessage{
		Topic: "orders.created",
		Key:   sarama.StringEncoder(order.ID),
		Value: sarama.ByteEncoder(orderJSON),
	}

	// Producer span: makes the Kafka publish visible as an explicit span in Dash0.
	publishCtx, publishSpan := otel.Tracer("order-service").Start(r.Context(), "orders.created publish",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.destination.name", "orders.created"),
			attribute.String("messaging.operation", "publish"),
			attribute.String("order.id", order.ID),
			attribute.String("order.item", order.Item),
			attribute.Int("order.quantity", order.Quantity),
		),
	)

	otel.GetTextMapPropagator().Inject(publishCtx, kafkaHeaderCarrier{headers: &msg.Headers})

	if _, _, err := producer.SendMessage(msg); err != nil {
		publishSpan.RecordError(err)
		publishSpan.SetStatus(codes.Error, err.Error())
		slog.ErrorContext(publishCtx, "failed to publish order to Kafka", "error", err, "order_id", order.ID)
	} else {
		slog.InfoContext(publishCtx, "order published to Kafka", "order_id", order.ID, "topic", "orders.created")
	}
	publishSpan.End()

	// Counter: every successful order, by item — answers "what's being ordered most?"
	m.ordersCreated.Add(r.Context(), 1, otelmetric.WithAttributes(
		attribute.String("order.item", order.Item),
	))
	// Histogram: distribution of quantities — reveals if customers order 1 or 100 at a time.
	m.orderQuantity.Record(r.Context(), int64(order.Quantity), otelmetric.WithAttributes(
		attribute.String("order.item", order.Item),
	))

	slog.InfoContext(r.Context(), "order created", "order_id", order.ID, "item", order.Item, "quantity", order.Quantity)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"id":     order.ID,
		"status": order.Status,
	})
}

func handleGetOrder(w http.ResponseWriter, r *http.Request, db *sql.DB, id string) {
	var order Order
	// SELECT from PostgreSQL — otelsql creates a child span with db.statement=SELECT ...
	err := db.QueryRowContext(r.Context(),
		`SELECT id, item, quantity, status, created_at FROM orders WHERE id = $1`, id,
	).Scan(&order.ID, &order.Item, &order.Quantity, &order.Status, &order.CreatedAt)

	if err == sql.ErrNoRows {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": "order not found"})
		return
	}
	if err != nil {
		slog.ErrorContext(r.Context(), "failed to query order", "error", err, "order_id", id)
		http.Error(w, `{"error":"internal error"}`, http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(order)
}

func initDB(ctx context.Context) (*sql.DB, error) {
	dsn := os.Getenv("DB_DSN")
	if dsn == "" {
		dsn = "postgres://orders:orders@postgres:5432/orders?sslmode=disable"
	}

	// otelsql.Open wraps database/sql — every query automatically gets an OTel span.
	db, err := otelsql.Open("postgres", dsn,
		otelsql.WithAttributes(
			semconv.DBSystemPostgreSQL,
			semconv.ServerAddress("postgres"),
			semconv.ServerPort(5432),
			attribute.String("db.name", "orders"),
			attribute.String("peer.service", "postgres"),
		),
		otelsql.WithSpanOptions(otelsql.SpanOptions{
			Ping:           true,
			DisableErrSkip: true,
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("open db: %w", err)
	}

	db.SetMaxOpenConns(10)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(5 * time.Minute)

	// Retry connecting — Postgres pod may not be ready immediately.
	for i := range 10 {
		if err := db.PingContext(ctx); err == nil {
			break
		} else if i == 9 {
			return nil, fmt.Errorf("postgres not ready after 10 attempts: %w", err)
		}
		slog.Info("waiting for postgres...", "attempt", i+1)
		time.Sleep(2 * time.Second)
	}

	_, err = db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS orders (
			id         TEXT PRIMARY KEY,
			item       TEXT NOT NULL,
			quantity   INTEGER NOT NULL,
			status     TEXT NOT NULL,
			created_at TIMESTAMPTZ NOT NULL
		)
	`)
	if err != nil {
		return nil, fmt.Errorf("create table: %w", err)
	}

	return db, nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	shutdown, err := initOTel(ctx)
	if err != nil {
		slog.Error("failed to initialize OTel", "error", err)
		os.Exit(1)
	}
	defer func() {
		if err := shutdown(context.Background()); err != nil {
			slog.Error("failed to shutdown OTel", "error", err)
		}
	}()

	db, err := initDB(ctx)
	if err != nil {
		slog.Error("failed to initialize database", "error", err)
		os.Exit(1)
	}
	defer db.Close()

	inventoryURL := os.Getenv("INVENTORY_SERVICE_URL")
	if inventoryURL == "" {
		inventoryURL = "http://inventory-service:8082"
	}

	httpClient := &http.Client{
		Transport: otelhttp.NewTransport(http.DefaultTransport),
		Timeout:   5 * time.Second,
	}

	kafkaBrokers := os.Getenv("KAFKA_BROKERS")
	if kafkaBrokers == "" {
		kafkaBrokers = "kafka:9092"
	}
	brokers := strings.Split(kafkaBrokers, ",")

	kafkaConfig := sarama.NewConfig()
	kafkaConfig.Version = sarama.V2_8_0_0
	kafkaConfig.Producer.Return.Successes = true
	kafkaConfig.Producer.RequiredAcks = sarama.WaitForAll

	producer, err := sarama.NewSyncProducer(brokers, kafkaConfig)
	if err != nil {
		slog.Error("failed to create Kafka producer", "error", err)
		os.Exit(1)
	}
	defer func() {
		if err := producer.Close(); err != nil {
			slog.Error("failed to close Kafka producer", "error", err)
		}
	}()

	meter := otel.Meter("order-service")
	ordersCreated, _ := meter.Int64Counter("orders.created.total",
		otelmetric.WithDescription("Total number of orders successfully created"),
		otelmetric.WithUnit("{order}"),
	)
	ordersRejected, _ := meter.Int64Counter("orders.rejected.total",
		otelmetric.WithDescription("Total number of orders rejected (e.g. out of stock)"),
		otelmetric.WithUnit("{order}"),
	)
	orderQuantity, _ := meter.Int64Histogram("order.quantity",
		otelmetric.WithDescription("Distribution of quantities per order — reveals ordering patterns"),
		otelmetric.WithUnit("{item}"),
		otelmetric.WithExplicitBucketBoundaries(1, 2, 5, 10, 25, 50, 100),
	)
	metrics := orderMetrics{
		ordersCreated:  ordersCreated,
		ordersRejected: ordersRejected,
		orderQuantity:  orderQuantity,
	}

	handler := otelhttp.NewHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/orders" && r.Method == http.MethodPost:
			handleCreateOrder(w, r, db, producer, httpClient, inventoryURL, metrics)

		case strings.HasPrefix(r.URL.Path, "/orders/") && r.Method == http.MethodGet:
			id := strings.TrimPrefix(r.URL.Path, "/orders/")
			handleGetOrder(w, r, db, id)

		default:
			http.NotFound(w, r)
		}
	}), "order-service")

	srv := &http.Server{
		Addr:    ":8081",
		Handler: handler,
	}

	go func() {
		slog.Info("order-service starting", "addr", ":8081")
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("server error", "error", err)
			stop()
		}
	}()

	<-ctx.Done()
	slog.Info("shutting down order-service")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		slog.Error("server shutdown error", "error", err)
	}
}

func initOTel(ctx context.Context) (func(context.Context) error, error) {
	endpoint := os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
	if endpoint == "" {
		endpoint = "localhost:4317"
	}
	if !strings.HasPrefix(endpoint, "http://") && !strings.HasPrefix(endpoint, "https://") {
		endpoint = "https://" + endpoint
	}

	headers := parseHeaders(os.Getenv("OTEL_EXPORTER_OTLP_HEADERS"))
	insecure := strings.HasPrefix(endpoint, "http://")
	host := strings.TrimPrefix(strings.TrimPrefix(endpoint, "https://"), "http://")

	serviceName := os.Getenv("OTEL_SERVICE_NAME")
	if serviceName == "" {
		serviceName = "unknown-service"
	}

	res, err := resource.New(ctx,
		resource.WithFromEnv(),
		resource.WithAttributes(semconv.ServiceNameKey.String(serviceName)),
	)
	if err != nil {
		return nil, err
	}

	traceOpts := []otlptracehttp.Option{
		otlptracehttp.WithEndpoint(host),
		otlptracehttp.WithHeaders(headers),
	}
	if insecure {
		traceOpts = append(traceOpts, otlptracehttp.WithInsecure())
	}
	traceExporter, err := otlptracehttp.New(ctx, traceOpts...)
	if err != nil {
		return nil, err
	}
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(traceExporter),
		sdktrace.WithResource(res),
	)
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	logOpts := []otlploghttp.Option{
		otlploghttp.WithEndpoint(host),
		otlploghttp.WithHeaders(headers),
	}
	if insecure {
		logOpts = append(logOpts, otlploghttp.WithInsecure())
	}
	logExporter, err := otlploghttp.New(ctx, logOpts...)
	if err != nil {
		return nil, err
	}
	lp := sdklog.NewLoggerProvider(
		sdklog.WithProcessor(sdklog.NewBatchProcessor(logExporter)),
		sdklog.WithResource(res),
	)
	otelloglobal.SetLoggerProvider(lp)
	slog.SetDefault(slog.New(otelslog.NewHandler(serviceName)))

	// Metric exporter — same endpoint/headers as traces and logs.
	metricOpts := []otlpmetrichttp.Option{
		otlpmetrichttp.WithEndpoint(host),
		otlpmetrichttp.WithHeaders(headers),
	}
	if insecure {
		metricOpts = append(metricOpts, otlpmetrichttp.WithInsecure())
	}
	metricExporter, err := otlpmetrichttp.New(ctx, metricOpts...)
	if err != nil {
		return nil, err
	}
	mp := sdkmetric.NewMeterProvider(
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metricExporter)),
		sdkmetric.WithResource(res),
	)
	otel.SetMeterProvider(mp)

	return func(ctx context.Context) error {
		if err := tp.Shutdown(ctx); err != nil {
			return err
		}
		if err := mp.Shutdown(ctx); err != nil {
			return err
		}
		return lp.Shutdown(ctx)
	}, nil
}

func parseHeaders(s string) map[string]string {
	headers := make(map[string]string)
	if s == "" {
		return headers
	}
	for _, pair := range strings.Split(s, ",") {
		parts := strings.SplitN(pair, "=", 2)
		if len(parts) == 2 {
			headers[strings.TrimSpace(parts[0])] = strings.TrimSpace(parts[1])
		}
	}
	return headers
}
