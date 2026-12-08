package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math/rand"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/IBM/sarama"
	"go.opentelemetry.io/contrib/bridges/otelslog"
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

// Order mirrors the struct from order-service for deserialization.
type Order struct {
	ID        string    `json:"id"`
	Item      string    `json:"item"`
	Quantity  int       `json:"quantity"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
}

// kafkaHeaderCarrier adapts sarama RecordHeader slices to OTel TextMapCarrier.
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

// fulfillmentHandler implements sarama.ConsumerGroupHandler.
type fulfillmentHandler struct {
	tracer    trace.Tracer
	processed otelmetric.Int64Counter    // total orders processed (by result)
	duration  otelmetric.Float64Histogram // fulfillment processing time
	inFlight  otelmetric.Int64UpDownCounter // orders currently being processed
}

func (h *fulfillmentHandler) Setup(_ sarama.ConsumerGroupSession) error   { return nil }
func (h *fulfillmentHandler) Cleanup(_ sarama.ConsumerGroupSession) error { return nil }

func (h *fulfillmentHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() {
		h.processMessage(session.Context(), msg)
		session.MarkMessage(msg, "")
	}
	return nil
}

func (h *fulfillmentHandler) processMessage(ctx context.Context, msg *sarama.ConsumerMessage) {
	// ConsumerMessage.Headers is []*sarama.RecordHeader; convert to value slice for carrier.
	headers := make([]sarama.RecordHeader, 0, len(msg.Headers))
	for _, rh := range msg.Headers {
		if rh != nil {
			headers = append(headers, *rh)
		}
	}

	// Extract OTel trace context from Kafka message headers.
	ctx = otel.GetTextMapPropagator().Extract(ctx, kafkaHeaderCarrier{headers: &headers})

	// UpDownCounter: increment while processing, decrement when done.
	// Shows concurrent fulfillment load — goes up and down as orders arrive and finish.
	h.inFlight.Add(ctx, 1)
	defer h.inFlight.Add(ctx, -1)

	start := time.Now()

	// Consumer span — messaging attributes allow Dash0 to classify the operation type.
	ctx, span := h.tracer.Start(ctx, "orders.created process",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.destination.name", "orders.created"),
			attribute.String("messaging.operation", "process"),
		),
	)
	defer span.End()

	// Deserialize the order payload.
	var order Order
	if err := json.Unmarshal(msg.Value, &order); err != nil {
		slog.Error("failed to parse order message", "error", err)
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to parse order")
		h.processed.Add(ctx, 1, otelmetric.WithAttributes(attribute.String("result", "parse_error")))
		return
	}

	// Add semantic span attributes.
	span.SetAttributes(
		attribute.String("order.id", order.ID),
		attribute.String("order.item", order.Item),
		attribute.Int("order.quantity", order.Quantity),
	)

	// Simulate variable processing time (3000–5000 ms) — long enough to make
	// the fulfillment.in_flight UpDownCounter spike visible in Dash0.
	delay := time.Duration(3000+rand.Intn(2000)) * time.Millisecond
	time.Sleep(delay)

	// Histogram: record how long fulfillment actually took.
	// Lets you compute p50/p95/p99 — critical for SLA tracking.
	h.duration.Record(ctx, float64(time.Since(start).Milliseconds()),
		otelmetric.WithAttributes(attribute.String("order.item", order.Item)),
	)

	// 20% chance of fulfillment failure.
	if rand.Float64() < 0.2 {
		err := errors.New("fulfillment failed: payment declined")
		span.SetStatus(codes.Error, err.Error())
		span.RecordError(err)
		// Counter: failed fulfillments — track failure rate by reason.
		h.processed.Add(ctx, 1, otelmetric.WithAttributes(
			attribute.String("result", "failed"),
			attribute.String("reason", "payment_declined"),
			attribute.String("order.item", order.Item),
		))
		slog.Error("order fulfillment failed",
			"order_id", order.ID,
			"item", order.Item,
			"reason", "payment declined",
		)
		return
	}

	// Counter: successful fulfillments — the key business success metric.
	h.processed.Add(ctx, 1, otelmetric.WithAttributes(
		attribute.String("result", "success"),
		attribute.String("order.item", order.Item),
	))
	slog.Info("order fulfilled",
		"order_id", order.ID,
		"item", order.Item,
		"quantity", order.Quantity,
		"processing_ms", delay.Milliseconds(),
	)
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

	kafkaBrokers := os.Getenv("KAFKA_BROKERS")
	if kafkaBrokers == "" {
		kafkaBrokers = "kafka:9092"
	}
	brokers := strings.Split(kafkaBrokers, ",")

	kafkaConfig := sarama.NewConfig()
	kafkaConfig.Version = sarama.V2_8_0_0
	kafkaConfig.Consumer.Offsets.Initial = sarama.OffsetNewest
	kafkaConfig.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{sarama.BalanceStrategyRoundRobin}

	consumerGroup, err := sarama.NewConsumerGroup(brokers, "fulfillment", kafkaConfig)
	if err != nil {
		slog.Error("failed to create Kafka consumer group", "error", err)
		os.Exit(1)
	}
	defer func() {
		if err := consumerGroup.Close(); err != nil {
			slog.Error("failed to close consumer group", "error", err)
		}
	}()

	// Log consumer group errors in the background.
	go func() {
		for err := range consumerGroup.Errors() {
			slog.Error("consumer group error", "error", err)
		}
	}()

	tracer := otel.Tracer("fulfillment-service")
	meter  := otel.Meter("fulfillment-service")

	processed, _ := meter.Int64Counter("fulfillment.processed.total",
		otelmetric.WithDescription("Total orders processed, by result (success/failed)"),
		otelmetric.WithUnit("{order}"),
	)
	duration, _ := meter.Float64Histogram("fulfillment.duration",
		otelmetric.WithDescription("Time to process a fulfillment order end-to-end"),
		otelmetric.WithUnit("ms"),
		otelmetric.WithExplicitBucketBoundaries(500, 1000, 1500, 2000, 2500, 3000, 3500, 4000, 5000),
	)
	inFlight, _ := meter.Int64UpDownCounter("fulfillment.in_flight",
		otelmetric.WithDescription("Number of orders currently being fulfilled"),
		otelmetric.WithUnit("{order}"),
	)

	handler := &fulfillmentHandler{
		tracer:    tracer,
		processed: processed,
		duration:  duration,
		inFlight:  inFlight,
	}

	slog.Info("fulfillment-service starting", "topic", "orders.created", "group", "fulfillment")

	for {
		if err := consumerGroup.Consume(ctx, []string{"orders.created"}, handler); err != nil {
			if errors.Is(err, context.Canceled) {
				break
			}
			slog.Error("consume error", "error", err)
		}
		if ctx.Err() != nil {
			break
		}
	}

	slog.Info("fulfillment-service shut down")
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

	// Trace exporter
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

	// Log exporter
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

	// Metric exporter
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
