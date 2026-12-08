package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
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
)

//go:embed openapi/apigw.yaml
var openapiApigw []byte

//go:embed openapi/orders.yaml
var openapiOrders []byte

//go:embed openapi/inventory.yaml
var openapiInventory []byte

const swaggerUIHTML = `<!DOCTYPE html>
<html>
<head>
  <title>OTel Training — API Docs</title>
  <meta charset="utf-8"/>
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <link rel="stylesheet" type="text/css" href="https://unpkg.com/swagger-ui-dist@5/swagger-ui.css" >
</head>
<body>
<div id="swagger-ui"></div>
<script src="https://unpkg.com/swagger-ui-dist@5/swagger-ui-bundle.js"> </script>
<script src="https://unpkg.com/swagger-ui-dist@5/swagger-ui-standalone-preset.js"> </script>
<script>
window.onload = function() {
  SwaggerUIBundle({
    urls: [
      { url: "/docs/openapi-apigw.yaml",      name: "API Gateway (public)" },
      { url: "/docs/openapi-orders.yaml",     name: "Order Service (internal)" },
      { url: "/docs/openapi-inventory.yaml",  name: "Inventory Service (internal)" }
    ],
    "urls.primaryName": "API Gateway (public)",
    dom_id: '#swagger-ui',
    presets: [SwaggerUIBundle.presets.apis, SwaggerUIStandalonePreset],
    layout: "StandaloneLayout",
    oauth2RedirectUrl: "http://localhost:8080/docs/oauth2-redirect.html",
    persistAuthorization: true,
    initOAuth: {
      clientId: "training-app",
      clientSecret: "training-secret",
      scopes: "openid profile email",
      usePkceWithAuthorizationCodeGrant: true
    }
  })
}
</script>
</body>
</html>
`

const oauth2RedirectHTML = `<!doctype html>
<html lang="en-US">
<body onload="run()">
</body>
</html>
<script>
    'use strict';

    function run () {
        var oauth2 = window.opener.swaggerUIRedirectOauth2;
        var sentState = oauth2.state;
        var redirectUrl = oauth2.redirectUrl;
        var isValid, qp, arr;

        if (/code|token|error/.test(window.location.hash)) {
            qp = window.location.hash.substring(1).replace('?', '&');
        } else {
            qp = location.search.substring(1);
        }

        arr = qp.split("&");
        arr.forEach(function (v,i,_arr) { _arr[i] = '"' + v.replace('=', '":"') + '"';});
        qp = qp ? JSON.parse('{' + arr.join() + '}',
                function (key, value) {
                    return key ? decodeURIComponent(value) : value;
                }
        ) : {};

        isValid = qp.state === sentState;

        if ((
          oauth2.auth.schema.get("flow") === "accessCode" ||
          oauth2.auth.schema.get("flow") === "authorizationCode" ||
          oauth2.auth.schema.get("flow") === "authorization_code"
        ) && !oauth2.auth.code) {
            if (!isValid) {
                oauth2.errCb({
                    authId: oauth2.auth.name,
                    source: "auth",
                    level: "warning",
                    message: "Authorization may be unsafe, passed state was changed in server. The passed state wasn't returned from server."
                });
            }

            if (qp.code) {
                delete oauth2.state;
                oauth2.auth.code = qp.code;
                oauth2.callback({auth: oauth2.auth, redirectUrl: redirectUrl});
            } else {
                let oauthErrorMsg;
                if (qp.error) {
                    oauthErrorMsg = "["+qp.error+"]: " +
                        (qp.error_description ? qp.error_description+ ". " : "no accessCode received from the server. ") +
                        (qp.error_uri ? "More info: "+qp.error_uri : "");
                } else {
                    oauthErrorMsg = "Failed to receive an accessCode from the server";
                }
                oauth2.errCb({
                    authId: oauth2.auth.name,
                    source: "auth",
                    level: "error",
                    message: oauthErrorMsg
                });
            }
        } else {
            oauth2.callback({auth: oauth2.auth, token: qp, isValid: isValid, redirectUrl: redirectUrl});
        }
        window.close();
    }
</script>
`

var (
	burnMu     sync.Mutex
	burnCancel context.CancelFunc
)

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

	orderServiceURL := os.Getenv("ORDER_SERVICE_URL")
	if orderServiceURL == "" {
		orderServiceURL = "http://order-service:8081"
	}

	inventoryServiceURL := os.Getenv("INVENTORY_SERVICE_URL")
	if inventoryServiceURL == "" {
		inventoryServiceURL = "http://inventory-service:8082"
	}

	meter := otel.Meter("api-gateway")
	// Counter: total requests per route — shows which endpoints are being called.
	requestsTotal, _ := meter.Int64Counter("gateway.requests.total",
		otelmetric.WithDescription("Total HTTP requests handled by the gateway, by route"),
		otelmetric.WithUnit("{request}"),
	)
	// Counter: upstream errors — when a downstream service returns 4xx/5xx.
	upstreamErrors, _ := meter.Int64Counter("gateway.upstream_errors.total",
		otelmetric.WithDescription("Total upstream errors forwarded from downstream services"),
		otelmetric.WithUnit("{error}"),
	)

	transport := otelhttp.NewTransport(http.DefaultTransport)
	client := &http.Client{Transport: transport}

	handler := otelhttp.NewHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/health":
			w.Header().Set("Content-Type", "application/json")
			if err := json.NewEncoder(w).Encode(map[string]string{"status": "ok", "service": "api-gateway"}); err != nil {
				slog.ErrorContext(r.Context(), "failed to encode health response", "error", err)
			}

		case r.URL.Path == "/docs" || r.URL.Path == "/docs/":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			if _, err := w.Write([]byte(swaggerUIHTML)); err != nil {
				slog.ErrorContext(r.Context(), "failed to write swagger UI response", "error", err)
			}

		case r.URL.Path == "/docs/openapi-apigw.yaml":
			w.Header().Set("Content-Type", "application/yaml")
			if _, err := w.Write(openapiApigw); err != nil {
				slog.ErrorContext(r.Context(), "failed to write openapi apigw response", "error", err)
			}

		case r.URL.Path == "/docs/openapi-orders.yaml":
			w.Header().Set("Content-Type", "application/yaml")
			if _, err := w.Write(openapiOrders); err != nil {
				slog.ErrorContext(r.Context(), "failed to write openapi orders response", "error", err)
			}

		case r.URL.Path == "/docs/openapi-inventory.yaml":
			w.Header().Set("Content-Type", "application/yaml")
			if _, err := w.Write(openapiInventory); err != nil {
				slog.ErrorContext(r.Context(), "failed to write openapi inventory response", "error", err)
			}

		case r.URL.Path == "/docs/oauth2-redirect.html":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			if _, err := w.Write([]byte(oauth2RedirectHTML)); err != nil {
				slog.ErrorContext(r.Context(), "failed to write oauth2 redirect response", "error", err)
			}

		// Lab endpoint: generates normal INFO log entries correlated with the current trace.
		case r.URL.Path == "/api/lab/logs" && r.Method == http.MethodGet:
			requestID := uuid.NewString()
			slog.InfoContext(r.Context(), "Lab request received",
				"request_id", requestID,
				"endpoint", "/api/lab/logs",
			)
			slog.InfoContext(r.Context(), "Fetching product catalog",
				"request_id", requestID,
				"catalog_version", "v2.3.1",
				"items_count", 42,
			)
			slog.InfoContext(r.Context(), "Applied pricing rules",
				"request_id", requestID,
				"discount_pct", 10,
				"promo_code", "TRAINING2024",
			)
			slog.InfoContext(r.Context(), "Inventory pre-check passed",
				"request_id", requestID,
				"warehouse", "EU-West",
				"stock_level", 128,
			)
			slog.InfoContext(r.Context(), "Lab request completed successfully",
				"request_id", requestID,
				"duration_ms", 12,
			)
			w.Header().Set("Content-Type", "application/json")
			if err := json.NewEncoder(w).Encode(map[string]string{
				"status":  "ok",
				"message": "5 INFO log entries created — find them in Dash0 Logs",
			}); err != nil {
				slog.ErrorContext(r.Context(), "failed to encode lab/logs response", "error", err)
			}

		// Lab endpoint: generates WARN and ERROR log entries correlated with the current trace.
		case r.URL.Path == "/api/lab/logs/noisy" && r.Method == http.MethodGet:
			requestID := uuid.NewString()
			slog.InfoContext(r.Context(), "Starting degraded-mode scenario",
				"request_id", requestID,
				"endpoint", "/api/lab/logs/noisy",
			)
			slog.WarnContext(r.Context(), "Response time approaching threshold",
				"request_id", requestID,
				"current_ms", 450,
				"threshold_ms", 400,
			)
			slog.WarnContext(r.Context(), "Retry attempt for downstream service",
				"request_id", requestID,
				"attempt", 1,
				"max_retries", 3,
				"service", "payment-gateway",
			)
			slog.ErrorContext(r.Context(), "Payment gateway returned unexpected status",
				"request_id", requestID,
				"status_code", 503,
				"gateway", "stripe",
				"error", "service unavailable",
			)
			slog.WarnContext(r.Context(), "Falling back to cached inventory data",
				"request_id", requestID,
				"cache_age_seconds", 120,
				"warehouse", "EU-West",
			)
			slog.ErrorContext(r.Context(), "Failed to send notification email",
				"request_id", requestID,
				"error", "connection timeout",
				"recipient", "ops@example.com",
				"smtp_host", "mail.internal",
			)
			slog.InfoContext(r.Context(), "Request completed with degraded functionality",
				"request_id", requestID,
				"fallbacks_used", 2,
				"duration_ms", 1843,
			)
			w.Header().Set("Content-Type", "application/json")
			if err := json.NewEncoder(w).Encode(map[string]string{
				"status":  "degraded",
				"message": "7 log entries created (2 ERROR, 2 WARN, 3 INFO) — filter by level in Grafana Loki",
			}); err != nil {
				slog.ErrorContext(r.Context(), "failed to encode lab/logs/noisy response", "error", err)
			}

		case r.URL.Path == "/api/orders/broken" && r.Method == http.MethodGet:
			requestsTotal.Add(r.Context(), 1, otelmetric.WithAttributes(
				attribute.String("http.route", "GET /api/orders/broken"),
			))
			slog.ErrorContext(r.Context(), "broken endpoint called — simulated internal error")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			if err := json.NewEncoder(w).Encode(map[string]string{"error": "something went wrong"}); err != nil {
				slog.ErrorContext(r.Context(), "failed to encode broken response", "error", err)
			}

		case r.URL.Path == "/api/orders" && r.Method == http.MethodPost:
			requestsTotal.Add(r.Context(), 1, otelmetric.WithAttributes(
				attribute.String("http.route", "POST /api/orders"),
			))
			req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, orderServiceURL+"/orders", r.Body)
			if err != nil {
				slog.ErrorContext(r.Context(), "failed to create upstream request", "error", err)
				http.Error(w, "internal error", http.StatusInternalServerError)
				return
			}
			req.Header.Set("Content-Type", "application/json")
			resp, err := client.Do(req)
			if err != nil {
				slog.ErrorContext(r.Context(), "failed to forward to order-service", "error", err)
				upstreamErrors.Add(r.Context(), 1, otelmetric.WithAttributes(
					attribute.String("http.route", "POST /api/orders"),
					attribute.String("upstream", "order-service"),
				))
				http.Error(w, "order service unavailable", http.StatusBadGateway)
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode >= 500 {
				upstreamErrors.Add(r.Context(), 1, otelmetric.WithAttributes(
					attribute.String("http.route", "POST /api/orders"),
					attribute.String("upstream", "order-service"),
					attribute.Int("http.status_code", resp.StatusCode),
				))
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(resp.StatusCode)
			if _, err := io.Copy(w, resp.Body); err != nil {
				slog.ErrorContext(r.Context(), "failed to copy response body", "error", err)
			}

		case strings.HasPrefix(r.URL.Path, "/api/inventory/") && strings.HasSuffix(r.URL.Path, "/stock") && r.Method == http.MethodPut:
			item := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/inventory/"), "/stock")
			req, err := http.NewRequestWithContext(r.Context(), http.MethodPut, inventoryServiceURL+"/inventory/"+item+"/stock", r.Body)
			if err != nil {
				slog.ErrorContext(r.Context(), "failed to create upstream request", "error", err)
				http.Error(w, "internal error", http.StatusInternalServerError)
				return
			}
			req.Header.Set("Content-Type", "application/json")
			resp, err := client.Do(req)
			if err != nil {
				slog.ErrorContext(r.Context(), "failed to forward to inventory-service", "error", err)
				http.Error(w, "inventory service unavailable", http.StatusBadGateway)
				return
			}
			defer resp.Body.Close()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(resp.StatusCode)
			if _, err := io.Copy(w, resp.Body); err != nil {
				slog.ErrorContext(r.Context(), "failed to copy response body", "error", err)
			}

		case strings.HasPrefix(r.URL.Path, "/api/inventory/") && strings.HasSuffix(r.URL.Path, "/restock") && r.Method == http.MethodPost:
			item := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/inventory/"), "/restock")
			req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, inventoryServiceURL+"/inventory/"+item+"/restock", r.Body)
			if err != nil {
				slog.ErrorContext(r.Context(), "failed to create upstream request", "error", err)
				http.Error(w, "internal error", http.StatusInternalServerError)
				return
			}
			req.Header.Set("Content-Type", "application/json")
			resp, err := client.Do(req)
			if err != nil {
				slog.ErrorContext(r.Context(), "failed to forward to inventory-service", "error", err)
				http.Error(w, "inventory service unavailable", http.StatusBadGateway)
				return
			}
			defer resp.Body.Close()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(resp.StatusCode)
			if _, err := io.Copy(w, resp.Body); err != nil {
				slog.ErrorContext(r.Context(), "failed to copy response body", "error", err)
			}

		case strings.HasPrefix(r.URL.Path, "/api/orders/") && r.Method == http.MethodGet:
			id := strings.TrimPrefix(r.URL.Path, "/api/orders/")
			req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, orderServiceURL+"/orders/"+id, nil)
			if err != nil {
				slog.ErrorContext(r.Context(), "failed to create upstream request", "error", err)
				http.Error(w, "internal error", http.StatusInternalServerError)
				return
			}
			resp, err := client.Do(req)
			if err != nil {
				slog.ErrorContext(r.Context(), "failed to forward to order-service", "error", err)
				http.Error(w, "order service unavailable", http.StatusBadGateway)
				return
			}
			defer resp.Body.Close()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(resp.StatusCode)
			if _, err := io.Copy(w, resp.Body); err != nil {
				slog.ErrorContext(r.Context(), "failed to copy response body", "error", err)
			}

		// Lab 6: start background SLO burn — mix of good and error orders.
		case r.URL.Path == "/api/lab/slo-burn" && r.Method == http.MethodPost:
			var params struct {
				DurationSeconds int     `json:"duration_seconds"`
				ErrorRatio      float64 `json:"error_ratio"`
			}
			params.DurationSeconds = 900
			params.ErrorRatio = 0.3
			_ = json.NewDecoder(r.Body).Decode(&params)
			if params.DurationSeconds <= 0 {
				params.DurationSeconds = 900
			}
			if params.ErrorRatio <= 0 || params.ErrorRatio >= 1 {
				params.ErrorRatio = 0.3
			}

			burnMu.Lock()
			if burnCancel != nil {
				burnCancel()
			}
			burnCtx, cancel := context.WithTimeout(context.Background(), time.Duration(params.DurationSeconds)*time.Second)
			burnCancel = cancel
			burnMu.Unlock()

			capturedErrorRatio := params.ErrorRatio
			go func() {
				defer cancel()
				// Reset Widget stock so good orders succeed throughout.
				stockBody := strings.NewReader(`{"quantity":50000}`)
				stockReq, err := http.NewRequestWithContext(burnCtx, http.MethodPut,
					inventoryServiceURL+"/inventory/Widget/stock", stockBody)
				if err == nil {
					stockReq.Header.Set("Content-Type", "application/json")
					resp, err := client.Do(stockReq)
					if err == nil {
						resp.Body.Close()
					}
				}

				rng := rand.New(rand.NewSource(time.Now().UnixNano()))
				ticker := time.NewTicker(time.Second)
				defer ticker.Stop()
				for {
					select {
					case <-burnCtx.Done():
						return
					case <-ticker.C:
						item := "Widget"
						if rng.Float64() < capturedErrorRatio {
							item = "Thingamajig"
						}
						body := strings.NewReader(fmt.Sprintf(`{"item":%q,"quantity":1}`, item))
						req, err := http.NewRequestWithContext(burnCtx, http.MethodPost,
							orderServiceURL+"/orders", body)
						if err != nil {
							continue
						}
						req.Header.Set("Content-Type", "application/json")
						resp, err := client.Do(req)
						if err != nil {
							continue
						}
						resp.Body.Close()
					}
				}
			}()

			w.Header().Set("Content-Type", "application/json")
			if err := json.NewEncoder(w).Encode(map[string]any{
				"status":           "started",
				"duration_seconds": params.DurationSeconds,
				"error_ratio":      params.ErrorRatio,
				"message":          fmt.Sprintf("Generating ~%.0f%% errors for %d seconds. Watch the SLO dashboard.", params.ErrorRatio*100, params.DurationSeconds),
			}); err != nil {
				slog.ErrorContext(r.Context(), "failed to encode slo-burn response", "error", err)
			}

		// Lab 6: stop a running SLO burn early.
		case r.URL.Path == "/api/lab/slo-burn" && r.Method == http.MethodDelete:
			burnMu.Lock()
			if burnCancel != nil {
				burnCancel()
				burnCancel = nil
			}
			burnMu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			if err := json.NewEncoder(w).Encode(map[string]string{"status": "stopped"}); err != nil {
				slog.ErrorContext(r.Context(), "failed to encode slo-burn stop response", "error", err)
			}

		default:
			http.NotFound(w, r)
		}
	}), "api-gateway")

	srv := &http.Server{
		Addr:    ":8080",
		Handler: handler,
	}

	go func() {
		slog.Info("api-gateway starting", "addr", ":8080")
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("server error", "error", err)
			stop()
		}
	}()

	<-ctx.Done()
	slog.Info("shutting down api-gateway")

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

	// Resource: reads OTEL_RESOURCE_ATTRIBUTES (e.g. service.namespace) from env automatically.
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

	// Log exporter — same endpoint and headers as traces.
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

	// Bridge slog → OTel: all slog.Info/Warn/Error calls now export to Dash0.
	// Using InfoContext/WarnContext/ErrorContext also attaches trace_id + span_id to the log record.
	slog.SetDefault(slog.New(otelslog.NewHandler(serviceName)))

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
