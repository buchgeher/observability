<?php

namespace App\Providers;

use Illuminate\Support\ServiceProvider;
use OpenTelemetry\API\Globals;
use OpenTelemetry\Contrib\Otlp\OtlpHttpTransportFactory;
use OpenTelemetry\Contrib\Otlp\SpanExporter;
use OpenTelemetry\Contrib\Otlp\MetricExporter;
use OpenTelemetry\SDK\Sdk;
use OpenTelemetry\SDK\Trace\SpanProcessor\SimpleSpanProcessor;
use OpenTelemetry\SDK\Trace\TracerProvider;
use OpenTelemetry\SDK\Metrics\MeterProvider;
use OpenTelemetry\SDK\Metrics\MetricReader\ExportingReader;
use OpenTelemetry\SDK\Common\Attribute\Attributes;
use OpenTelemetry\SDK\Resource\ResourceInfo;
use OpenTelemetry\SDK\Resource\ResourceInfoFactory;
use OpenTelemetry\SemConv\ResourceAttributes;

class OpenTelemetryServiceProvider extends ServiceProvider
{
    public function register(): void
    {
        $endpoint  = env('OTEL_EXPORTER_OTLP_ENDPOINT', '');
        $headers   = $this->parseHeaders(env('OTEL_EXPORTER_OTLP_HEADERS', ''));
        $service   = env('OTEL_SERVICE_NAME', 'inventory-service');

        if (empty($endpoint)) {
            return;
        }

        $resource = ResourceInfoFactory::defaultResource()->merge(
            ResourceInfo::create(Attributes::create([
                ResourceAttributes::SERVICE_NAME => $service,
            ]))
        );

        $transport = (new OtlpHttpTransportFactory())->create(
            $endpoint . '/v1/traces',
            'application/json',
            $headers,
        );

        $tracerProvider = new TracerProvider(
            new SimpleSpanProcessor(new SpanExporter($transport)),
            null,
            $resource,
        );

        $metricTransport = (new OtlpHttpTransportFactory())->create(
            $endpoint . '/v1/metrics',
            'application/json',
            $headers,
        );

        $meterProvider = MeterProvider::builder()
            ->setResource($resource)
            ->addReader(new ExportingReader(new MetricExporter($metricTransport)))
            ->build();

        Sdk::builder()
            ->setTracerProvider($tracerProvider)
            ->setMeterProvider($meterProvider)
            ->buildAndRegisterGlobal();

        // PHP has no background timer like Go's PeriodicReader.
        // terminating() is called by $kernel->terminate() after each request.
        // register_shutdown_function is a fallback for process exit.
        $this->app->terminating(function () use ($meterProvider) {
            $meterProvider->forceFlush();
        });
        register_shutdown_function(function () use ($meterProvider) {
            $meterProvider->forceFlush();
            $meterProvider->shutdown();
        });
    }

    private function parseHeaders(string $raw): array
    {
        $headers = [];
        foreach (explode(',', $raw) as $pair) {
            $parts = explode('=', trim($pair), 2);
            if (count($parts) === 2) {
                $headers[trim($parts[0])] = trim($parts[1]);
            }
        }
        return $headers;
    }
}
