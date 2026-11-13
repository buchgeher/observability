<?php
namespace App\Http\Controllers;

use Illuminate\Http\Request;
use Illuminate\Http\JsonResponse;
use Illuminate\Routing\Controller;
use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Trace\SpanContext;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\API\Trace\StatusCode;
use OpenTelemetry\API\Trace\TraceFlags;
use OpenTelemetry\Context\Context;
use OpenTelemetry\Contrib\Otlp\OtlpHttpTransportFactory;
use OpenTelemetry\Contrib\Otlp\MetricExporter;
use OpenTelemetry\SDK\Metrics\Data\Temporality;
use OpenTelemetry\Contrib\Otlp\SpanExporter;
use OpenTelemetry\SDK\Common\Attribute\Attributes;
use OpenTelemetry\SDK\Metrics\MeterProvider;
use OpenTelemetry\SDK\Metrics\MetricReader\ExportingReader;
use OpenTelemetry\SDK\Resource\ResourceInfo;
use OpenTelemetry\SDK\Resource\ResourceInfoFactory;
use OpenTelemetry\SDK\Trace\SpanProcessor\SimpleSpanProcessor;
use OpenTelemetry\SDK\Trace\TracerProvider;
use OpenTelemetry\SemConv\ResourceAttributes;
use OpenTelemetry\SemConv\TraceAttributes;

class InventoryController extends Controller
{
    // Stock is persisted to a file so it survives across PHP worker processes.
    // php artisan serve creates a new process per request, so in-memory state
    // would reset on every call — the file keeps the depletion visible over time.
    private const STOCK_FILE = '/tmp/inventory_stock.json';

    private static array $defaults = [
        'Widget'      => 200,
        'Gadget'      => 100,
        'Doohickey'   => 50,
        'Thingamajig' => 0,   // always out of stock — for training demos
    ];

    private static function loadStock(): array
    {
        if (is_readable(self::STOCK_FILE)) {
            $data = json_decode(file_get_contents(self::STOCK_FILE), true);
            if (is_array($data) && count($data) > 0) {
                return $data;
            }
        }
        return self::$defaults;
    }

    private static function saveStock(array $stock): void
    {
        file_put_contents(self::STOCK_FILE, json_encode($stock));
    }

    // Owned TracerProvider — same reason as MeterProvider: php artisan serve strips the env
    private static ?TracerProvider $tracerProvider = null;

    // Owned MeterProvider — avoids Globals/SDK initialization issues in php artisan serve
    private static ?MeterProvider $meterProvider = null;

    // php artisan serve spawns HTTP workers with a stripped env (only ~2 vars).
    // Fall back to reading from the parent process (/proc/1/environ) which has
    // the full k8s env, including secrets injected as env vars.
    private static function readEnv(string $key, string $default = ''): string
    {
        $val = getenv($key);
        if ($val !== false && $val !== '') {
            return $val;
        }
        static $parentEnv = null;
        if ($parentEnv === null) {
            $raw = @file_get_contents('/proc/1/environ') ?: '';
            $parentEnv = [];
            foreach (explode("\0", $raw) as $pair) {
                $parts = explode('=', $pair, 2);
                if (count($parts) === 2) {
                    $parentEnv[$parts[0]] = $parts[1];
                }
            }
        }
        return $parentEnv[$key] ?? $default;
    }

    private static function getMeterProvider(): MeterProvider
    {
        if (self::$meterProvider !== null) {
            return self::$meterProvider;
        }

        $endpoint = self::readEnv('OTEL_EXPORTER_OTLP_ENDPOINT');
        $headers  = [];
        foreach (explode(',', self::readEnv('OTEL_EXPORTER_OTLP_HEADERS')) as $pair) {
            $parts = explode('=', trim($pair), 2);
            if (count($parts) === 2) {
                $headers[trim($parts[0])] = trim($parts[1]);
            }
        }

        // Build resource attrs: start with SERVICE_NAME, then overlay OTEL_RESOURCE_ATTRIBUTES
        // (e.g. "service.namespace=georg"). Both are read via readEnv() so they come from
        // the parent process env even when the PHP worker has a stripped environment.
        $resourceAttrs = [
            ResourceAttributes::SERVICE_NAME => self::readEnv('OTEL_SERVICE_NAME', 'inventory-service'),
        ];
        foreach (explode(',', self::readEnv('OTEL_RESOURCE_ATTRIBUTES')) as $pair) {
            $parts = explode('=', trim($pair), 2);
            if (count($parts) === 2 && trim($parts[0]) !== '') {
                $resourceAttrs[trim($parts[0])] = trim($parts[1]);
            }
        }
        $resource = ResourceInfoFactory::defaultResource()->merge(
            ResourceInfo::create(Attributes::create($resourceAttrs))
        );

        $transport = (new OtlpHttpTransportFactory())->create(
            $endpoint . '/v1/metrics',
            'application/json',
            $headers,
        );

        self::$meterProvider = MeterProvider::builder()
            ->setResource($resource)
            ->addReader(new ExportingReader(new MetricExporter($transport, Temporality::CUMULATIVE)))
            ->build();

        return self::$meterProvider;
    }

    private static function getTracerProvider(): TracerProvider
    {
        if (self::$tracerProvider !== null) {
            return self::$tracerProvider;
        }

        $endpoint = self::readEnv('OTEL_EXPORTER_OTLP_ENDPOINT');
        $headers  = [];
        foreach (explode(',', self::readEnv('OTEL_EXPORTER_OTLP_HEADERS')) as $pair) {
            $parts = explode('=', trim($pair), 2);
            if (count($parts) === 2) {
                $headers[trim($parts[0])] = trim($parts[1]);
            }
        }

        $resourceAttrs = [
            ResourceAttributes::SERVICE_NAME => self::readEnv('OTEL_SERVICE_NAME', 'inventory-service'),
        ];
        foreach (explode(',', self::readEnv('OTEL_RESOURCE_ATTRIBUTES')) as $pair) {
            $parts = explode('=', trim($pair), 2);
            if (count($parts) === 2 && trim($parts[0]) !== '') {
                $resourceAttrs[trim($parts[0])] = trim($parts[1]);
            }
        }
        $resource = ResourceInfoFactory::defaultResource()->merge(
            ResourceInfo::create(Attributes::create($resourceAttrs))
        );

        $transport = (new OtlpHttpTransportFactory())->create(
            $endpoint . '/v1/traces',
            'application/json',
            $headers,
        );

        self::$tracerProvider = TracerProvider::builder()
            ->setResource($resource)
            ->addSpanProcessor(new SimpleSpanProcessor(new SpanExporter($transport)))
            ->build();

        return self::$tracerProvider;
    }

    // Parse the W3C traceparent header from the request and return a parent Context.
    // No extra package needed — we parse the header manually and build a remote SpanContext.
    private static function extractContext(Request $request): Context
    {
        $traceparent = $request->header('traceparent', '');
        if (!$traceparent) {
            return Context::getRoot();
        }
        $parts = explode('-', $traceparent);
        if (count($parts) !== 4) {
            return Context::getRoot();
        }
        [, $traceId, $spanId, $flagsHex] = $parts;
        $flags = (hexdec($flagsHex) & 1) ? TraceFlags::SAMPLED : TraceFlags::DEFAULT;
        $remoteContext = SpanContext::createFromRemoteParent($traceId, $spanId, $flags);
        return \OpenTelemetry\API\Trace\Span::wrap($remoteContext)->storeInContext(Context::getRoot());
    }

    public function check(Request $request): JsonResponse
    {
        $startTime = hrtime(true); // nanoseconds

        $tracer = self::getTracerProvider()->getTracer('inventory-service');
        $mp     = self::getMeterProvider();
        $meter  = $mp->getMeter('inventory-service');

        $parentContext = self::extractContext($request);
        $span  = $tracer->spanBuilder('inventory.check')
            ->setParent($parentContext)
            ->setSpanKind(SpanKind::KIND_SERVER)
            ->startSpan();
        $scope = $span->activate();

        $stock = self::loadStock();

        try {
            $item     = $request->input('item', 'Widget');
            $quantity = (int) $request->input('quantity', 1);

            // Normalize item name
            $baseItem = preg_replace('/-\d+$/', '', $item);
            $baseItem = array_key_exists($baseItem, $stock) ? $baseItem : 'Widget';

            $stockLevel = $stock[$baseItem];
            $available  = $stockLevel >= $quantity;

            $span->setAttribute('inventory.item', $baseItem);
            $span->setAttribute('inventory.requested_quantity', $quantity);
            $span->setAttribute('inventory.stock_level', $stockLevel);
            $span->setAttribute('inventory.available', $available);

            // -------------------------------------------------------------------------
            // Metric: Counter — total inventory checks (by item and outcome)
            // A Counter only ever goes up — perfect for "total events" tracking.
            // -------------------------------------------------------------------------
            $counter = $meter->createCounter(
                'inventory.checks.total',
                'checks',
                'Total number of inventory check requests',
            );
            $counter->add(1, ['item' => $baseItem, 'available' => $available ? 'true' : 'false']);

            // -------------------------------------------------------------------------
            // Metric: ObservableGauge — current stock level for every item
            // A Gauge can go up AND down. Reported via callback at flush time.
            // -------------------------------------------------------------------------
            $gauge     = $meter->createObservableGauge(
                'inventory.stock_level',
                'items',
                'Current stock level per item',
            );
            $stockCopy = $stock;
            $gauge->observe(static function ($observer) use ($stockCopy) {
                foreach ($stockCopy as $name => $level) {
                    $observer->observe($level, ['item' => $name]);
                }
            });

            if (!$available) {
                $span->setAttribute(TraceAttributes::HTTP_RESPONSE_STATUS_CODE, 409);
                $span->setStatus(StatusCode::STATUS_ERROR, 'out of stock');
                return response()->json([
                    'error'       => 'out of stock',
                    'stock_level' => $stockLevel,
                    'item'        => $baseItem,
                ], 409);
            }

            $stock[$baseItem] -= $quantity;
            self::saveStock($stock);

            return response()->json([
                'available'   => true,
                'stock_level' => $stockLevel,
                'item'        => $baseItem,
            ]);

        } finally {
            $span->end();
            $scope->detach();

            // -------------------------------------------------------------------------
            // Metric: Histogram — distribution of check durations
            // A Histogram records many values and lets you query p50/p95/p99 latency.
            // -------------------------------------------------------------------------
            $durationMs = (hrtime(true) - $startTime) / 1_000_000;
            $histogram  = $meter->createHistogram(
                'inventory.check.duration',
                'ms',
                'Duration of inventory check requests in milliseconds',
            );
            $histogram->record($durationMs);

            // PHP has no background export timer — flush synchronously at request end.
            $mp->forceFlush();
        }
    }

    public function restock(Request $request, string $item): JsonResponse
    {
        $quantity = (int) $request->input('quantity', 0);
        if ($quantity <= 0) {
            return response()->json(['error' => 'quantity must be a positive integer'], 400);
        }

        $tracer = self::getTracerProvider()->getTracer('inventory-service');
        $mp     = self::getMeterProvider();
        $meter  = $mp->getMeter('inventory-service');

        $span  = $tracer->spanBuilder('inventory.restock')
            ->setParent(self::extractContext($request))
            ->setSpanKind(SpanKind::KIND_SERVER)
            ->startSpan();
        $scope = $span->activate();

        $stock = self::loadStock();

        try {
            $baseItem = array_key_exists($item, $stock) ? $item : null;
            if ($baseItem === null) {
                return response()->json(['error' => 'unknown item'], 404);
            }

            $before = $stock[$baseItem];
            $stock[$baseItem] += $quantity;
            self::saveStock($stock);

            $span->setAttribute('inventory.item', $baseItem);
            $span->setAttribute('inventory.restock_quantity', $quantity);
            $span->setAttribute('inventory.stock_before', $before);
            $span->setAttribute('inventory.stock_after', $stock[$baseItem]);

            $counter = $meter->createCounter(
                'inventory.restock.total',
                'items',
                'Total units restocked per item',
            );
            $counter->add($quantity, ['item' => $baseItem]);

            $gauge = $meter->createObservableGauge(
                'inventory.stock_level',
                'items',
                'Current stock level per item',
            );
            $stockCopy = $stock;
            $gauge->observe(static function ($observer) use ($stockCopy) {
                foreach ($stockCopy as $name => $level) {
                    $observer->observe($level, ['item' => $name]);
                }
            });

            return response()->json([
                'item'        => $baseItem,
                'restocked'   => $quantity,
                'stock_before' => $before,
                'stock_after'  => $stock[$baseItem],
            ]);
        } finally {
            $span->end();
            $scope->detach();
            $mp->forceFlush();
        }
    }

    public function setStock(Request $request, string $item): JsonResponse
    {
        $quantity = $request->input('quantity');
        if (!is_numeric($quantity) || (int) $quantity < 0) {
            return response()->json(['error' => 'quantity must be a non-negative integer'], 400);
        }
        $quantity = (int) $quantity;

        $tracer = self::getTracerProvider()->getTracer('inventory-service');
        $mp     = self::getMeterProvider();
        $meter  = $mp->getMeter('inventory-service');

        $span  = $tracer->spanBuilder('inventory.set_stock')
            ->setParent(self::extractContext($request))
            ->setSpanKind(SpanKind::KIND_SERVER)
            ->startSpan();
        $scope = $span->activate();

        $stock = self::loadStock();

        try {
            $baseItem = array_key_exists($item, $stock) ? $item : null;
            if ($baseItem === null) {
                return response()->json(['error' => 'unknown item'], 404);
            }

            $before = $stock[$baseItem];
            $stock[$baseItem] = $quantity;
            self::saveStock($stock);

            $span->setAttribute('inventory.item', $baseItem);
            $span->setAttribute('inventory.stock_before', $before);
            $span->setAttribute('inventory.stock_after', $quantity);

            $gauge = $meter->createObservableGauge('inventory.stock_level', 'items', 'Current stock level per item');
            $stockCopy = $stock;
            $gauge->observe(static function ($observer) use ($stockCopy) {
                foreach ($stockCopy as $name => $level) {
                    $observer->observe($level, ['item' => $name]);
                }
            });

            return response()->json([
                'item'         => $baseItem,
                'stock_before' => $before,
                'stock_after'  => $quantity,
            ]);
        } finally {
            $span->end();
            $scope->detach();
            $mp->forceFlush();
        }
    }

    public function stockLevel(string $item): JsonResponse
    {
        $tracer = self::getTracerProvider()->getTracer('inventory-service');
        $mp     = self::getMeterProvider();
        $meter  = $mp->getMeter('inventory-service');

        $span  = $tracer->spanBuilder('inventory.stock_level')
            ->setParent(self::extractContext($request))
            ->setSpanKind(SpanKind::KIND_SERVER)
            ->startSpan();
        $scope = $span->activate();

        $stock = self::loadStock();

        try {
            $baseItem = array_key_exists($item, $stock) ? $item : 'Widget';
            $span->setAttribute('inventory.item', $baseItem);

            $counter = $meter->createCounter(
                'inventory.stock_level_queries.total',
                'queries',
                'Total number of stock level queries',
            );
            $counter->add(1, ['item' => $baseItem]);

            return response()->json([
                'item'        => $baseItem,
                'stock_level' => $stock[$baseItem],
            ]);
        } finally {
            $span->end();
            $scope->detach();
        }
    }
}
