FROM php:8.2-cli AS builder

RUN apt-get update && apt-get install -y \
    git curl zip unzip \
    && rm -rf /var/lib/apt/lists/* \
    && curl -sS https://getcomposer.org/installer | php -- --install-dir=/usr/local/bin --filename=composer

WORKDIR /app
COPY composer.json ./
RUN composer install --no-dev --optimize-autoloader --no-scripts --no-interaction --no-security-blocking

COPY . .
RUN php artisan config:cache 2>/dev/null || true

FROM php:8.2-cli

RUN apt-get update && apt-get install -y \
    libzip-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY --from=builder /app .
COPY --from=builder /usr/local/bin/composer /usr/local/bin/composer

EXPOSE 8082

ENV APP_ENV=production
ENV APP_DEBUG=false
ENV OTEL_PHP_AUTOLOAD_ENABLED=true
ENV OTEL_SERVICE_NAME=inventory-service
ENV OTEL_EXPORTER_OTLP_PROTOCOL=http/json

CMD ["php", "artisan", "serve", "--host=0.0.0.0", "--port=8082"]
