<?php

declare(strict_types=1);

/**
 * EVENT RELAY — Lee del outbox y publica a RabbitMQ.
 *
 * Corre como daemon. Lee eventos pendientes de la tabla outbox
 * y los publica al broker. Si RabbitMQ está caído, los eventos
 * se quedan en el outbox hasta que vuelva.
 *
 * Uso:
 *   docker compose exec app php bin/event-relay_old.php
 */

require_once __DIR__ . '/../vendor/autoload.php';

use Sacha\VendorlessEventBus\Adapter\RabbitMQ\RabbitMQConnection;
use Sacha\VendorlessEventBus\Adapter\RabbitMQ\RabbitMQPublisher;
use Sacha\VendorlessEventBus\Middleware\LogginMiddleware;
use Sacha\VendorlessEventBus\Middleware\RetryMiddleware;
use Sacha\VendorlessEventBus\Store\PdoEventStore;

echo "══════════════════════════════════════════════════════" . PHP_EOL;
echo "  EVENT RELAY — Outbox → RabbitMQ" . PHP_EOL;
echo "══════════════════════════════════════════════════════" . PHP_EOL;

// --- Setup ---
$rabbit = RabbitMQConnection::fromEnv();
$publisher = new RabbitMQPublisher($rabbit);
$publisher->addMiddleware(new RetryMiddleware(maxRetries: 3, baseDelayMs: 100));
$publisher->addMiddleware(new LogginMiddleware('relay'));

$store = PdoEventStore::fromEnv();

$running = true;

if (function_exists('pcntl_signal')) {
    pcntl_signal(SIGTERM, function () use (&$running) {
        echo "🛑 SIGTERM recibido, parando relay..." . PHP_EOL;
        $running = false;
    });
    pcntl_signal(SIGINT, function () use (&$running) {
        echo "🛑 SIGINT recibido, parando relay..." . PHP_EOL;
        $running = false;
    });
}

echo "🔄 Relay corriendo, polling outbox cada 500ms..." . PHP_EOL . PHP_EOL;

// --- Main loop ---
$totalPublished = 0;

while ($running) {
    if (function_exists('pcntl_signal_dispatch')) {
        pcntl_signal_dispatch();
    }

    try {
        $events = $store->pendingEvents(50);

        foreach ($events as $envelope) {
            try {
                $publisher->publish($envelope);
                $store->markAsPublished($envelope->eventId);
                $totalPublished++;
            } catch (\Throwable $e) {
                $store->markAsFailed($envelope->eventId, $e->getMessage());
                echo "⚠️  Error publicando {$envelope->eventId}: {$e->getMessage()}" . PHP_EOL;

                try {
                    $rabbit->reconnect();
                } catch (\Throwable) {
                    echo "⚠️  No se puede reconectar a RabbitMQ, reintentando..." . PHP_EOL;
                    sleep(5);
                }
            }
        }

        if (empty($events)) {
            usleep(500_000); // 500ms idle
        }

    } catch (\Throwable $e) {
        echo "⚠️  Error en relay: {$e->getMessage()}" . PHP_EOL;
        sleep(2);
    }
}

echo "🛑 Relay parado. Total eventos publicados: {$totalPublished}" . PHP_EOL;
$rabbit->disconnect();