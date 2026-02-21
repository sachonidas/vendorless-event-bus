<?php

declare(strict_types=1);

/**
 * Simula un proyecto que CONSUME eventos.
 * Se suscribe a order.# y reacciona cuando llega un evento.
 *
 * Uso:
 *   docker compose exec app php bin/worker.php
 */

require_once __DIR__ . '/../vendor/autoload.php';

use Sacha\VendorlessEventBus\Adapter\RabbitMQ\RabbitMQConnection;
use Sacha\VendorlessEventBus\Adapter\RabbitMQ\RabbitMQSubscriber;
use Sacha\VendorlessEventBus\Event\EventEnvelope;

$queueName = $argv[1] ?? 'demo_worker_queue';

echo "══════════════════════════════════════════════════════" . PHP_EOL;
echo "  WORKER — Esperando eventos..." . PHP_EOL;
echo "  Queue: {$queueName}" . PHP_EOL;
echo "  Listening: order.#" . PHP_EOL;
echo "══════════════════════════════════════════════════════" . PHP_EOL . PHP_EOL;

$rabbit = RabbitMQConnection::fromEnv();
$subscriber = new RabbitMQSubscriber($rabbit, $queueName);

$subscriber->subscribe(['order.#'], function (EventEnvelope $envelope) {
    $timestamp = (new DateTimeImmutable())->format('H:i:s.v');
    $payload = $envelope->payload;

    echo "[{$timestamp}] 📨 Recibido [{$envelope->eventType}] de {$envelope->source}" . PHP_EOL;
    echo "             Event ID: {$envelope->eventId}" . PHP_EOL;

    switch ($envelope->eventType) {
        case 'order.completed':
            echo "             📦 Order:    {$payload['order_id']}" . PHP_EOL;
            echo "             📧 Cliente:  {$payload['customer_email']}" . PHP_EOL;
            echo "             💰 Total:    {$payload['total']}€" . PHP_EOL;
            echo "             ✅ Procesado!" . PHP_EOL;
            break;

        default:
            echo "             ℹ️  Evento no manejado: {$envelope->eventType}" . PHP_EOL;
    }

    echo PHP_EOL;
});

echo "🔄 Consumiendo... (Ctrl+C para parar)" . PHP_EOL . PHP_EOL;
$subscriber->consume();