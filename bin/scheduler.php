<?php

declare(strict_types=1);

/**
 * SCHEDULER — Punto de entrada único.
 *
 * Arranca relay + workers en Fibers dentro de un solo proceso PHP.
 * Escribe estado en process_status, lee comandos de process_control,
 * y registra eventos en event_log.
 *
 * Uso:
 *   php bin/scheduler.php
 */

require_once __DIR__ . '/../vendor/autoload.php';

use Sacha\VendorlessEventBus\Adapter\RabbitMQ\RabbitMQConnection;
use Sacha\VendorlessEventBus\Adapter\RabbitMQ\RabbitMQPublisher;
use Sacha\VendorlessEventBus\Event\EventEnvelope;
use Sacha\VendorlessEventBus\Middleware\LogginMiddleware;
use Sacha\VendorlessEventBus\Middleware\RetryMiddleware;
use Sacha\VendorlessEventBus\Process\ProcessManager;
use Sacha\VendorlessEventBus\Process\ProcessRepository;
use Sacha\VendorlessEventBus\Store\PdoEventStore;

echo "══════════════════════════════════════════════════════" . PHP_EOL;
echo "  SCHEDULER — Relay + Workers con Fibers" . PHP_EOL;
echo "══════════════════════════════════════════════════════" . PHP_EOL . PHP_EOL;

$manager = new ProcessManager();
$repository = ProcessRepository::fromEnv();
$manager->setRepository($repository);

// ─── TAREA 1: Relay (outbox → RabbitMQ) ───
$manager->addTask('relay', function (callable $suspend, ProcessManager $manager) {
    $rabbit = RabbitMQConnection::fromEnv();
    $publisher = new RabbitMQPublisher($rabbit);
    $publisher->addMiddleware(new RetryMiddleware(maxRetries: 3));
    $publisher->addMiddleware(new LogginMiddleware('relay'));
    $store = PdoEventStore::fromEnv();
    $repo = $manager->getRepository();

    while (!$manager->shouldStop('relay')) {
        $events = $store->pendingEvents(50);

        foreach ($events as $envelope) {
            if ($manager->shouldStop('relay')) break;

            try {
                $publisher->publish($envelope);
                $store->markAsPublished($envelope->eventId);
                $manager->incrementEvents('relay');

                // Registrar en event_log
                $repo?->logEvent(
                    $envelope->eventId,
                    $envelope->eventType,
                    'published',
                    'relay',
                    $envelope->source,
                    json_encode(array_slice($envelope->payload, 0, 3)),
                );
            } catch (\Throwable $e) {
                $store->markAsFailed($envelope->eventId, $e->getMessage());
                $manager->incrementErrors('relay');
            }

            $suspend();
        }

        $suspend();
    }
});

// ─── TAREA 2: Worker de billing ───
$manager->addTask('billing-worker', function (callable $suspend, ProcessManager $manager) {
    $rabbit = RabbitMQConnection::fromEnv();
    $channel = $rabbit->channel();
    $repo = $manager->getRepository();

    $exchange = 'domain.events';
    $queue = 'billing_worker_queue';

    $channel->exchange_declare($exchange, 'topic', false, true, false);
    $channel->queue_declare($queue, false, true, false, false);
    $channel->queue_bind($queue, $exchange, 'order.#');
    $channel->basic_qos(0, 10, false);

    $channel->basic_consume($queue, '', false, false, false, false,
        function ($msg) use ($manager, $repo) {
            $envelope = EventEnvelope::fromJson($msg->body);
            $timestamp = (new \DateTimeImmutable())->format('H:i:s.v');
            echo "[{$timestamp}] [billing] 📨 {$envelope->eventType} — Order: {$envelope->payload['order_id']} Total: {$envelope->payload['total']}€" . PHP_EOL;

            $manager->incrementEvents('billing-worker');

            $repo?->logEvent(
                $envelope->eventId,
                $envelope->eventType,
                'consumed',
                'billing-worker',
                $envelope->source,
                json_encode(array_slice($envelope->payload, 0, 3)),
            );

            $msg->ack();
        }
    );

    while (!$manager->shouldStop('billing-worker')) {
        try {
            $channel->wait(null, true); // non-blocking
        } catch (\PhpAmqpLib\Exception\AMQPTimeoutException) {
            // Normal, no hay mensajes
        }
        $suspend();
    }

    $channel->close();
});

// ─── TAREA 3: Worker de notificaciones ───
$manager->addTask('notification-worker', function (callable $suspend, ProcessManager $manager) {
    $rabbit = RabbitMQConnection::fromEnv();
    $channel = $rabbit->channel();
    $repo = $manager->getRepository();

    $exchange = 'domain.events';
    $queue = 'notification_worker_queue';

    $channel->exchange_declare($exchange, 'topic', false, true, false);
    $channel->queue_declare($queue, false, true, false, false);
    $channel->queue_bind($queue, $exchange, 'order.#');
    $channel->queue_bind($queue, $exchange, 'user.#');
    $channel->basic_qos(0, 10, false);

    $channel->basic_consume($queue, '', false, false, false, false,
        function ($msg) use ($manager, $repo) {
            $envelope = EventEnvelope::fromJson($msg->body);
            $timestamp = (new \DateTimeImmutable())->format('H:i:s.v');
            $email = $envelope->payload['customer_email'] ?? 'N/A';
            echo "[{$timestamp}] [notification] 📧 {$envelope->eventType} — {$email}" . PHP_EOL;
            $manager->incrementEvents('notification-worker');

            $repo?->logEvent(
                $envelope->eventId,
                $envelope->eventType,
                'consumed',
                'notification-worker',
                $envelope->source,
                json_encode(array_slice($envelope->payload, 0, 3)),
            );

            $msg->ack();
        }
    );

    while (!$manager->shouldStop('notification-worker')) {
        try {
            $channel->wait(null, true);
        } catch (\PhpAmqpLib\Exception\AMQPTimeoutException) {
            // Normal
        }
        $suspend();
    }

    $channel->close();
});

// ─── TAREA 4: Health check periódico ───
$manager->addTask('health-check', function (callable $suspend, ProcessManager $manager) {
    $interval = 30;
    $lastCheck = 0;

    while (!$manager->shouldStop('health-check')) {
        $now = time();

        if ($now - $lastCheck >= $interval) {
            $timestamp = (new \DateTimeImmutable())->format('H:i:s');
            $memory = round(memory_get_usage(true) / 1024 / 1024, 1);
            $status = $manager->status();

            $running = count(array_filter($status, fn($s) => $s['status'] === 'running'));
            $totalEvents = array_sum(array_column($status, 'eventsCount'));

            echo "[{$timestamp}] [health] ✅ Memory: {$memory}MB | Procesos: {$running} | Eventos: {$totalEvents}" . PHP_EOL;
            $lastCheck = $now;
        }

        $suspend();
    }
});

// ─── Ejecutar todo ───
$manager->run();