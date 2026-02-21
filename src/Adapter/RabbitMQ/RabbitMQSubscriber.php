<?php

namespace Sacha\VendorlessEventBus\Adapter\RabbitMQ;

use Sacha\VendorlessEventBus\Bus\EventSubscriber;
use Sacha\VendorlessEventBus\Event\EventEnvelope;

final class RabbitMQSubscriber implements EventSubscriber
{
    private bool $running = false;
    private readonly string $exchange;

    /** @var array{routingKeys: string[], handler: callable}[] */
    private array $subscriptions = [];

    public function __construct(
        private readonly RabbitMQConnection $connection,
        private readonly string             $queueName,    // único por proyecto
        string                              $exchange = 'domain.events',  //mismo exchange que el publisher
        private readonly bool               $deadLetterEnabled = true,
    )
    {
        $this->exchange = $exchange;
    }

    public function subscribe(array $routingKeys, callable $handler): void
    {
        $this->subscriptions[] = [
            'routingKeys' => $routingKeys,
            'handler' => $handler,
        ];
    }

    public function consume(): void
    {
        $channel = $this->connection->channel();
        $channel->exchange_declare($this->exchange, 'topic', false, true, false);

        // Dead letter exchange para mensajes que fallan
        $dlxArgs = [];
        if ($this->deadLetterEnabled) {
            $dlx = $this->exchange . '.dlx';
            $channel->exchange_declare($dlx, 'topic', false, true, false);
            $channel->queue_declare($this->queueName . '.failed', false, true, false, false);
            $channel->queue_bind($this->queueName . '.failed', $dlx, '#');
            $dlxArgs = [
                'x-dead-letter-exchange' => ['S', $dlx],
            ];
        }

        // Declarar la cola del proyecto
        $channel->queue_declare($this->queueName, false, true, false, false, false, $dlxArgs);

        // Bind para todas las routing keys de todas las suscripciones
        foreach ($this->subscriptions as $sub) {
            foreach ($sub['routingKeys'] as $key) {
                $channel->queue_bind($this->queueName, $this->exchange, $key);
            }
        }

        $channel->basic_qos(0, 10, false); // prefetch

        $channel->basic_consume(
            $this->queueName,
            '',
            false,
            false,  // no auto-ack
            false,
            false,
            function ($msg) {
                $this->handleMessage($msg);
            },
        );

        $this->running = true;

        // Registrar señales para cierre limpio
        if (function_exists('pcntl_signal')) {
            pcntl_signal(SIGTERM, fn() => $this->stop());
            pcntl_signal(SIGINT, fn() => $this->stop());
        }

        while ($this->running && $channel->is_consuming()) {
            try {
                $channel->wait(null, false, 1); // timeout de 1 segundo
            } catch (\PhpAmqpLib\Exception\AMQPTimeoutException) {
                // Timeout normal, comprobamos señales y seguimos
            }

            if (function_exists('pcntl_signal_dispatch')) {
                pcntl_signal_dispatch();
            }
        }

        $channel->close();
    }

    public function stop(): void
    {
        $this->running = false;
    }

    private function handleMessage($msg): void
    {
        try {
            $envelope = EventEnvelope::fromJson($msg->body);

            foreach ($this->subscriptions as $sub) {
                if ($this->matchesRoutingKeys($envelope->eventType, $sub['routingKeys'])) {
                    ($sub['handler'])($envelope);
                }
            }

            $msg->ack();
        } catch (\Throwable $e) {
            // nack con requeue=false → va a dead letter queue
            $msg->nack(false);
        }
    }

    private function matchesRoutingKeys(string $eventType, array $patterns): bool
    {
        foreach ($patterns as $pattern) {
            $regex = str_replace(['.', '#', '*'], ['\.', '.*', '[^.]+'], $pattern);
            if (preg_match('/^' . $regex . '$/', $eventType)) {
                return true;
            }
        }
        return false;
    }
}
