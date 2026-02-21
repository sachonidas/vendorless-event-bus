<?php

namespace Sacha\VendorlessEventBus\Adapter\RabbitMQ;

use Sacha\VendorlessEventBus\Bus\EventPublisher;
use Sacha\VendorlessEventBus\Event\EventEnvelope;
use Sacha\VendorlessEventBus\Middleware\MiddlewareInterface;
use PhpAmqpLib\Message\AMQPMessage;

final class RabbitMQPublisher implements EventPublisher
{
    private readonly string $exchange;
    /** @var MiddlewareInterface[] */
    private array $middlewares = [];

    public function __construct(
        private readonly RabbitMQConnection $connection,
        string $exchange = 'domain.events',
    ) {
        $this->exchange = $exchange;
        $this->ensureExchange();
    }

    public function addMiddleware(MiddlewareInterface $middleware): void
    {
        $this->middlewares[] = $middleware;
    }

    public function publish(EventEnvelope $envelope, string $routingKey = ''): void
    {
        $key = $routingKey ?: $envelope->eventType;

        // Ejecutar middleware pipeline
        $publish = function (EventEnvelope $env) use ($key): void {
            $this->doPublish($env, $key);
        };

        $pipeline = array_reduce(
            array_reverse($this->middlewares),
            fn (callable $next, MiddlewareInterface $mw) => fn (EventEnvelope $env) => $mw->handle($env, $next),
            $publish,
        );

        $pipeline($envelope);
    }

    private function doPublish(EventEnvelope $envelope, string $routingKey): void
    {
        $message = new AMQPMessage($envelope->toJson(), [
            'content_type' => 'application/json',
            'delivery_mode' => AMQPMessage::DELIVERY_MODE_PERSISTENT,
            'message_id' => $envelope->eventId,
            'timestamp' => time(),
            'type' => $envelope->eventType,
            'app_id' => $envelope->source,
        ]);

        $this->connection->channel()->basic_publish(
            $message,
            $this->exchange,
            $routingKey,
        );
    }

    private function ensureExchange(): void
    {
        $this->connection->channel()->exchange_declare(
            $this->exchange,
            'topic',
            false,  // passive
            true,   // durable
            false,  // auto_delete
        );
    }
}
