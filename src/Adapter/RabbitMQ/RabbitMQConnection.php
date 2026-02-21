<?php

namespace Sacha\VendorlessEventBus\Adapter\RabbitMQ;

use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Channel\AMQPChannel;

final class RabbitMQConnection
{
    private ?AMQPStreamConnection $connection = null;
    private ?AMQPChannel $channel = null;

    public function __construct(
        private readonly string $host,
        private readonly int $port,
        private readonly string $user,
        private readonly string $password,
        private readonly string $vhost = '/',
        private readonly array $options = [],
    ) {}

    public function channel(): AMQPChannel
    {
        if ($this->channel === null || !$this->channel->is_open()) {
            $this->connection = new AMQPStreamConnection(
                $this->host,
                $this->port,
                $this->user,
                $this->password,
                $this->vhost,
                // Heartbeat, timeout, etc.
                ...($this->options),
            );
            $this->channel = $this->connection->channel();
        }

        return $this->channel;
    }

    public function disconnect(): void
    {
        $this->channel?->close();
        $this->connection?->close();
        $this->channel = null;
        $this->connection = null;
    }

    public function reconnect(): void
{
    $this->disconnect();
    $this->channel(); // Fuerza reconexión
}

public function isConnected(): bool
{
    return $this->connection !== null && $this->connection->isConnected();
}

public static function fromEnv(): self
{
    return new self(
        host: getenv('RABBITMQ_HOST') ?: 'localhost',
        port: (int) (getenv('RABBITMQ_PORT') ?: 5672),
        user: getenv('RABBITMQ_USER') ?: 'guest',
        password: getenv('RABBITMQ_PASS') ?: 'guest',
    );
}

    public function __destruct()
    {
        $this->disconnect();
    }
}
