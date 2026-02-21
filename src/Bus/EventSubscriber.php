<?php

namespace Sacha\VendorlessEventBus\Bus;

use Sacha\VendorlessEventBus\Event\EventEnvelope;

interface EventSubscriber
{
    /**
     * @param string[] $routingKeys Patterns como 'order.#', 'user.created'
     * @param callable(EventEnvelope): void $handler
     */
    public function subscribe(array $routingKeys, callable $handler): void;

    /**
     * Empieza a consumir mensajes (blocking loop)
     */
    public function consume(): void;

    public function stop(): void;
}