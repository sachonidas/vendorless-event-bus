<?php

namespace Sacha\VendorlessEventBus\Bus;

use Sacha\VendorlessEventBus\Event\EventEnvelope;

interface EventPublisher
{
    /**
     * @param string $routingKey e.g. 'order.completed'
     */
    public function publish(EventEnvelope $envelope, string $routingKey = ''): void;
}
