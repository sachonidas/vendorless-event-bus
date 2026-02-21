<?php

namespace Sacha\VendorlessEventBus\Bus;

use Sacha\VendorlessEventBus\Event\DomainEvent;

interface Eventbus
{
    public function dispatch(DomainEvent $event): void;

    /**
     * @param callable(DomainEvent): void $listener
     */
    public function listen(string $eventType, callable $listener): void;
}