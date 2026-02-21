<?php

namespace Sacha\VendorlessEventBus\Middleware;

use Sacha\VendorlessEventBus\Event\EventEnvelope;

interface MiddlewareInterface
{
    public function handle(EventEnvelope $envelope, callable $next): void;
}
