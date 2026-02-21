<?php

declare(strict_types=1);

namespace Sacha\VendorlessEventBus\Middleware;

use Sacha\VendorlessEventBus\Event\EventEnvelope;

final class LogginMiddleware implements MiddlewareInterface
{
    public function __construct(private readonly string $prefix = '') {}

    public function handle(EventEnvelope $envelope, callable $next): void
    {
        $this->log("📤 Publishing [{$envelope->eventType}] id={$envelope->eventId} from={$envelope->source}");
        $next($envelope);
        $this->log("✅ Published  [{$envelope->eventType}] id={$envelope->eventId}");
    }

    private function log(string $message): void
    {
        $timestamp = (new \DateTimeImmutable())->format('H:i:s.v');
        $prefix = $this->prefix ? "[{$this->prefix}] " : '';
        echo "[{$timestamp}] {$prefix}{$message}" . PHP_EOL;
    }
}