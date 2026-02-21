<?php

declare(strict_types=1);

namespace Sacha\VendorlessEventBus\Middleware;

use Sacha\VendorlessEventBus\Event\EventEnvelope;

/**
 * Middleware que reintenta la publicación si falla.
 * 
 * Usa backoff exponencial: 100ms, 200ms, 400ms...
 * Si agota los reintentos, lanza la última excepción.
 */
final class RetryMiddleware implements MiddlewareInterface
{
    public function __construct(
        private readonly int $maxRetries = 3,
        private readonly int $baseDelayMs = 100,
    ) {}

    public function handle(EventEnvelope $envelope, callable $next): void
    {
        $lastException = null;

        for ($attempt = 0; $attempt <= $this->maxRetries; $attempt++) {
            try {
                $next($envelope);
                return; // Éxito, salimos
            } catch (\Throwable $e) {
                $lastException = $e;

                if ($attempt < $this->maxRetries) {
                    $delayMs = $this->baseDelayMs * (2 ** $attempt);
                    usleep($delayMs * 1000);
                }
            }
        }

        throw $lastException;
    }
}