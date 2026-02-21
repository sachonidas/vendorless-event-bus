<?php

declare(strict_types=1);

namespace Sacha\VendorlessEventBus\Adapter\InMemory;

use Sacha\VendorlessEventBus\Bus\EventSubscriber;
use Sacha\VendorlessEventBus\Event\EventEnvelope;

/**
 * Subscriber en memoria para tests.
 * 
 * En lugar de conectarse a un broker, permite simular
 * la recepción de eventos manualmente con dispatch().
 */
final class InMemorySubscriber implements EventSubscriber
{
    /** @var array{routingKeys: string[], handler: callable}[] */
    private array $subscriptions = [];

    /** @var EventEnvelope[] */
    private array $processed = [];

    public function subscribe(array $routingKeys, callable $handler): void
    {
        $this->subscriptions[] = [
            'routingKeys' => $routingKeys,
            'handler' => $handler,
        ];
    }

    public function consume(): void
    {
        // No-op en memoria: no hay loop bloqueante.
        // Usa dispatch() para simular la llegada de eventos.
    }

    public function stop(): void
    {
        // No-op
    }

    /**
     * Simula la llegada de un evento desde el broker.
     * Ejecuta todos los handlers suscritos que coincidan.
     */
    public function dispatch(EventEnvelope $envelope): void
    {
        foreach ($this->subscriptions as $sub) {
            if ($this->matchesRoutingKeys($envelope->eventType, $sub['routingKeys'])) {
                ($sub['handler'])($envelope);
            }
        }

        $this->processed[] = $envelope;
    }

    /** @return EventEnvelope[] */
    public function getProcessed(): array
    {
        return $this->processed;
    }

    public function count(): int
    {
        return count($this->processed);
    }

    public function reset(): void
    {
        $this->processed = [];
    }

    /** @return array{routingKeys: string[], handler: callable}[] */
    public function getSubscriptions(): array
    {
        return $this->subscriptions;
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