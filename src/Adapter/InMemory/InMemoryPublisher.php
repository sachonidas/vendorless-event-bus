<?php

namespace Sacha\VendorlessEventBus\Adapter\InMemory;

use Sacha\VendorlessEventBus\Bus\EventPublisher;
use Sacha\VendorlessEventBus\Event\EventEnvelope;

final class InMemoryPublisher implements EventPublisher
{
    /** @var EventEnvelope[] */
    private array $published = [];

    public function publish(EventEnvelope $envelope, string $routingKey = ''): void
    {
        $this->published[] = $envelope;
    }

    /** @return EventEnvelope[] */
    public function getPublished(): array
    {
        return $this->published;
    }

    public function reset(): void
    {
        $this->published = [];
    }

    public function count(): int
    {
        return count($this->published);
    }

    public function last(): ?EventEnvelope
    {
        return $this->published[array_key_last($this->published)] ?? null;
    }
}
