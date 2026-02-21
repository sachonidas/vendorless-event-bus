<?php

namespace Sacha\VendorlessEventBus\Store;

use Sacha\VendorlessEventBus\Event\EventEnvelope;

interface EventStorageInterface
{
    public function append(EventEnvelope $envelope): void;

    /** @return EventEnvelope[] */
    public function pendingEvents(int $limit = 100): array;

    public function markAsPublished(string $eventId): void;

    public function markAsFailed(string $eventId, string $reason): void;
}
