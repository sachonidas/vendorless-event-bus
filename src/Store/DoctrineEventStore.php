<?php

namespace Sacha\VendorlessEventBus\Store;

use Doctrine\DBAL\Connection;
use Sacha\VendorlessEventBus\Event\EventEnvelope;

final class DoctrineEventStore implements EventStoreInterface
{
    public function __construct(private readonly Connection $db) {}

    public function append(EventEnvelope $envelope): void
    {
        $this->db->insert('event_outbox', [
            'event_id' => $envelope->eventId,
            'event_type' => $envelope->eventType,
            'routing_key' => $envelope->eventType,
            'payload' => $envelope->toJson(),
            'status' => 'pending',
            'created_at' => (new \DateTimeImmutable())->format('Y-m-d H:i:s'),
            'attempts' => 0,
        ]);
    }

    public function pendingEvents(int $limit = 100): array
    {
        $rows = $this->db->fetchAllAssociative(
            'SELECT * FROM event_outbox 
             WHERE status = :status AND attempts < :maxAttempts
             ORDER BY created_at ASC 
             LIMIT :limit',
            ['status' => 'pending', 'maxAttempts' => 5, 'limit' => $limit],
        );

        return array_map(
            fn (array $row) => EventEnvelope::fromJson($row['payload']),
            $rows,
        );
    }

    public function markAsPublished(string $eventId): void
    {
        $this->db->update('event_outbox', [
            'status' => 'published',
            'published_at' => (new \DateTimeImmutable())->format('Y-m-d H:i:s'),
        ], ['event_id' => $eventId]);
    }

    public function markAsFailed(string $eventId, string $reason): void
    {
        $this->db->executeStatement(
            'UPDATE event_outbox SET status = :status, attempts = attempts + 1, 
             last_error = :reason WHERE event_id = :id',
            ['status' => 'pending', 'reason' => $reason, 'id' => $eventId],
        );
    }
}
