<?php

declare(strict_types=1);

namespace Sacha\VendorlessEventBus\Store;

use PDO;
use Sacha\VendorlessEventBus\Event\EventEnvelope;
final class PdoEventStore implements EventStorageInterface
{
    public function __construct(
        private readonly PDO $pdo,
    ) {
        $this->pdo->setAttribute(PDO::ATTR_ERRMODE, PDO::ERRMODE_EXCEPTION);
    }

    public function append(EventEnvelope $envelope): void
    {
        $stmt = $this->pdo->prepare(
            'INSERT INTO event_outbox (event_id, event_type, routing_key, payload, source, status, created_at)
             VALUES (:event_id, :event_type, :routing_key, :payload, :source, :status, :created_at)'
        );

        $stmt->execute([
            'event_id' => $envelope->eventId,
            'event_type' => $envelope->eventType,
            'routing_key' => $envelope->eventType,
            'payload' => $envelope->toJson(),
            'source' => $envelope->source,
            'status' => 'pending',
            'created_at' => (new \DateTimeImmutable())->format('Y-m-d H:i:s'),
        ]);
    }

    /** @return EventEnvelope[] */
    public function pendingEvents(int $limit = 100): array
    {
        // SQL Server usa TOP en lugar de LIMIT
        $stmt = $this->pdo->prepare(
            "SELECT TOP ({$limit}) payload FROM event_outbox
             WHERE status = :status AND attempts < :max_attempts
             ORDER BY created_at ASC"
        );

        $stmt->bindValue('status', 'pending');
        $stmt->bindValue('max_attempts', 5, PDO::PARAM_INT);
        $stmt->execute();

        return array_map(
            fn (array $row) => EventEnvelope::fromJson($row['payload']),
            $stmt->fetchAll(PDO::FETCH_ASSOC),
        );
    }

    public function markAsPublished(string $eventId): void
    {
        $stmt = $this->pdo->prepare(
            'UPDATE event_outbox
             SET status = :status, published_at = :published_at
             WHERE event_id = :event_id'
        );

        $stmt->execute([
            'status' => 'published',
            'published_at' => (new \DateTimeImmutable())->format('Y-m-d H:i:s'),
            'event_id' => $eventId,
        ]);
    }

    public function markAsFailed(string $eventId, string $reason): void
    {
        $stmt = $this->pdo->prepare(
            'UPDATE event_outbox
             SET attempts = attempts + 1, last_error = :reason
             WHERE event_id = :event_id'
        );

        $stmt->execute([
            'reason' => $reason,
            'event_id' => $eventId,
        ]);
    }

    /**
     * Helper: create PDO from environment (SQL Server).
     */
    public static function fromEnv(): self
    {
        $dsn = sprintf(
            'sqlsrv:Server=%s,%s;Database=%s;TrustServerCertificate=yes',
            getenv('DB_HOST') ?: 'localhost',
            getenv('DB_PORT') ?: '1433',
            getenv('DB_NAME') ?: 'event_bus',
        );

        $pdo = new PDO(
            $dsn,
            getenv('DB_USER') ?: 'sa',
            getenv('DB_PASS') ?: '',
        );

        return new self($pdo);
    }
}