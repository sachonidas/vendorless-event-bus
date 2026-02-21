<?php

namespace Sacha\VendorlessEventBus\Event;

final class EventEnvelope
{
    private function __construct(
        public readonly string $eventId,
        public readonly string $eventType,
        public readonly int $version,
        public readonly string $source,
        public readonly string $occurredAt,
        public readonly ?string $correlationId,
        public readonly ?string $causationId,
        public readonly array $payload,
        public readonly array $metadata = [],
    ) {
    }

    public static function wrap(DomainEvent $event, string $source, ?string $correlationId = null): self
    {
        return new self(
            eventId: self::generateId(),
            eventType: $event->eventType(),
            version: 1,
            source: $source,
            occurredAt: $event->occurredAt()->format('c'),
            correlationId: $correlationId,
            causationId: null,
            payload: $event->payload(),
        );
    }

    public function toJson(): string
    {
        return json_encode([
            'event_id' => $this->eventId,
            'event_type' => $this->eventType,
            'version' => $this->version,
            'source' => $this->source,
            'occurred_at' => $this->occurredAt,
            'correlation_id' => $this->correlationId,
            'causation_id' => $this->causationId,
            'payload' => $this->payload,
            'metadata' => $this->metadata,
        ], JSON_THROW_ON_ERROR);
    }

    public static function fromJson(string $json): self
    {
        $data = json_decode($json, true, 512, JSON_THROW_ON_ERROR);

        return new self(
            eventId: $data['event_id'],
            eventType: $data['event_type'],
            version: $data['version'],
            source: $data['source'],
            occurredAt: $data['occurred_at'],
            correlationId: $data['correlation_id'] ?? null,
            causationId: $data['causation_id'] ?? null,
            payload: $data['payload'],
            metadata: $data['metadata'] ?? [],
        );
    }

    private static function generateId(): string
    {
        // UUID v4 sin dependencias externas
        $data = random_bytes(16);
        $data[6] = chr(ord($data[6]) & 0x0f | 0x40);
        $data[8] = chr(ord($data[8]) & 0x3f | 0x80);
        return vsprintf('%s%s-%s-%s-%s-%s%s%s', str_split(bin2hex($data), 4));
    }
}