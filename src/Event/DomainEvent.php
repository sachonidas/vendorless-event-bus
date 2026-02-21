<?php

namespace Sacha\VendorlessEventBus\Event;

interface DomainEvent
{
    public function eventType(): string;
    public function occurredAt(): \DateTimeImmutable;
    public function payload(): array;
}