<?php

declare(strict_types=1);

namespace Sacha\VendorlessEventBus\Event;

interface EventSerializer
{
    public function serialize(EventEnvelope $envelope): string;

    public function deserialize(string $data): EventEnvelope;

    public function contentType(): string;
}
