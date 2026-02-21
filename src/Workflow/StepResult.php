<?php

declare(strict_types=1);

namespace Sacha\VendorlessEventBus\Workflow;

/**
 * Resultado de ejecutar un paso.
 * Indica si fue OK o NOK y lleva datos de salida.
 */
final class StepResult
{
    private function __construct(
        public readonly bool $ok,
        public readonly array $data,
        public readonly ?string $errorMessage,
    ) {}

    public static function ok(array $data = []): self
    {
        return new self(true, $data, null);
    }

    public static function nok(string $errorMessage, array $data = []): self
    {
        return new self(false, $data, $errorMessage);
    }

    public function isOk(): bool
    {
        return $this->ok;
    }

    public function isNok(): bool
    {
        return !$this->ok;
    }
}