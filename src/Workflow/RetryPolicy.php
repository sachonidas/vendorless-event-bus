<?php

declare(strict_types=1);

namespace Sacha\VendorlessEventBus\Workflow;

/**
 * Política de reintentos configurable por paso.
 */
final class RetryPolicy
{
    private function __construct(
        public readonly int $maxRetries,
        public readonly int $baseDelayMs,
        public readonly string $strategy, // none, fixed, exponential
    ) {}

    public static function none(): self
    {
        return new self(0, 0, 'none');
    }

    public static function fixed(int $maxRetries, int $delayMs = 1000): self
    {
        return new self($maxRetries, $delayMs, 'fixed');
    }

    public static function exponential(int $maxRetries, int $baseDelayMs = 500): self
    {
        return new self($maxRetries, $baseDelayMs, 'exponential');
    }

    /**
     * Calcula el delay para un intento concreto.
     */
    public function delayForAttempt(int $attempt): int
    {
        return match ($this->strategy) {
            'none' => 0,
            'fixed' => $this->baseDelayMs,
            'exponential' => $this->baseDelayMs * (2 ** ($attempt - 1)),
            default => 0,
        };
    }

    public function shouldRetry(int $currentAttempt): bool
    {
        return $this->strategy !== 'none' && $currentAttempt < $this->maxRetries;
    }

    public function toArray(): array
    {
        return [
            'max_retries' => $this->maxRetries,
            'base_delay_ms' => $this->baseDelayMs,
            'strategy' => $this->strategy,
        ];
    }

    public static function fromArray(array $data): self
    {
        return new self(
            $data['max_retries'] ?? 0,
            $data['base_delay_ms'] ?? 0,
            $data['strategy'] ?? 'none',
        );
    }
}