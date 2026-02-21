<?php

declare(strict_types=1);

namespace Sacha\VendorlessEventBus\Workflow;

/**
 * Representa una ejecución concreta de un workflow.
 * Ej: el pedido ORD-abc123 pasando por el workflow 'order-processing'.
 */
final class WorkflowInstance
{
    public function __construct(
        public readonly string $id,
        public readonly string $workflowName,
        public string $status,        // running, completed, failed, paused, cancelled
        public ?string $currentStep,
        public WorkflowContext $context,
        public ?string $errorMessage,
        public readonly \DateTimeImmutable $startedAt,
        public ?\DateTimeImmutable $completedAt,
    ) {}

    public static function start(string $workflowName, string $firstStep, array $params = []): self
    {
        return new self(
            id: self::generateId(),
            workflowName: $workflowName,
            status: 'running',
            currentStep: $firstStep,
            context: new WorkflowContext($params),
            errorMessage: null,
            startedAt: new \DateTimeImmutable(),
            completedAt: null,
        );
    }

    public function markCompleted(): void
    {
        $this->status = 'completed';
        $this->currentStep = null;
        $this->completedAt = new \DateTimeImmutable();
    }

    public function markFailed(string $error): void
    {
        $this->status = 'failed';
        $this->errorMessage = $error;
        $this->completedAt = new \DateTimeImmutable();
    }

    public function markPaused(): void
    {
        $this->status = 'paused';
    }

    public function markWaiting(string $stepName): void
    {
        $this->status = 'running';
        $this->currentStep = $stepName;
    }

    public function advanceTo(string $nextStep): void
    {
        $this->currentStep = $nextStep;
    }

    public function isRunning(): bool
    {
        return $this->status === 'running';
    }

    public function isFinished(): bool
    {
        return in_array($this->status, ['completed', 'failed', 'cancelled']);
    }

    private static function generateId(): string
    {
        $data = random_bytes(16);
        $data[6] = chr(ord($data[6]) & 0x0f | 0x40);
        $data[8] = chr(ord($data[8]) & 0x3f | 0x80);
        return vsprintf('%s%s-%s-%s-%s-%s%s%s', str_split(bin2hex($data), 4));
    }
}