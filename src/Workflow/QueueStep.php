<?php

declare(strict_types=1);

namespace Sacha\VendorlessEventBus\Workflow;

/**
 * Paso asíncrono: se encola en RabbitMQ para ser procesado por un worker.
 * El workflow queda en estado "waiting" hasta que el worker reporta el resultado.
 *
 * Uso:
 *   QueueStep::create('generate-invoice')
 *       ->queue('invoice-generation')
 *       ->handler(fn ($context) => $this->generateInvoice($context))
 *       ->onOk('send-confirmation')
 *       ->onNok('notify-error')
 *       ->retryPolicy(RetryPolicy::fixed(2, 5000))
 *       ->timeout(30000)  // 30 segundos
 */
final class QueueStep extends Step
{
    protected string $type = 'queue_step';
    private string $queueName = 'default';
    private int $timeoutMs = 60000; // 1 minuto por defecto

    public function queue(string $queueName): self
    {
        $this->queueName = $queueName;
        return $this;
    }

    public function timeout(int $timeoutMs): self
    {
        $this->timeoutMs = $timeoutMs;
        return $this;
    }

    public function getQueueName(): string
    {
        return $this->queueName;
    }

    public function getTimeoutMs(): int
    {
        return $this->timeoutMs;
    }

    public function toArray(): array
    {
        return array_merge(parent::toArray(), [
            'queue_name' => $this->queueName,
            'timeout_ms' => $this->timeoutMs,
        ]);
    }
}