<?php

declare(strict_types=1);

namespace Sacha\VendorlessEventBus\Workflow;

use Sacha\VendorlessEventBus\Bus\EventPublisher;
use Sacha\VendorlessEventBus\Event\EventEnvelope;
use Sacha\VendorlessEventBus\Event\DomainEvent;

/**
 * Motor de ejecución de workflows.
 *
 * Regla de estado final:
 * - Si TODOS los pasos fueron OK → completed
 * - Si ALGÚN paso fue NOK (aunque el workflow terminó) → failed
 */
final class WorkflowEngine
{
    public function __construct(
        private readonly WorkflowRegistry $registry,
        private readonly WorkflowRepository $repository,
        private readonly ?EventPublisher $publisher = null,
    ) {}

    public function start(string $workflowName, array $params = []): WorkflowInstance
    {
        $definition = $this->registry->get($workflowName);
        $instance = WorkflowInstance::start($workflowName, $definition->firstStep(), $params);
        $this->repository->saveInstance($instance);
        $this->log($instance, "Workflow started: {$workflowName} ({$instance->id})");
        return $instance;
    }

    /**
     * Ejecuta el paso actual y avanza.
     * Devuelve true si sigue activo, false si terminó.
     */
    public function tick(WorkflowInstance $instance): bool
    {
        if ($instance->isFinished()) {
            return false;
        }

        if ($instance->currentStep === null) {
            $this->finalizeInstance($instance);
            return false;
        }

        $definition = $this->registry->get($instance->workflowName);
        $steps = $this->indexSteps($definition->steps());
        $stepName = $instance->currentStep;

        if (!isset($steps[$stepName])) {
            $instance->markFailed("Step '{$stepName}' not found in definition");
            $this->repository->saveInstance($instance);
            return false;
        }

        $step = $steps[$stepName];

        if ($step instanceof WaitStep) {
            return $this->handleWaitStep($instance, $step);
        }

        if ($step instanceof QueueStep) {
            return $this->handleQueueStep($instance, $step);
        }

        return $this->handleStep($instance, $step);
    }

    public function runSync(string $workflowName, array $params = []): WorkflowInstance
    {
        $instance = $this->start($workflowName, $params);
        $maxIterations = 100;
        $iteration = 0;

        while ($this->tick($instance) && $iteration < $maxIterations) {
            $iteration++;
        }

        if ($iteration >= $maxIterations) {
            $instance->markFailed("Max iterations reached ({$maxIterations})");
            $this->repository->saveInstance($instance);
        }

        // Finalizar si terminó todos los pasos
        if ($instance->currentStep === null && $instance->status === 'running') {
            $this->finalizeInstance($instance);
        }

        return $instance;
    }
    public function retry(string $instanceId, ?string $fromStep = null): ?WorkflowInstance
    {
        $instance = $this->repository->getInstance($instanceId);
        if ($instance === null) return null;

        $stepName = $fromStep ?? $instance->currentStep;
        if ($stepName === null) return null;

        $this->repository->retryStep($instanceId, $stepName);
        $instance = $this->repository->getInstance($instanceId);
        $this->log($instance, "Retrying from step: {$stepName}");
        return $instance;
    }

    /**
     * @return WorkflowInstance[]
     */
    public function pendingInstances(int $limit = 20): array
    {
        $rows = $this->repository->listInstances(status: 'running', limit: $limit);
        return array_filter(array_map(
            fn ($row) => $this->repository->getInstance($row['id']),
            $rows,
        ));
    }

    // ── Finalización ─────────────────────────────

    /**
     * Determina el estado final: si algún paso fue NOK → failed.
     */
    private function finalizeInstance(WorkflowInstance $instance): void
    {
        $stepLogs = $this->repository->getStepLogs($instance->id);
        $hasNok = false;

        foreach ($stepLogs as $log) {
            if ($log['result'] === 'nok') {
                $hasNok = true;
                break;
            }
        }

        if ($hasNok) {
            $instance->markFailed('One or more steps resulted in NOK');
            $this->log($instance, "Workflow failed (NOK step detected)");
        } else {
            $instance->markCompleted();
            $this->log($instance, "Workflow completed successfully");
        }

        $this->repository->saveInstance($instance);
    }

    // ── Step handlers ─────────────────────────────

    private function handleStep(WorkflowInstance $instance, Step $step): bool
    {
        $retryPolicy = $step->getRetryPolicy();
        $maxAttempts = $retryPolicy->maxRetries + 1;

        for ($attempt = 1; $attempt <= $maxAttempts; $attempt++) {
            $logId = $this->repository->logStepStart(
                $instance->id,
                $step->getName(),
                $step->getType(),
                $attempt,
                $retryPolicy->maxRetries,
                json_encode($instance->context->all()),
            );

            try {
                $result = $step->execute($instance->context);

                if (!empty($result->data)) {
                    $instance->context->merge($result->data);
                }

                $nextStep = $step->nextStep($result);

                $this->repository->logStepComplete(
                    $logId,
                    $result->isOk() ? 'ok' : 'nok',
                    $nextStep,
                    json_encode($result->data),
                    $result->errorMessage,
                );

                $this->log($instance, sprintf(
                    "Step '%s' %s (attempt %d/%d)%s",
                    $step->getName(),
                    $result->isOk() ? 'OK' : 'NOK',
                    $attempt,
                    $maxAttempts,
                    $nextStep ? " → {$nextStep}" : " → END",
                ));

                // Si NOK y quedan reintentos, reintentar
                if ($result->isNok() && $retryPolicy->shouldRetry($attempt)) {
                    $this->repository->logStepRetrying($logId, $result->errorMessage ?? '');
                    $delayMs = $retryPolicy->delayForAttempt($attempt);
                    if ($delayMs > 0) usleep($delayMs * 1000);
                    continue;
                }

                // Avanzar al siguiente paso o finalizar
                if ($nextStep === null) {
                    $instance->currentStep = null;
                } else {
                    $instance->advanceTo($nextStep);
                }

                $this->repository->saveInstance($instance);
                return $instance->currentStep !== null;

            } catch (\Throwable $e) {
                $this->repository->logStepComplete(
                    $logId,
                    'nok',
                    $step->getOnNok(),
                    null,
                    $e->getMessage(),
                );

                if ($retryPolicy->shouldRetry($attempt)) {
                    $this->repository->logStepRetrying($logId, $e->getMessage());
                    $delayMs = $retryPolicy->delayForAttempt($attempt);
                    if ($delayMs > 0) usleep($delayMs * 1000);
                    continue;
                }

                $nokStep = $step->getOnNok();
                if ($nokStep !== null) {
                    $instance->advanceTo($nokStep);
                } else {
                    $instance->currentStep = null;
                }

                $this->repository->saveInstance($instance);
                return $instance->currentStep !== null;
            }
        }

        return $instance->currentStep !== null;
    }

    private function handleQueueStep(WorkflowInstance $instance, QueueStep $step): bool
    {
        if ($this->publisher === null) {
            return $this->handleStep($instance, $step);
        }

        $logId = $this->repository->logStepStart(
            $instance->id,
            $step->getName(),
            'queue_step',
            1,
            $step->getRetryPolicy()->maxRetries,
            json_encode($instance->context->all()),
            $step->getQueueName(),
        );

        $event = new WorkflowStepEvent(
            instanceId: $instance->id,
            stepName: $step->getName(),
            logId: $logId,
            contextData: $instance->context->all(),
        );

        $envelope = EventEnvelope::wrap($event, source: 'workflow-engine');
        $this->publisher->publish($envelope, "workflow.step.{$step->getQueueName()}");

        $instance->markWaiting($step->getName());
        $this->repository->saveInstance($instance);
        $this->log($instance, "Step '{$step->getName()}' enqueued to '{$step->getQueueName()}'");

        return true;
    }

    private function handleWaitStep(WorkflowInstance $instance, WaitStep $step): bool
    {
        $stepLogs = $this->repository->getStepLogs($instance->id);

        $completed = [];
        foreach ($stepLogs as $log) {
            if ($log['status'] === 'completed' && $log['result'] !== null) {
                $completed[$log['step_name']] = $log['result'] === 'ok'
                    ? StepResult::ok()
                    : StepResult::nok($log['error_message'] ?? '');
            }
        }

        if (!$step->isReady($completed)) {
            return true;
        }

        $logId = $this->repository->logStepStart(
            $instance->id,
            $step->getName(),
            'wait_step',
            1,
            0,
            null,
            null,
            $step->getWaitForSteps(),
        );

        if ($step->allOk($completed)) {
            $nextStep = $step->getOnOk();
            $this->repository->logStepComplete($logId, 'ok', $nextStep);
        } else {
            $nextStep = $step->getOnNok();
            $this->repository->logStepComplete($logId, 'nok', $nextStep, null, 'One or more waited steps failed');
        }

        if ($nextStep === null) {
            $instance->currentStep = null;
        } else {
            $instance->advanceTo($nextStep);
        }

        $this->repository->saveInstance($instance);
        return $instance->currentStep !== null;
    }

    // ── Helpers ───────────────────────────────────

    /**
     * @param Step[] $steps
     * @return array<string, Step>
     */
    private function indexSteps(array $steps): array
    {
        $indexed = [];
        foreach ($steps as $step) {
            $indexed[$step->getName()] = $step;
        }
        return $indexed;
    }

    private function log(WorkflowInstance $instance, string $message): void
    {
        $timestamp = (new \DateTimeImmutable())->format('H:i:s.v');
        echo "[{$timestamp}] [workflow:{$instance->workflowName}:{$instance->id}] {$message}" . PHP_EOL;
    }
}

/**
 * Evento interno para QueueSteps.
 */
final class WorkflowStepEvent implements DomainEvent
{
    public function __construct(
        public readonly string $instanceId,
        public readonly string $stepName,
        public readonly int $logId,
        public readonly array $contextData,
    ) {}

    public function eventType(): string { return 'workflow.step.execute'; }
    public function occurredAt(): \DateTimeImmutable { return new \DateTimeImmutable(); }
    public function payload(): array
    {
        return [
            'instance_id' => $this->instanceId,
            'step_name' => $this->stepName,
            'log_id' => $this->logId,
            'context' => $this->contextData,
        ];
    }
}