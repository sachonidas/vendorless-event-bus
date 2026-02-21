<?php

declare(strict_types=1);

namespace Sacha\VendorlessEventBus\Workflow;

/**
 * Paso síncrono de un workflow.
 * Se ejecuta inline y continúa al siguiente paso según OK/NOK.
 *
 * Uso:
 *   Step::create('validate-stock')
 *       ->handler(fn ($context) => $this->validateStock($context))
 *       ->onOk('generate-invoice')
 *       ->onNok('notify-error')
 *       ->retryPolicy(RetryPolicy::exponential(3, 500))
 */
class Step
{
    protected string $name;
    protected string $type = 'step';
    protected ?\Closure $handler = null;
    protected ?string $onOkStep = null;
    protected ?string $onNokStep = null;
    protected RetryPolicy $retryPolicy;
    protected ?string $description = null;

    protected function __construct(string $name)
    {
        $this->name = $name;
        $this->retryPolicy = RetryPolicy::none();
    }

    public static function create(string $name): static
    {
        return new static($name);
    }

    public function handler(callable $handler): static
    {
        $this->handler = $handler instanceof \Closure ? $handler : \Closure::fromCallable($handler);
        return $this;
    }

    public function onOk(?string $stepName): static
    {
        $this->onOkStep = $stepName;
        return $this;
    }

    public function onNok(?string $stepName): static
    {
        $this->onNokStep = $stepName;
        return $this;
    }

    public function retryPolicy(RetryPolicy $policy): static
    {
        $this->retryPolicy = $policy;
        return $this;
    }

    public function description(string $description): static
    {
        $this->description = $description;
        return $this;
    }

    // ── Getters ──

    public function getName(): string
    {
        return $this->name;
    }

    public function getType(): string
    {
        return $this->type;
    }

    public function getHandler(): ?\Closure
    {
        return $this->handler;
    }

    public function getOnOk(): ?string
    {
        return $this->onOkStep;
    }

    public function getOnNok(): ?string
    {
        return $this->onNokStep;
    }

    public function getRetryPolicy(): RetryPolicy
    {
        return $this->retryPolicy;
    }

    public function getDescription(): ?string
    {
        return $this->description;
    }

    /**
     * Ejecuta el handler del paso.
     */
    public function execute(WorkflowContext $context): StepResult
    {
        if ($this->handler === null) {
            return StepResult::nok("Step '{$this->name}' has no handler");
        }

        return ($this->handler)($context);
    }

    /**
     * Devuelve el siguiente paso según el resultado.
     */
    public function nextStep(StepResult $result): ?string
    {
        return $result->isOk() ? $this->onOkStep : $this->onNokStep;
    }

    /**
     * Serializa la definición del paso (sin el handler, que no es serializable).
     */
    public function toArray(): array
    {
        return [
            'name' => $this->name,
            'type' => $this->type,
            'on_ok' => $this->onOkStep,
            'on_nok' => $this->onNokStep,
            'retry_policy' => $this->retryPolicy->toArray(),
            'description' => $this->description,
        ];
    }
}