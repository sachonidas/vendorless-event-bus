<?php

declare(strict_types=1);

namespace Sacha\VendorlessEventBus\Workflow;

/**
 * Paso barrera: espera a que N pasos paralelos completen antes de continuar.
 * El workflow queda en estado "waiting" hasta que todos los pasos indicados
 * hayan terminado con resultado OK.
 *
 * Uso:
 *   WaitStep::create('wait-validations')
 *       ->waitFor(['validate-stock', 'check-payment'])
 *       ->onOk('generate-invoice')     // todos OK
 *       ->onNok('notify-error')         // alguno NOK
 */
final class WaitStep extends Step
{
    protected string $type = 'wait_step';

    /** @var string[] */
    private array $waitForSteps = [];

    /**
     * @param string[] $stepNames Nombres de los pasos que deben completar
     */
    public function waitFor(array $stepNames): self
    {
        $this->waitForSteps = $stepNames;
        return $this;
    }

    /**
     * @return string[]
     */
    public function getWaitForSteps(): array
    {
        return $this->waitForSteps;
    }

    /**
     * Comprueba si todos los pasos esperados han completado.
     *
     * @param array<string, StepResult> $completedSteps Map de step_name => resultado
     */
    public function isReady(array $completedSteps): bool
    {
        foreach ($this->waitForSteps as $stepName) {
            if (!isset($completedSteps[$stepName])) {
                return false;
            }
        }
        return true;
    }

    /**
     * Comprueba si todos los pasos esperados fueron OK.
     *
     * @param array<string, StepResult> $completedSteps
     */
    public function allOk(array $completedSteps): bool
    {
        foreach ($this->waitForSteps as $stepName) {
            if (!isset($completedSteps[$stepName]) || $completedSteps[$stepName]->isNok()) {
                return false;
            }
        }
        return true;
    }

    /**
     * No tiene handler propio — su "ejecución" es comprobar la barrera.
     */
    public function execute(WorkflowContext $context): StepResult
    {
        // La lógica de espera la gestiona el WorkflowEngine,
        // no el paso en sí. Si llegamos aquí es que ya está ready.
        return StepResult::ok();
    }

    public function toArray(): array
    {
        return array_merge(parent::toArray(), [
            'wait_for' => $this->waitForSteps,
        ]);
    }
}