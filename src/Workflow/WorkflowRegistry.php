<?php

declare(strict_types=1);

namespace Sacha\VendorlessEventBus\Workflow;

/**
 * Registro de WorkflowDefinitions disponibles.
 * Los workflows se registran al arrancar la aplicación.
 * Persiste las definiciones en workflow_definitions para el dashboard.
 */
final class WorkflowRegistry
{
    /** @var array<string, WorkflowDefinition> */
    private array $workflows = [];

    public function __construct(
        private readonly ?WorkflowRepository $repository = null,
    ) {}

    /**
     * Registra un workflow. Si hay repositorio, persiste la definición.
     */
    public function register(WorkflowDefinition $workflow): void
    {
        $this->workflows[$workflow->name()] = $workflow;

        if ($this->repository !== null) {
            $this->repository->saveDefinition($workflow);
        }
    }

    /**
     * Obtiene un workflow por nombre.
     */
    public function get(string $name): WorkflowDefinition
    {
        if (!isset($this->workflows[$name])) {
            throw new \RuntimeException("Workflow '{$name}' not registered");
        }

        return $this->workflows[$name];
    }

    public function has(string $name): bool
    {
        return isset($this->workflows[$name]);
    }

    /**
     * @return string[]
     */
    public function names(): array
    {
        return array_keys($this->workflows);
    }

    /**
     * @return WorkflowDefinition[]
     */
    public function all(): array
    {
        return $this->workflows;
    }

    public function count(): int
    {
        return count($this->workflows);
    }
}