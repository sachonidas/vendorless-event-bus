<?php

declare(strict_types=1);

namespace Sacha\VendorlessEventBus\Workflow;

/**
 * Interfaz que cada workflow debe implementar.
 * Define el nombre, descripción y los pasos del proceso.
 */
interface WorkflowDefinition
{
    /**
     * Nombre único del workflow (ej: 'order-processing').
     */
    public function name(): string;

    /**
     * Descripción legible del workflow.
     */
    public function description(): string;

    /**
     * Paso inicial del workflow.
     */
    public function firstStep(): string;

    /**
     * Definición de todos los pasos.
     * @return Step[]
     */
    public function steps(): array;
}