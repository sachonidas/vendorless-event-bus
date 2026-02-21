<?php

declare(strict_types=1);

namespace Sacha\VendorlessEventBus\Workflow;

/**
 * Contexto que fluye entre los pasos de un workflow.
 * Cada paso puede leer y escribir datos aquí.
 * Se persiste como JSON en workflow_instances.context_data.
 */
final class WorkflowContext
{
    private array $data;

    public function __construct(array $initialData = [])
    {
        $this->data = $initialData;
    }

    public function get(string $key, mixed $default = null): mixed
    {
        return $this->data[$key] ?? $default;
    }

    public function set(string $key, mixed $value): void
    {
        $this->data[$key] = $value;
    }

    public function has(string $key): bool
    {
        return array_key_exists($key, $this->data);
    }

    public function remove(string $key): void
    {
        unset($this->data[$key]);
    }

    /**
     * Merge datos de salida de un paso en el contexto.
     */
    public function merge(array $data): void
    {
        $this->data = array_merge($this->data, $data);
    }

    public function all(): array
    {
        return $this->data;
    }

    public function toJson(): string
    {
        return json_encode($this->data, JSON_THROW_ON_ERROR);
    }

    public static function fromJson(string $json): self
    {
        return new self(json_decode($json, true, 512, JSON_THROW_ON_ERROR));
    }
}