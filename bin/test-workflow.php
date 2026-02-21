<?php

declare(strict_types=1);

/**
 * Prueba el workflow de procesamiento de pedidos.
 *
 * Uso:
 *   docker compose run --rm app php bin/test-workflow.php
 *   docker compose run --rm app php bin/test-workflow.php --fail
 */

require_once __DIR__ . '/../vendor/autoload.php';

use Sacha\VendorlessEventBus\Workflow\WorkflowEngine;
use Sacha\VendorlessEventBus\Workflow\WorkflowRegistry;
use Sacha\VendorlessEventBus\Workflow\WorkflowRepository;
use Sacha\VendorlessEventBus\Workflow\Examples\OrderProcessing;

echo "══════════════════════════════════════════════════════" . PHP_EOL;
echo "  WORKFLOW TEST — Order Processing" . PHP_EOL;
echo "══════════════════════════════════════════════════════" . PHP_EOL . PHP_EOL;

// Setup
$repository = WorkflowRepository::fromEnv();
$registry = new WorkflowRegistry($repository);
$engine = new WorkflowEngine($registry, $repository);

// Registrar workflow
$registry->register(new OrderProcessing());
echo "✅ Workflow 'order-processing' registrado" . PHP_EOL . PHP_EOL;

// Parámetros del pedido
$shouldFail = in_array('--fail', $argv);
$params = [
    'order_id' => 'ORD-' . substr(bin2hex(random_bytes(4)), 0, 8),
    'customer_email' => 'cliente-' . rand(1, 100) . '@example.com',
    'total' => $shouldFail ? 0.0 : round(rand(1000, 50000) / 100, 2), // total 0 causa fallo
    'items' => [
        ['sku' => 'PROD-001', 'qty' => rand(1, 5)],
        ['sku' => 'PROD-002', 'qty' => rand(1, 3)],
    ],
];

if ($shouldFail) {
    // Forzar fallo quitando email
    unset($params['customer_email']);
    echo "⚠️  Modo fallo: sin customer_email" . PHP_EOL . PHP_EOL;
}

echo "📦 Pedido: {$params['order_id']}" . PHP_EOL;
echo "📧 Email:  " . ($params['customer_email'] ?? 'N/A') . PHP_EOL;
echo "💰 Total:  " . ($params['total'] ?? 0) . "€" . PHP_EOL . PHP_EOL;

// Ejecutar workflow
echo "─── Ejecutando workflow ───" . PHP_EOL . PHP_EOL;
$instance = $engine->runSync('order-processing', $params);

echo PHP_EOL . "─── Resultado ───" . PHP_EOL . PHP_EOL;
echo "🏷️  Instance ID: {$instance->id}" . PHP_EOL;
echo "📊 Status:      {$instance->status}" . PHP_EOL;
echo "📍 Last step:   " . ($instance->currentStep ?? 'finished') . PHP_EOL;

if ($instance->errorMessage) {
    echo "❌ Error:       {$instance->errorMessage}" . PHP_EOL;
}

// Mostrar step log
echo PHP_EOL . "─── Step Log ───" . PHP_EOL . PHP_EOL;
$logs = $repository->getStepLogs($instance->id);

foreach ($logs as $log) {
    $icon = match ($log['result'] ?? $log['status']) {
        'ok' => '✅',
        'nok' => '❌',
        'retrying' => '🔄',
        'running' => '⏳',
        default => '•',
    };

    $duration = $log['duration_ms'] !== null ? " ({$log['duration_ms']}ms)" : '';
    $next = $log['next_step'] ? " → {$log['next_step']}" : '';

    echo "  {$icon} {$log['step_name']} [{$log['step_type']}] attempt {$log['attempt']}/{$log['max_retries']}{$duration}{$next}" . PHP_EOL;

    if ($log['error_message']) {
        echo "     ⚠️  {$log['error_message']}" . PHP_EOL;
    }
}

echo PHP_EOL . "─── Context final ───" . PHP_EOL . PHP_EOL;
echo json_encode($instance->context->all(), JSON_PRETTY_PRINT | JSON_UNESCAPED_UNICODE) . PHP_EOL;