<?php

declare(strict_types=1);

namespace Sacha\VendorlessEventBus\Workflow\Examples;

use Sacha\VendorlessEventBus\Workflow\WorkflowDefinition;
use Sacha\VendorlessEventBus\Workflow\Step;
use Sacha\VendorlessEventBus\Workflow\QueueStep;
use Sacha\VendorlessEventBus\Workflow\StepResult;
use Sacha\VendorlessEventBus\Workflow\RetryPolicy;
use Sacha\VendorlessEventBus\Workflow\WorkflowContext;

/**
 * Ejemplo: proceso completo de un pedido.
 *
 * Flujo:
 *   receive-order → validate-stock ──OK──→ generate-invoice ──OK──→ send-confirmation → FIN
 *                         │                      │
 *                        NOK                    NOK
 *                         ▼                      ▼
 *                    notify-error ──────────→ FIN
 */
final class OrderProcessing implements WorkflowDefinition
{
    public function name(): string
    {
        return 'order-processing';
    }

    public function description(): string
    {
        return 'Proceso completo de un pedido: validación, facturación y confirmación';
    }

    public function firstStep(): string
    {
        return 'receive-order';
    }

    public function steps(): array
    {
        return [
            Step::create('receive-order')
                ->description('Recibe y registra el pedido')
                ->handler(fn (WorkflowContext $ctx) => $this->receiveOrder($ctx))
                ->onOk('validate-stock')
                ->onNok('notify-error')
                ->retryPolicy(RetryPolicy::none()),

            Step::create('validate-stock')
                ->description('Verifica disponibilidad en almacén')
                ->handler(fn (WorkflowContext $ctx) => $this->validateStock($ctx))
                ->onOk('generate-invoice')
                ->onNok('notify-error')
                ->retryPolicy(RetryPolicy::exponential(maxRetries: 3, baseDelayMs: 200)),

            Step::create('generate-invoice')
                ->description('Genera la factura del pedido')
                ->handler(fn (WorkflowContext $ctx) => $this->generateInvoice($ctx))
                ->onOk('send-confirmation')
                ->onNok('notify-error')
                ->retryPolicy(RetryPolicy::fixed(maxRetries: 2, delayMs: 1000)),

            Step::create('send-confirmation')
                ->description('Envía email de confirmación al cliente')
                ->handler(fn (WorkflowContext $ctx) => $this->sendConfirmation($ctx))
                ->onOk(null) // FIN
                ->onNok('notify-error')
                ->retryPolicy(RetryPolicy::fixed(maxRetries: 1, delayMs: 500)),

            Step::create('notify-error')
                ->description('Notifica el error al equipo de soporte')
                ->handler(fn (WorkflowContext $ctx) => $this->notifyError($ctx))
                ->onOk(null) // FIN
                ->onNok(null) // FIN incluso si falla la notificación
                ->retryPolicy(RetryPolicy::none()),
        ];
    }

    // ── Step handlers ─────────────────────────────

    private function receiveOrder(WorkflowContext $ctx): StepResult
    {
        $orderId = $ctx->get('order_id');
        $email = $ctx->get('customer_email');

        if (!$orderId || !$email) {
            return StepResult::nok('Missing order_id or customer_email');
        }

        // Simular registro del pedido
        $ctx->set('received_at', (new \DateTimeImmutable())->format('c'));
        $ctx->set('status', 'received');

        return StepResult::ok([
            'message' => "Order {$orderId} received",
        ]);
    }

    private function validateStock(WorkflowContext $ctx): StepResult
    {
        $orderId = $ctx->get('order_id');
        $total = $ctx->get('total', 0);

        // Simular validación: pedidos > 500€ fallan el 30% de las veces (para probar retries)
        if ($total > 500 && rand(1, 10) <= 3) {
            return StepResult::nok('Stock temporalmente no disponible', [
                'warehouse' => 'MAD-01',
                'checked_at' => date('c'),
            ]);
        }

        $ctx->set('stock_validated', true);
        $ctx->set('warehouse', 'MAD-01');

        return StepResult::ok([
            'warehouse' => 'MAD-01',
            'items_available' => true,
        ]);
    }

    private function generateInvoice(WorkflowContext $ctx): StepResult
    {
        $orderId = $ctx->get('order_id');
        $total = $ctx->get('total', 0);

        // Simular generación de factura
        $invoiceId = 'INV-' . substr(bin2hex(random_bytes(4)), 0, 8);

        $ctx->set('invoice_id', $invoiceId);
        $ctx->set('invoice_total', $total);

        return StepResult::ok([
            'invoice_id' => $invoiceId,
            'total' => $total,
        ]);
    }

    private function sendConfirmation(WorkflowContext $ctx): StepResult
    {
        $email = $ctx->get('customer_email');
        $orderId = $ctx->get('order_id');
        $invoiceId = $ctx->get('invoice_id');

        // Simular envío de email
        $ctx->set('confirmation_sent', true);
        $ctx->set('sent_at', date('c'));

        return StepResult::ok([
            'email_sent_to' => $email,
            'invoice' => $invoiceId,
        ]);
    }

    private function notifyError(WorkflowContext $ctx): StepResult
    {
        $orderId = $ctx->get('order_id');

        // Simular notificación de error
        $ctx->set('error_notified', true);
        $ctx->set('notified_at', date('c'));

        return StepResult::ok([
            'notification' => "Error reported for order {$orderId}",
        ]);
    }
}