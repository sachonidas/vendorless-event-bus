<?php

declare(strict_types=1);

/**
 * Simula un proyecto que crea un pedido y guarda el evento en el outbox.
 * El relay (bin/event-relay_old.php) se encarga de publicarlo a RabbitMQ.
 *
 * Uso:
 *   docker compose exec app php bin/create-order.php
 */

require_once __DIR__ . '/../vendor/autoload.php';

use Sacha\VendorlessEventBus\Event\DomainEvent;
use Sacha\VendorlessEventBus\Event\EventEnvelope;
use Sacha\VendorlessEventBus\Store\PdoEventStore;

// --- Evento de dominio ---
class OrderCompleted implements DomainEvent
{
    public function __construct(
        private readonly string $orderId,
        private readonly string $customerEmail,
        private readonly float $total,
        private readonly \DateTimeImmutable $occurredAt = new \DateTimeImmutable(),
    ) {}

    public function eventType(): string
    {
        return 'order.completed';
    }

    public function occurredAt(): \DateTimeImmutable
    {
        return $this->occurredAt;
    }

    public function payload(): array
    {
        return [
            'order_id' => $this->orderId,
            'customer_email' => $this->customerEmail,
            'total' => $this->total,
        ];
    }

}

// --- Conexión a SQL Server ---
$dsn = sprintf(
    'sqlsrv:Server=%s,%s;Database=%s;TrustServerCertificate=yes',
    getenv('DB_HOST'),
    getenv('DB_PORT'),
    getenv('DB_NAME')
);
$pdo = new PDO($dsn, getenv('DB_USER'), getenv('DB_PASS'));
$pdo->setAttribute(PDO::ATTR_ERRMODE, PDO::ERRMODE_EXCEPTION);

$store = new PdoEventStore($pdo);

// --- Datos del pedido ---
$orderId = 'ORD-' . substr(bin2hex(random_bytes(4)), 0, 8);
$email = 'cliente-' . rand(1, 100) . '@example.com';
$total = round(rand(1000, 50000) / 100, 2);

echo "══════════════════════════════════════════════════════" . PHP_EOL;
echo "  Creando pedido" . PHP_EOL;
echo "══════════════════════════════════════════════════════" . PHP_EOL;
echo "  Order ID:  {$orderId}" . PHP_EOL;
echo "  Email:     {$email}" . PHP_EOL;
echo "  Total:     {$total}€" . PHP_EOL;
echo "══════════════════════════════════════════════════════" . PHP_EOL;

// --- Transacción atómica: pedido + evento en outbox ---
$pdo->beginTransaction();

try {
    // 1. Guardar pedido
    $stmt = $pdo->prepare(
        'INSERT INTO orders (id, customer_email, total, status, created_at, completed_at)
         VALUES (:id, :email, :total, :status, GETUTCDATE(), GETUTCDATE())'
    );
    $stmt->execute([
        'id' => $orderId,
        'email' => $email,
        'total' => $total,
        'status' => 'completed',
    ]);
    echo "✅ Pedido guardado en BD" . PHP_EOL;

    // 2. Guardar evento en outbox (misma transacción)
    $event = new OrderCompleted($orderId, $email, $total);
    $envelope = EventEnvelope::wrap($event, source: 'order-service');
    $store->append($envelope);
    echo "✅ Evento guardado en outbox (event_id: {$envelope->eventId})" . PHP_EOL;

    $pdo->commit();
    echo "✅ Transacción completada" . PHP_EOL;

} catch (\Throwable $e) {
    $pdo->rollBack();
    echo "❌ Error: {$e->getMessage()}" . PHP_EOL;
    exit(1);
}

echo PHP_EOL;
echo "💡 El relay publicará este evento a RabbitMQ automáticamente." . PHP_EOL;
echo "   Si tienes el worker corriendo, lo verás procesarlo." . PHP_EOL;