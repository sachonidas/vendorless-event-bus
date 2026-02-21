<?php

declare(strict_types=1);

namespace Sacha\VendorlessEventBus\Process;

/**
 * Repositorio para las tablas de control del ProcessManager.
 * Gestiona process_status, process_control y event_log.
 */
final class ProcessRepository
{
    private \PDO $pdo;

    public function __construct(\PDO $pdo)
    {
        $this->pdo = $pdo;
        $this->pdo->setAttribute(\PDO::ATTR_ERRMODE, \PDO::ERRMODE_EXCEPTION);
    }

    // ════════════════════════════════════════
    // process_status
    // ════════════════════════════════════════

    /**
     * Registra o actualiza el estado de un proceso (UPSERT).
     */
    public function upsertStatus(
        string $processName,
        string $status,
        int $errors = 0,
        int $eventsCount = 0,
        ?string $metadata = null,
    ): void {
        $sql = "
            MERGE process_status AS target
            USING (SELECT :name AS process_name) AS source
            ON target.process_name = source.process_name
            WHEN MATCHED THEN
                UPDATE SET
                    status = :status,
                    last_heartbeat = GETUTCDATE(),
                    errors = :errors,
                    events_count = :events_count,
                    metadata = :metadata,
                    started_at = CASE WHEN :status2 = 'running' AND target.status != 'running' THEN GETUTCDATE() ELSE target.started_at END,
                    stopped_at = CASE WHEN :status3 = 'stopped' THEN GETUTCDATE() ELSE target.stopped_at END
            WHEN NOT MATCHED THEN
                INSERT (process_name, status, last_heartbeat, errors, events_count, metadata, started_at)
                VALUES (:name2, :status4, GETUTCDATE(), :errors2, :events_count2, :metadata2, CASE WHEN :status5 = 'running' THEN GETUTCDATE() ELSE NULL END);
        ";

        $stmt = $this->pdo->prepare($sql);
        $stmt->execute([
            'name' => $processName,
            'status' => $status,
            'errors' => $errors,
            'events_count' => $eventsCount,
            'metadata' => $metadata,
            'status2' => $status,
            'status3' => $status,
            'name2' => $processName,
            'status4' => $status,
            'errors2' => $errors,
            'events_count2' => $eventsCount,
            'metadata2' => $metadata,
            'status5' => $status,
        ]);
    }

    /**
     * Heartbeat: actualiza timestamp y contadores.
     */
    public function heartbeat(string $processName, int $errors, int $eventsCount, ?string $metadata = null): void
    {
        $this->upsertStatus($processName, 'running', $errors, $eventsCount, $metadata);
    }

    /**
     * Marca un proceso como parado.
     */
    public function markStopped(string $processName): void
    {
        $stmt = $this->pdo->prepare(
            "UPDATE process_status SET status = 'stopped', stopped_at = GETUTCDATE(), last_heartbeat = GETUTCDATE()
             WHERE process_name = :name"
        );
        $stmt->execute(['name' => $processName]);
    }

    /**
     * Devuelve el estado de todos los procesos.
     * @return array<int, array<string, mixed>>
     */
    public function getAllStatus(): array
    {
        $stmt = $this->pdo->query(
            "SELECT process_name, status, last_heartbeat, errors, events_count, metadata, started_at, stopped_at
             FROM process_status ORDER BY process_name"
        );
        return $stmt->fetchAll(\PDO::FETCH_ASSOC);
    }

    // ════════════════════════════════════════
    // process_control
    // ════════════════════════════════════════

    /**
     * Lee comandos pendientes (no ejecutados).
     * @return array<int, array<string, mixed>>
     */
    public function pendingCommands(): array
    {
        $stmt = $this->pdo->query(
            "SELECT id, process_name, command, created_at
             FROM process_control
             WHERE executed_at IS NULL
             ORDER BY created_at ASC"
        );
        return $stmt->fetchAll(\PDO::FETCH_ASSOC);
    }

    /**
     * Marca un comando como ejecutado.
     */
    public function markCommandExecuted(int $commandId): void
    {
        $stmt = $this->pdo->prepare(
            "UPDATE process_control SET executed_at = GETUTCDATE() WHERE id = :id"
        );
        $stmt->execute(['id' => $commandId]);
    }

    /**
     * Inserta un comando (usado por la API del dashboard).
     */
    public function insertCommand(string $processName, string $command): void
    {
        $stmt = $this->pdo->prepare(
            "INSERT INTO process_control (process_name, command) VALUES (:name, :command)"
        );
        $stmt->execute(['name' => $processName, 'command' => $command]);
    }

    // ════════════════════════════════════════
    // event_log
    // ════════════════════════════════════════

    /**
     * Registra un evento publicado o consumido.
     */
    public function logEvent(
        string $eventId,
        string $eventType,
        string $direction,
        string $processName,
        ?string $source = null,
        ?string $payloadSummary = null,
    ): void {
        $stmt = $this->pdo->prepare(
            "INSERT INTO event_log (event_id, event_type, direction, process_name, source, payload_summary)
             VALUES (:event_id, :event_type, :direction, :process_name, :source, :payload_summary)"
        );
        $stmt->execute([
            'event_id' => $eventId,
            'event_type' => $eventType,
            'direction' => $direction,
            'process_name' => $processName,
            'source' => $source,
            'payload_summary' => $payloadSummary,
        ]);
    }

    /**
     * Últimos eventos del log.
     * @return array<int, array<string, mixed>>
     */
    public function recentEvents(int $limit = 50, ?string $afterId = null): array
    {
        if ($afterId !== null) {
            $stmt = $this->pdo->prepare(
                "SELECT TOP ({$limit}) id, event_id, event_type, direction, process_name, source, payload_summary, created_at
                 FROM event_log WHERE id > :after_id ORDER BY id ASC"
            );
            $stmt->execute(['after_id' => $afterId]);
        } else {
            $stmt = $this->pdo->prepare(
                "SELECT TOP ({$limit}) id, event_id, event_type, direction, process_name, source, payload_summary, created_at
                 FROM event_log ORDER BY created_at DESC"
            );
            $stmt->execute();
        }

        return $stmt->fetchAll(\PDO::FETCH_ASSOC);
    }

    /**
     * Contadores del outbox por estado.
     * @return array<string, int>
     */
    public function outboxStats(): array
    {
        $stmt = $this->pdo->query(
            "SELECT status, COUNT(*) as total FROM event_outbox GROUP BY status"
        );
        $rows = $stmt->fetchAll(\PDO::FETCH_ASSOC);

        $stats = ['pending' => 0, 'published' => 0, 'failed' => 0];
        foreach ($rows as $row) {
            $stats[$row['status']] = (int) $row['total'];
        }
        return $stats;
    }

    /**
     * Factory desde variables de entorno.
     */
    public static function fromEnv(): self
    {
        $dsn = sprintf(
            'sqlsrv:Server=%s,%s;Database=%s;TrustServerCertificate=yes',
            getenv('DB_HOST') ?: 'localhost',
            getenv('DB_PORT') ?: '1433',
            getenv('DB_NAME') ?: 'event_bus',
        );

        $pdo = new \PDO(
            $dsn,
            getenv('DB_USER') ?: 'sa',
            getenv('DB_PASS') ?: '',
        );

        return new self($pdo);
    }
}