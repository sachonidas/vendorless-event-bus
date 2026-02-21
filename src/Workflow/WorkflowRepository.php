<?php

declare(strict_types=1);

namespace Sacha\VendorlessEventBus\Workflow;

/**
 * Persistencia de workflows en SQL Server.
 * Gestiona workflow_definitions, workflow_instances y workflow_step_log.
 */
final class WorkflowRepository
{
    public function __construct(
        private readonly \PDO $pdo,
    ) {
        $this->pdo->setAttribute(\PDO::ATTR_ERRMODE, \PDO::ERRMODE_EXCEPTION);
    }

    // ════════════════════════════════════════
    // workflow_definitions
    // ════════════════════════════════════════

    public function saveDefinition(WorkflowDefinition $workflow): void
    {
        $stepsJson = json_encode(
            array_map(fn (Step $step) => $step->toArray(), $workflow->steps()),
            JSON_THROW_ON_ERROR,
        );

        $sql = "
            MERGE workflow_definitions AS target
            USING (SELECT :name AS name) AS source
            ON target.name = source.name
            WHEN MATCHED THEN
                UPDATE SET
                    description = :desc,
                    steps_json = :steps,
                    updated_at = GETUTCDATE()
            WHEN NOT MATCHED THEN
                INSERT (name, description, steps_json, is_active, created_at, updated_at)
                VALUES (:name2, :desc2, :steps2, 1, GETUTCDATE(), GETUTCDATE());
        ";

        $stmt = $this->pdo->prepare($sql);
        $stmt->execute([
            'name' => $workflow->name(),
            'desc' => $workflow->description(),
            'steps' => $stepsJson,
            'name2' => $workflow->name(),
            'desc2' => $workflow->description(),
            'steps2' => $stepsJson,
        ]);
    }

    /**
     * @return array<int, array<string, mixed>>
     */
    public function allDefinitions(): array
    {
        $stmt = $this->pdo->query(
            "SELECT name, description, steps_json, is_active, created_at, updated_at
             FROM workflow_definitions ORDER BY name"
        );
        $rows = $stmt->fetchAll(\PDO::FETCH_ASSOC);

        foreach ($rows as &$row) {
            $row['steps'] = json_decode($row['steps_json'], true);
            unset($row['steps_json']);
        }

        return $rows;
    }

    public function getDefinition(string $name): ?array
    {
        $stmt = $this->pdo->prepare(
            "SELECT name, description, steps_json, is_active FROM workflow_definitions WHERE name = :name"
        );
        $stmt->execute(['name' => $name]);
        $row = $stmt->fetch(\PDO::FETCH_ASSOC);

        if (!$row) return null;

        $row['steps'] = json_decode($row['steps_json'], true);
        unset($row['steps_json']);
        return $row;
    }

    // ════════════════════════════════════════
    // workflow_instances
    // ════════════════════════════════════════

    public function saveInstance(WorkflowInstance $instance): void
    {
        $sql = "
            MERGE workflow_instances AS target
            USING (SELECT :id AS id) AS source
            ON target.id = source.id
            WHEN MATCHED THEN
                UPDATE SET
                    status = :status,
                    current_step = :current_step,
                    context_data = :context,
                    error_message = :error,
                    completed_at = :completed_at,
                    updated_at = GETUTCDATE()
            WHEN NOT MATCHED THEN
                INSERT (id, workflow_name, status, current_step, input_params, context_data, error_message, started_at, updated_at)
                VALUES (:id2, :workflow, :status2, :current_step2, :input, :context2, :error2, :started_at, GETUTCDATE());
        ";

        $stmt = $this->pdo->prepare($sql);
        $stmt->execute([
            'id' => $instance->id,
            'status' => $instance->status,
            'current_step' => $instance->currentStep,
            'context' => $instance->context->toJson(),
            'error' => $instance->errorMessage,
            'completed_at' => $instance->completedAt?->format('Y-m-d H:i:s.u'),
            'id2' => $instance->id,
            'workflow' => $instance->workflowName,
            'status2' => $instance->status,
            'current_step2' => $instance->currentStep,
            'input' => $instance->context->toJson(),
            'context2' => $instance->context->toJson(),
            'error2' => $instance->errorMessage,
            'started_at' => $instance->startedAt->format('Y-m-d H:i:s.u'),
        ]);
    }

    public function getInstance(string $id): ?WorkflowInstance
    {
        $stmt = $this->pdo->prepare(
            "SELECT id, workflow_name, status, current_step, context_data, error_message, started_at, completed_at
             FROM workflow_instances WHERE id = :id"
        );
        $stmt->execute(['id' => $id]);
        $row = $stmt->fetch(\PDO::FETCH_ASSOC);

        if (!$row) return null;

        return new WorkflowInstance(
            id: $row['id'],
            workflowName: $row['workflow_name'],
            status: $row['status'],
            currentStep: $row['current_step'],
            context: WorkflowContext::fromJson($row['context_data'] ?? '{}'),
            errorMessage: $row['error_message'],
            startedAt: new \DateTimeImmutable($row['started_at']),
            completedAt: $row['completed_at'] ? new \DateTimeImmutable($row['completed_at']) : null,
        );
    }

    /**
     * @return array<int, array<string, mixed>>
     */
    public function listInstances(?string $workflowName = null, ?string $status = null, int $limit = 50): array
    {
        $where = [];
        $params = [];

        if ($workflowName !== null) {
            $where[] = 'workflow_name = :workflow';
            $params['workflow'] = $workflowName;
        }

        if ($status !== null) {
            $where[] = 'status = :status';
            $params['status'] = $status;
        }

        $whereClause = count($where) > 0 ? 'WHERE ' . implode(' AND ', $where) : '';

        $stmt = $this->pdo->prepare(
            "SELECT TOP ({$limit}) id, workflow_name, status, current_step, error_message, started_at, completed_at, updated_at
             FROM workflow_instances {$whereClause} ORDER BY updated_at DESC"
        );
        $stmt->execute($params);

        return $stmt->fetchAll(\PDO::FETCH_ASSOC);
    }

    /**
     * Estadísticas por workflow.
     * @return array<string, array{running: int, completed: int, failed: int}>
     */
    public function statsByWorkflow(): array
    {
        $stmt = $this->pdo->query(
            "SELECT workflow_name, status, COUNT(*) as total
             FROM workflow_instances GROUP BY workflow_name, status"
        );

        $stats = [];
        foreach ($stmt->fetchAll(\PDO::FETCH_ASSOC) as $row) {
            $name = $row['workflow_name'];
            if (!isset($stats[$name])) {
                $stats[$name] = ['running' => 0, 'completed' => 0, 'failed' => 0, 'paused' => 0];
            }
            $stats[$name][$row['status']] = (int) $row['total'];
        }

        return $stats;
    }

    // ════════════════════════════════════════
    // workflow_step_log
    // ════════════════════════════════════════

    public function logStepStart(
        string $instanceId,
        string $stepName,
        string $stepType,
        int $attempt,
        int $maxRetries,
        ?string $inputData = null,
        ?string $queueName = null,
        ?array $waitingFor = null,
    ): int {
        $stmt = $this->pdo->prepare(
            "INSERT INTO workflow_step_log
             (instance_id, step_name, step_type, status, attempt, max_retries, input_data, started_at, queue_name, waiting_for)
             VALUES (:instance, :step, :type, 'running', :attempt, :retries, :input, GETUTCDATE(), :queue, :waiting);
             SELECT SCOPE_IDENTITY() AS id;"
        );

        $stmt->execute([
            'instance' => $instanceId,
            'step' => $stepName,
            'type' => $stepType,
            'attempt' => $attempt,
            'retries' => $maxRetries,
            'input' => $inputData,
            'queue' => $queueName,
            'waiting' => $waitingFor ? json_encode($waitingFor) : null,
        ]);

        $stmt->nextRowset();
        $row = $stmt->fetch(\PDO::FETCH_ASSOC);
        return (int) $row['id'];
    }

    public function logStepComplete(
        int $logId,
        string $result,
        ?string $nextStep,
        ?string $outputData = null,
        ?string $errorMessage = null,
    ): void {
        $stmt = $this->pdo->prepare(
            "UPDATE workflow_step_log SET
                status = CASE WHEN :result = 'ok' THEN 'completed' ELSE 'failed' END,
                result = :result2,
                next_step = :next,
                output_data = :output,
                error_message = :error,
                completed_at = GETUTCDATE(),
                duration_ms = DATEDIFF(MILLISECOND, started_at, GETUTCDATE())
             WHERE id = :id"
        );

        $stmt->execute([
            'result' => $result,
            'result2' => $result,
            'next' => $nextStep,
            'output' => $outputData,
            'error' => $errorMessage,
            'id' => $logId,
        ]);
    }

    public function logStepRetrying(int $logId, string $errorMessage): void
    {
        $stmt = $this->pdo->prepare(
            "UPDATE workflow_step_log SET status = 'retrying', error_message = :error WHERE id = :id"
        );
        $stmt->execute(['error' => $errorMessage, 'id' => $logId]);
    }

    /**
     * Steps de una instancia.
     * @return array<int, array<string, mixed>>
     */
    public function getStepLogs(string $instanceId): array
    {
        $stmt = $this->pdo->prepare(
            "SELECT id, step_name, step_type, status, result, attempt, max_retries,
                    input_data, output_data, error_message, next_step,
                    started_at, completed_at, duration_ms, queue_name, waiting_for
             FROM workflow_step_log WHERE instance_id = :id ORDER BY started_at ASC"
        );
        $stmt->execute(['id' => $instanceId]);

        return $stmt->fetchAll(\PDO::FETCH_ASSOC);
    }

    /**
     * Reencolar un paso fallido: resetea el step log y actualiza la instancia.
     */
    public function retryStep(string $instanceId, string $stepName): bool
    {
        // Verificar que la instancia está en failed
        $instance = $this->getInstance($instanceId);
        if (!$instance || $instance->status !== 'failed') {
            return false;
        }

        // Actualizar la instancia para reanudar
        $stmt = $this->pdo->prepare(
            "UPDATE workflow_instances SET status = 'running', current_step = :step,
                    error_message = NULL, completed_at = NULL, updated_at = GETUTCDATE()
             WHERE id = :id"
        );
        $stmt->execute(['step' => $stepName, 'id' => $instanceId]);

        return true;
    }

    // ── Factory ──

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