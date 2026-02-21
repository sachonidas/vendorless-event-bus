<?php

declare(strict_types=1);

/**
 * API — Router ligero sin framework.
 *
 * Punto de entrada único. Parsea la URL y el método HTTP,
 * ejecuta el handler correspondiente y devuelve JSON.
 *
 * Uso con PHP built-in server:
 *   php -S 0.0.0.0:8080 -t api/public api/public/index.php
 */

require_once __DIR__ . '/../../vendor/autoload.php';

// CORS para el dashboard Vue
header('Access-Control-Allow-Origin: *');
header('Access-Control-Allow-Methods: GET, POST, OPTIONS');
header('Access-Control-Allow-Headers: Content-Type');

if ($_SERVER['REQUEST_METHOD'] === 'OPTIONS') {
    http_response_code(204);
    exit;
}

header('Content-Type: application/json');

// ── Conexiones ──────────────────────────────────

function getPdo(): \PDO
{
    static $pdo = null;
    if ($pdo === null) {
        $dsn = sprintf(
            'sqlsrv:Server=%s,%s;Database=%s;TrustServerCertificate=yes',
            getenv('DB_HOST') ?: 'localhost',
            getenv('DB_PORT') ?: '1433',
            getenv('DB_NAME') ?: 'event_bus',
        );
        $pdo = new \PDO($dsn, getenv('DB_USER') ?: 'sa', getenv('DB_PASS') ?: '');
        $pdo->setAttribute(\PDO::ATTR_ERRMODE, \PDO::ERRMODE_EXCEPTION);
    }
    return $pdo;
}

function rabbitApiUrl(string $path): string
{
    $host = getenv('RABBITMQ_HOST') ?: 'localhost';
    return "http://{$host}:15672/api/{$path}";
}

function rabbitApiGet(string $path): array
{
    $url = rabbitApiUrl($path);
    $user = getenv('RABBITMQ_USER') ?: 'guest';
    $pass = getenv('RABBITMQ_PASS') ?: 'event_bus';

    $context = stream_context_create([
        'http' => [
            'header' => 'Authorization: Basic ' . base64_encode("{$user}:{$pass}"),
            'timeout' => 5,
        ],
    ]);

    $response = @file_get_contents($url, false, $context);
    if ($response === false) {
        return [];
    }
    return json_decode($response, true) ?: [];
}

function rabbitApiDelete(string $path): bool
{
    $url = rabbitApiUrl($path);
    $user = getenv('RABBITMQ_USER') ?: 'guest';
    $pass = getenv('RABBITMQ_PASS') ?: 'event_bus';

    $context = stream_context_create([
        'http' => [
            'method' => 'DELETE',
            'header' => 'Authorization: Basic ' . base64_encode("{$user}:{$pass}"),
            'timeout' => 5,
        ],
    ]);

    return @file_get_contents($url, false, $context) !== false;
}

// ── Router ──────────────────────────────────────

$method = $_SERVER['REQUEST_METHOD'];
$uri = parse_url($_SERVER['REQUEST_URI'], PHP_URL_PATH);

try {
    $response = match (true) {
        // Estado de los procesos
        $method === 'GET' && $uri === '/api/status'
        => handleGetStatus(),

        // Outbox con filtros
        $method === 'GET' && $uri === '/api/outbox'
        => handleGetOutbox(),

        // Estadísticas del outbox
        $method === 'GET' && $uri === '/api/outbox/stats'
        => handleGetOutboxStats(),

        // Reintentar evento fallido
        $method === 'POST' && preg_match('#^/api/outbox/([^/]+)/retry$#', $uri, $m) === 1
        => handleRetryEvent($m[1]),

        // Stream de eventos en tiempo real (SSE)
        $method === 'GET' && $uri === '/api/events/live'
        => handleEventStream(),

        // Eventos recientes
        $method === 'GET' && $uri === '/api/events'
        => handleGetEvents(),

        // Info de colas de RabbitMQ
        $method === 'GET' && $uri === '/api/queues'
        => handleGetQueues(),

        // Purgar una cola
        $method === 'POST' && preg_match('#^/api/queues/([^/]+)/purge$#', $uri, $m) === 1
        => handlePurgeQueue($m[1]),

// Enviar comando a un worker (start/stop/restart)
        $method === 'POST' && preg_match('#^/api/workers/([^/]+)/(start|stop|restart)$#', $uri, $m) === 1
        => handleWorkerCommand($m[1], $m[2]),

        // ── Workflow endpoints ──
        $method === 'GET' && $uri === '/api/workflows/stats'
        => handleGetWorkflowStats(),

        $method === 'GET' && $uri === '/api/workflows'
        => handleGetWorkflows(),

        $method === 'GET' && preg_match('#^/api/workflows/([^/]+)/instances$#', $uri, $m) === 1
        => handleGetInstances($m[1]),

        $method === 'GET' && preg_match('#^/api/workflows/([^/]+)$#', $uri, $m) === 1
        => handleGetWorkflow($m[1]),

        $method === 'GET' && preg_match('#^/api/instances/([^/]+)/steps$#', $uri, $m) === 1
        => handleGetInstanceSteps($m[1]),

        $method === 'GET' && preg_match('#^/api/instances/([^/]+)$#', $uri, $m) === 1
        => handleGetInstance($m[1]),

        $method === 'POST' && preg_match('#^/api/instances/([^/]+)/retry$#', $uri, $m) === 1
        => handleRetryInstance($m[1]),

        default => ['error' => 'Not found', '_status' => 404],    };

    $status = $response['_status'] ?? 200;
    unset($response['_status']);
    http_response_code($status);
    echo json_encode($response, JSON_PRETTY_PRINT | JSON_UNESCAPED_UNICODE);

} catch (\Throwable $e) {
    http_response_code(500);
    echo json_encode(['error' => $e->getMessage()]);
}

// ── Handlers ────────────────────────────────────

function handleGetStatus(): array
{
    $pdo = getPdo();
    $stmt = $pdo->query(
        "SELECT process_name, status, last_heartbeat, errors, events_count, metadata, started_at, stopped_at
         FROM process_status ORDER BY process_name"
    );
    $processes = $stmt->fetchAll(\PDO::FETCH_ASSOC);

    // Detectar procesos muertos (sin heartbeat en >15s)
    $now = new \DateTimeImmutable('now', new \DateTimeZone('UTC'));
    foreach ($processes as &$p) {
        if ($p['status'] === 'running' && $p['last_heartbeat']) {
            $lastBeat = new \DateTimeImmutable($p['last_heartbeat'], new \DateTimeZone('UTC'));
            $diff = $now->getTimestamp() - $lastBeat->getTimestamp();
            if ($diff > 15) {
                $p['status'] = 'unresponsive';
            }
        }
        if ($p['metadata']) {
            $p['metadata'] = json_decode($p['metadata'], true);
        }
    }

    return ['processes' => $processes];
}

function handleGetOutbox(): array
{
    $pdo = getPdo();
    $status = $_GET['status'] ?? null;
    $limit = min((int) ($_GET['limit'] ?? 50), 200);

    if ($status && in_array($status, ['pending', 'published', 'failed'], true)) {
        $stmt = $pdo->prepare(
            "SELECT TOP ({$limit}) event_id, event_type, source, status, attempts, last_error, created_at, published_at
             FROM event_outbox WHERE status = :status ORDER BY created_at DESC"
        );
        $stmt->execute(['status' => $status]);
    } else {
        $stmt = $pdo->prepare(
            "SELECT TOP ({$limit}) event_id, event_type, source, status, attempts, last_error, created_at, published_at
             FROM event_outbox ORDER BY created_at DESC"
        );
        $stmt->execute();
    }

    return ['events' => $stmt->fetchAll(\PDO::FETCH_ASSOC)];
}

function handleGetOutboxStats(): array
{
    $pdo = getPdo();
    $stmt = $pdo->query("SELECT status, COUNT(*) as total FROM event_outbox GROUP BY status");
    $rows = $stmt->fetchAll(\PDO::FETCH_ASSOC);

    $stats = ['pending' => 0, 'published' => 0, 'failed' => 0];
    foreach ($rows as $row) {
        $stats[$row['status']] = (int) $row['total'];
    }

    return ['stats' => $stats];
}

function handleRetryEvent(string $eventId): array
{
    $pdo = getPdo();

    $stmt = $pdo->prepare(
        "UPDATE event_outbox SET status = 'pending', attempts = 0, last_error = NULL
         WHERE event_id = :id AND status = 'failed'"
    );
    $stmt->execute(['id' => $eventId]);

    if ($stmt->rowCount() === 0) {
        return ['error' => 'Event not found or not in failed status', '_status' => 404];
    }

    return ['message' => 'Event requeued', 'event_id' => $eventId];
}

function handleEventStream(): never
{
    header('Content-Type: text/event-stream');
    header('Cache-Control: no-cache');
    header('Connection: keep-alive');
    header('Access-Control-Allow-Origin: *');

    $pdo = getPdo();
    $lastId = 0;

    // Obtener el último ID como punto de partida
    $stmt = $pdo->query("SELECT MAX(id) as max_id FROM event_log");
    $row = $stmt->fetch(\PDO::FETCH_ASSOC);
    $lastId = (int) ($row['max_id'] ?? 0);

    while (true) {
        $stmt = $pdo->prepare(
            "SELECT id, event_id, event_type, direction, process_name, source, payload_summary, created_at
             FROM event_log WHERE id > :last_id ORDER BY id ASC"
        );
        $stmt->execute(['last_id' => $lastId]);
        $events = $stmt->fetchAll(\PDO::FETCH_ASSOC);

        foreach ($events as $event) {
            $lastId = (int) $event['id'];
            echo "id: {$lastId}\n";
            echo "data: " . json_encode($event) . "\n\n";
            ob_flush();
            flush();
        }

        // También enviar heartbeat cada 5s para mantener la conexión
        if (empty($events)) {
            echo ": heartbeat\n\n";
            ob_flush();
            flush();
        }

        sleep(1);

        if (connection_aborted()) {
            break;
        }
    }

    exit;
}

function handleGetEvents(): array
{
    $pdo = getPdo();
    $limit = min((int) ($_GET['limit'] ?? 50), 200);
    $afterId = $_GET['after_id'] ?? null;

    if ($afterId !== null) {
        $stmt = $pdo->prepare(
            "SELECT TOP ({$limit}) id, event_id, event_type, direction, process_name, source, payload_summary, created_at
             FROM event_log WHERE id > :after_id ORDER BY id ASC"
        );
        $stmt->execute(['after_id' => (int) $afterId]);
    } else {
        $stmt = $pdo->prepare(
            "SELECT TOP ({$limit}) id, event_id, event_type, direction, process_name, source, payload_summary, created_at
             FROM event_log ORDER BY created_at DESC"
        );
        $stmt->execute();
    }

    return ['events' => $stmt->fetchAll(\PDO::FETCH_ASSOC)];
}

function handleGetQueues(): array
{
    $queues = rabbitApiGet('queues');

    return [
        'queues' => array_map(fn ($q) => [
            'name' => $q['name'] ?? '',
            'messages' => $q['messages'] ?? 0,
            'messages_ready' => $q['messages_ready'] ?? 0,
            'messages_unacked' => $q['messages_unacknowledged'] ?? 0,
            'consumers' => $q['consumers'] ?? 0,
            'state' => $q['state'] ?? 'unknown',
        ], $queues),
    ];
}

function handlePurgeQueue(string $queueName): array
{
    $success = rabbitApiDelete("queues/%2F/{$queueName}/contents");

    if (!$success) {
        return ['error' => 'Failed to purge queue', '_status' => 500];
    }

    return ['message' => 'Queue purged', 'queue' => $queueName];
}

function handleWorkerCommand(string $processName, string $command): array
{
    $pdo = getPdo();

    $stmt = $pdo->prepare(
        "INSERT INTO process_control (process_name, command) VALUES (:name, :command)"
    );
    $stmt->execute(['name' => $processName, 'command' => $command]);

    return ['message' => "Command '{$command}' sent to '{$processName}'"];
}

// ═══════════════════════════════════════════════════
// WORKFLOW HANDLERS — pegar al final de index.php
// ═══════════════════════════════════════════════════

function handleGetWorkflows(): array
{
    $pdo = getPdo();
    $stmt = $pdo->query(
        "SELECT name, description, is_active, created_at, updated_at FROM workflow_definitions ORDER BY name"
    );
    $definitions = $stmt->fetchAll(\PDO::FETCH_ASSOC);

    $statsStmt = $pdo->query(
        "SELECT workflow_name, status, COUNT(*) as total
         FROM workflow_instances GROUP BY workflow_name, status"
    );

    $stats = [];
    foreach ($statsStmt->fetchAll(\PDO::FETCH_ASSOC) as $row) {
        $name = $row['workflow_name'];
        if (!isset($stats[$name])) {
            $stats[$name] = ['running' => 0, 'completed' => 0, 'failed' => 0, 'paused' => 0];
        }
        $stats[$name][$row['status']] = (int) $row['total'];
    }

    foreach ($definitions as &$def) {
        $def['stats'] = $stats[$def['name']] ?? ['running' => 0, 'completed' => 0, 'failed' => 0, 'paused' => 0];
    }

    return ['workflows' => $definitions];
}

function handleGetWorkflow(string $name): array
{
    $pdo = getPdo();

    $stmt = $pdo->prepare(
        "SELECT name, description, steps_json, is_active, created_at, updated_at
         FROM workflow_definitions WHERE name = :name"
    );
    $stmt->execute(['name' => $name]);
    $def = $stmt->fetch(\PDO::FETCH_ASSOC);

    if (!$def) {
        return ['error' => 'Workflow not found', '_status' => 404];
    }

    $def['steps'] = json_decode($def['steps_json'], true);
    unset($def['steps_json']);

    $statsStmt = $pdo->prepare(
        "SELECT status, COUNT(*) as total FROM workflow_instances
         WHERE workflow_name = :name GROUP BY status"
    );
    $statsStmt->execute(['name' => $name]);
    $stats = ['running' => 0, 'completed' => 0, 'failed' => 0, 'paused' => 0];
    foreach ($statsStmt->fetchAll(\PDO::FETCH_ASSOC) as $row) {
        $stats[$row['status']] = (int) $row['total'];
    }
    $def['stats'] = $stats;

    return ['workflow' => $def];
}

function handleGetInstances(string $workflowName): array
{
    $pdo = getPdo();
    $status = $_GET['status'] ?? null;
    $limit = min((int) ($_GET['limit'] ?? 50), 200);

    $where = ['workflow_name = :workflow'];
    $params = ['workflow' => $workflowName];

    if ($status && in_array($status, ['running', 'completed', 'failed', 'paused'], true)) {
        $where[] = 'status = :status';
        $params['status'] = $status;
    }

    $whereClause = 'WHERE ' . implode(' AND ', $where);

    $stmt = $pdo->prepare(
        "SELECT TOP ({$limit}) id, workflow_name, status, current_step, error_message,
                started_at, completed_at, updated_at
         FROM workflow_instances {$whereClause} ORDER BY updated_at DESC"
    );
    $stmt->execute($params);

    return ['instances' => $stmt->fetchAll(\PDO::FETCH_ASSOC)];
}

function handleGetInstance(string $instanceId): array
{
    $pdo = getPdo();

    $stmt = $pdo->prepare(
        "SELECT id, workflow_name, status, current_step, input_params, context_data,
                error_message, started_at, completed_at, updated_at
         FROM workflow_instances WHERE id = :id"
    );
    $stmt->execute(['id' => $instanceId]);
    $instance = $stmt->fetch(\PDO::FETCH_ASSOC);

    if (!$instance) {
        return ['error' => 'Instance not found', '_status' => 404];
    }

    $instance['input_params'] = json_decode($instance['input_params'] ?? '{}', true);
    $instance['context_data'] = json_decode($instance['context_data'] ?? '{}', true);

    $logsStmt = $pdo->prepare(
        "SELECT id, step_name, step_type, status, result, attempt, max_retries,
                input_data, output_data, error_message, next_step,
                started_at, completed_at, duration_ms, queue_name, waiting_for
         FROM workflow_step_log WHERE instance_id = :id ORDER BY started_at ASC"
    );
    $logsStmt->execute(['id' => $instanceId]);
    $logs = $logsStmt->fetchAll(\PDO::FETCH_ASSOC);

    foreach ($logs as &$log) {
        $log['input_data'] = $log['input_data'] ? json_decode($log['input_data'], true) : null;
        $log['output_data'] = $log['output_data'] ? json_decode($log['output_data'], true) : null;
        $log['waiting_for'] = $log['waiting_for'] ? json_decode($log['waiting_for'], true) : null;
    }

    $instance['steps'] = $logs;

    return ['instance' => $instance];
}

function handleGetInstanceSteps(string $instanceId): array
{
    $pdo = getPdo();

    $stmt = $pdo->prepare(
        "SELECT id, step_name, step_type, status, result, attempt, max_retries,
                input_data, output_data, error_message, next_step,
                started_at, completed_at, duration_ms, queue_name, waiting_for
         FROM workflow_step_log WHERE instance_id = :id ORDER BY started_at ASC"
    );
    $stmt->execute(['id' => $instanceId]);
    $logs = $stmt->fetchAll(\PDO::FETCH_ASSOC);

    foreach ($logs as &$log) {
        $log['input_data'] = $log['input_data'] ? json_decode($log['input_data'], true) : null;
        $log['output_data'] = $log['output_data'] ? json_decode($log['output_data'], true) : null;
        $log['waiting_for'] = $log['waiting_for'] ? json_decode($log['waiting_for'], true) : null;
    }

    return ['steps' => $logs];
}

function handleRetryInstance(string $instanceId): array
{
    $pdo = getPdo();
    $body = json_decode(file_get_contents('php://input'), true) ?? [];
    $fromStep = $body['from_step'] ?? null;

    $stmt = $pdo->prepare("SELECT id, status, current_step FROM workflow_instances WHERE id = :id");
    $stmt->execute(['id' => $instanceId]);
    $instance = $stmt->fetch(\PDO::FETCH_ASSOC);

    if (!$instance) {
        return ['error' => 'Instance not found', '_status' => 404];
    }

    if ($instance['status'] === 'running') {
        return ['error' => 'Instance is already running', '_status' => 400];
    }
    $stepName = $fromStep ?? $instance['current_step'];

    $updateStmt = $pdo->prepare(
        "UPDATE workflow_instances SET status = 'running', current_step = :step,
                error_message = NULL, completed_at = NULL, updated_at = GETUTCDATE()
         WHERE id = :id"
    );
    $updateStmt->execute(['step' => $stepName, 'id' => $instanceId]);

    return ['message' => 'Instance retrying', 'instance_id' => $instanceId, 'from_step' => $stepName];
}

function handleGetWorkflowStats(): array
{
    $pdo = getPdo();

    $stmt = $pdo->query(
        "SELECT status, COUNT(*) as total FROM workflow_instances GROUP BY status"
    );
    $global = ['running' => 0, 'completed' => 0, 'failed' => 0, 'paused' => 0, 'cancelled' => 0];
    foreach ($stmt->fetchAll(\PDO::FETCH_ASSOC) as $row) {
        $global[$row['status']] = (int) $row['total'];
    }

    $recentStmt = $pdo->query(
        "SELECT COUNT(*) as total FROM workflow_instances
         WHERE started_at > DATEADD(HOUR, -24, GETUTCDATE())"
    );
    $recent = (int) $recentStmt->fetch(\PDO::FETCH_ASSOC)['total'];

    $avgStmt = $pdo->query(
        "SELECT AVG(DATEDIFF(MILLISECOND, started_at, completed_at)) as avg_ms
         FROM workflow_instances WHERE status = 'completed' AND completed_at IS NOT NULL"
    );
    $avgMs = $avgStmt->fetch(\PDO::FETCH_ASSOC)['avg_ms'];

    return [
        'stats' => [
            'global' => $global,
            'last_24h' => $recent,
            'avg_duration_ms' => $avgMs ? (int) $avgMs : null,
        ],
    ];
}