<?php

declare(strict_types=1);

namespace Sacha\VendorlessEventBus\Process;

/**
 * Process Manager — gestiona relay + workers con Fibers.
 *
 * Ejecuta múltiples tareas en un único proceso PHP usando
 * concurrencia cooperativa. Cada tarea es un Fiber que cede
 * el control con $suspend().
 *
 * Escribe el estado en process_status y lee comandos de
 * process_control para arrancar/parar tareas desde el dashboard.
 */
final class ProcessManager
{
    /** @var array<string, \Fiber> */
    private array $fibers = [];

    /** @var array<string, callable> */
    private array $taskFactories = [];

    private bool $running = false;

    /** @var array<string, array{status: string, errors: int, eventsCount: int}> */
    private array $taskStatus = [];

    private ?ProcessRepository $repository = null;

    private float $lastHeartbeat = 0;
    private float $lastCommandCheck = 0;
    private float $heartbeatInterval = 5.0;
    private float $commandCheckInterval = 2.0;

    public function setRepository(ProcessRepository $repository): void
    {
        $this->repository = $repository;
    }

    /**
     * Registra una tarea.
     *
     * @param string $name Nombre identificativo
     * @param callable $task function(callable $suspend, ProcessManager $manager): void
     */
    public function addTask(string $name, callable $task): void
    {
        $this->taskFactories[$name] = $task;
        $this->taskStatus[$name] = [
            'status' => 'pending',
            'errors' => 0,
            'eventsCount' => 0,
        ];
    }

    /**
     * Incrementa el contador de eventos de una tarea.
     */
    public function incrementEvents(string $taskName): void
    {
        if (isset($this->taskStatus[$taskName])) {
            $this->taskStatus[$taskName]['eventsCount']++;
        }
    }

    /**
     * Incrementa el contador de errores de una tarea.
     */
    public function incrementErrors(string $taskName): void
    {
        if (isset($this->taskStatus[$taskName])) {
            $this->taskStatus[$taskName]['errors']++;
        }
    }

    /**
     * Acceso al repositorio desde las tareas.
     */
    public function getRepository(): ?ProcessRepository
    {
        return $this->repository;
    }

    /**
     * Las tareas llaman esto para saber si deben parar.
     */
    public function shouldStop(string $taskName): bool
    {
        return !$this->running
            || ($this->taskStatus[$taskName]['status'] ?? '') === 'stopping';
    }

    /**
     * Ejecuta todas las tareas registradas.
     */
    public function run(): void
    {
        $this->running = true;
        $this->setupSignalHandlers();

        $this->log("Iniciando ProcessManager con " . count($this->taskFactories) . " tarea(s)");

        // Crear y arrancar Fibers
        foreach ($this->taskFactories as $name => $task) {
            $this->startFiber($name, $task);
        }

        // Loop principal
        while ($this->running) {
            if (function_exists('pcntl_signal_dispatch')) {
                pcntl_signal_dispatch();
            }

            $allTerminated = true;

            foreach ($this->fibers as $name => $fiber) {
                if ($fiber->isTerminated()) {
                    if ($this->taskStatus[$name]['status'] === 'running') {
                        $this->taskStatus[$name]['status'] = 'stopped';
                        $this->reportStatus($name);
                    }
                    continue;
                }

                $allTerminated = false;

                if ($fiber->isSuspended()) {
                    try {
                        $fiber->resume();
                    } catch (\Throwable $e) {
                        $this->taskStatus[$name]['status'] = 'error';
                        $this->taskStatus[$name]['errors']++;
                        $this->log("[{$name}] Error: {$e->getMessage()}");
                        $this->reportStatus($name);
                    }
                }
            }

            // Heartbeat periódico
            $now = microtime(true);
            if ($now - $this->lastHeartbeat >= $this->heartbeatInterval) {
                $this->sendHeartbeats();
                $this->lastHeartbeat = $now;
            }

            // Comprobar comandos del dashboard
            if ($now - $this->lastCommandCheck >= $this->commandCheckInterval) {
                $this->checkCommands();
                $this->lastCommandCheck = $now;
            }

            if ($allTerminated) {
                $this->log("Todas las tareas han terminado");
                break;
            }

            usleep(1_000); // 1ms
        }

        // Marcar todo como stopped
        foreach ($this->taskStatus as $name => $status) {
            $this->taskStatus[$name]['status'] = 'stopped';
            $this->reportStatus($name);
        }

        $this->log("ProcessManager detenido");
    }

    public function stop(): void
    {
        $this->running = false;
    }

    public function isRunning(): bool
    {
        return $this->running;
    }

    /**
     * @return array<string, array{status: string, errors: int, eventsCount: int}>
     */
    public function status(): array
    {
        return $this->taskStatus;
    }

    // ── Fiber management ──────────────────────────

    private function startFiber(string $name, callable $task): void
    {
        $manager = $this;

        $this->fibers[$name] = new \Fiber(function () use ($name, $task, $manager) {
            $suspend = function () {
                \Fiber::suspend();
            };

            try {
                $manager->taskStatus[$name]['status'] = 'running';
                $manager->reportStatus($name);
                $manager->log("[{$name}] Arrancado");
                $task($suspend, $manager);
            } catch (\Throwable $e) {
                $manager->taskStatus[$name]['status'] = 'error';
                $manager->taskStatus[$name]['errors']++;
                $manager->log("[{$name}] Error fatal: {$e->getMessage()}");
                $manager->reportStatus($name);
            }
        });

        try {
            $this->fibers[$name]->start();
        } catch (\Throwable $e) {
            $this->log("[{$name}] Error al arrancar: {$e->getMessage()}");
        }
    }

    private function stopFiber(string $name): void
    {
        if (isset($this->fibers[$name]) && !$this->fibers[$name]->isTerminated()) {
            $this->taskStatus[$name]['status'] = 'stopping';
            $this->log("[{$name}] Marcado para parar");
        }
    }

    private function restartFiber(string $name): void
    {
        $this->log("[{$name}] Reiniciando...");
        $this->taskStatus[$name] = [
            'status' => 'pending',
            'errors' => 0,
            'eventsCount' => 0,
        ];

        if (isset($this->taskFactories[$name])) {
            $this->startFiber($name, $this->taskFactories[$name]);
        }
    }

    // ── DB communication ──────────────────────────

    private function sendHeartbeats(): void
    {
        if ($this->repository === null) {
            return;
        }

        $memory = round(memory_get_usage(true) / 1024 / 1024, 1);

        foreach ($this->taskStatus as $name => $status) {
            if ($status['status'] === 'running') {
                try {
                    $metadata = json_encode([
                        'memory_mb' => $memory,
                        'pid' => getmypid(),
                    ]);

                    $this->repository->heartbeat(
                        $name,
                        $status['errors'],
                        $status['eventsCount'],
                        $metadata,
                    );
                } catch (\Throwable) {
                    // No fallar por error de heartbeat
                }
            }
        }
    }

    private function reportStatus(string $name): void
    {
        if ($this->repository === null) {
            return;
        }

        try {
            $status = $this->taskStatus[$name];
            $this->repository->upsertStatus(
                $name,
                $status['status'],
                $status['errors'],
                $status['eventsCount'],
            );
        } catch (\Throwable) {
            // No fallar por error de reporte
        }
    }

    private function checkCommands(): void
    {
        if ($this->repository === null) {
            return;
        }

        try {
            $commands = $this->repository->pendingCommands();

            foreach ($commands as $cmd) {
                $name = $cmd['process_name'];
                $command = $cmd['command'];

                $this->log("[command] {$command} → {$name}");

                match ($command) {
                    'stop' => $this->stopFiber($name),
                    'start' => $this->restartFiber($name),
                    'restart' => $this->restartFiber($name),
                    default => $this->log("[command] Comando desconocido: {$command}"),
                };

                $this->repository->markCommandExecuted((int) $cmd['id']);
            }
        } catch (\Throwable) {
            // No fallar por error de comandos
        }
    }

    // ── Utilities ─────────────────────────────────

    private function setupSignalHandlers(): void
    {
        if (!function_exists('pcntl_signal')) {
            return;
        }

        pcntl_signal(SIGTERM, function () {
            $this->log("SIGTERM recibido, parando...");
            $this->stop();
        });

        pcntl_signal(SIGINT, function () {
            $this->log("SIGINT recibido, parando...");
            $this->stop();
        });
    }

    private function log(string $message): void
    {
        $timestamp = (new \DateTimeImmutable())->format('H:i:s.v');
        echo "[{$timestamp}] [ProcessManager] {$message}" . PHP_EOL;
    }
}