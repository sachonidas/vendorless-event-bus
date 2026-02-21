-- Crear la base de datos si no existe
IF NOT EXISTS (SELECT name FROM sys.databases WHERE name = N'event_bus')
BEGIN
    CREATE DATABASE event_bus;
END
GO

USE event_bus;
GO

-- ════════════════════════════════════════════════════
-- Tabla outbox para el patrón Outbox (ya existente)
-- ════════════════════════════════════════════════════
IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = 'event_outbox')
BEGIN
CREATE TABLE event_outbox (
                              event_id        VARCHAR(36)     NOT NULL PRIMARY KEY,
                              event_type      VARCHAR(255)    NOT NULL,
                              routing_key     VARCHAR(255)    NOT NULL,
                              payload         NVARCHAR(MAX)   NOT NULL,
                              source          VARCHAR(100)    NOT NULL,
                              status          VARCHAR(20)     NOT NULL DEFAULT 'pending',
                              attempts        INT             NOT NULL DEFAULT 0,
                              last_error      NVARCHAR(MAX)   NULL,
                              created_at      DATETIME2       NOT NULL DEFAULT GETUTCDATE(),
                              published_at    DATETIME2       NULL
);

CREATE INDEX idx_outbox_status_created ON event_outbox (status, created_at);
CREATE INDEX idx_outbox_source ON event_outbox (source);
END
GO

-- ════════════════════════════════════════════════════
-- Tabla de ejemplo: orders
-- ════════════════════════════════════════════════════
IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = 'orders')
BEGIN
CREATE TABLE orders (
                        id              VARCHAR(36)     NOT NULL PRIMARY KEY,
                        customer_email  VARCHAR(255)    NOT NULL,
                        total           DECIMAL(10,2)   NOT NULL,
                        status          VARCHAR(20)     NOT NULL DEFAULT 'pending',
                        created_at      DATETIME2       NOT NULL DEFAULT GETUTCDATE(),
                        completed_at    DATETIME2       NULL
);
END
GO

-- ════════════════════════════════════════════════════
-- Estado de los procesos (ProcessManager escribe aquí)
-- ════════════════════════════════════════════════════
IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = 'process_status')
BEGIN
CREATE TABLE process_status (
                                process_name    VARCHAR(100)    NOT NULL PRIMARY KEY,
                                status          VARCHAR(20)     NOT NULL DEFAULT 'stopped',
                                last_heartbeat  DATETIME2       NOT NULL DEFAULT GETUTCDATE(),
                                errors          INT             NOT NULL DEFAULT 0,
                                events_count    INT             NOT NULL DEFAULT 0,
                                metadata        NVARCHAR(MAX)   NULL,
                                started_at      DATETIME2       NULL,
                                stopped_at      DATETIME2       NULL
);
END
GO

-- ════════════════════════════════════════════════════
-- Comandos para controlar procesos (Dashboard escribe,
-- ProcessManager lee y ejecuta)
-- ════════════════════════════════════════════════════
IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = 'process_control')
BEGIN
CREATE TABLE process_control (
                                 id              INT             IDENTITY(1,1) PRIMARY KEY,
                                 process_name    VARCHAR(100)    NOT NULL,
                                 command         VARCHAR(20)     NOT NULL,  -- start, stop, restart
                                 created_at      DATETIME2       NOT NULL DEFAULT GETUTCDATE(),
                                 executed_at     DATETIME2       NULL
);

CREATE INDEX idx_control_pending ON process_control (executed_at, created_at)
    WHERE executed_at IS NULL;
END
GO

-- ════════════════════════════════════════════════════
-- Log de eventos (publicados y consumidos)
-- Para el stream en tiempo real y el histórico
-- ════════════════════════════════════════════════════
IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = 'event_log')
BEGIN
CREATE TABLE event_log (
                           id              INT             IDENTITY(1,1) PRIMARY KEY,
                           event_id        VARCHAR(36)     NOT NULL,
                           event_type      VARCHAR(255)    NOT NULL,
                           direction       VARCHAR(20)     NOT NULL,  -- published, consumed
                           process_name    VARCHAR(100)    NOT NULL,
                           source          VARCHAR(100)    NULL,
                           payload_summary NVARCHAR(500)   NULL,
                           created_at      DATETIME2       NOT NULL DEFAULT GETUTCDATE()
);

CREATE INDEX idx_log_created ON event_log (created_at DESC);
CREATE INDEX idx_log_event_id ON event_log (event_id);
CREATE INDEX idx_log_direction ON event_log (direction, created_at DESC);
END
GO

PRINT 'Database event_bus initialized successfully with all tables.';
GO


-- ════════════════════════════════════════════════════
-- WORKFLOW ENGINE TABLES
-- Añadir al final del init.sql existente
-- ════════════════════════════════════════════════════

-- Registro de workflows disponibles
IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = 'workflow_definitions')
BEGIN
CREATE TABLE workflow_definitions (
                                      name            VARCHAR(100)    NOT NULL PRIMARY KEY,
                                      description     NVARCHAR(500)   NULL,
                                      steps_json      NVARCHAR(MAX)   NOT NULL,  -- Definición de pasos serializada
                                      is_active       BIT             NOT NULL DEFAULT 1,
                                      created_at      DATETIME2       NOT NULL DEFAULT GETUTCDATE(),
                                      updated_at      DATETIME2       NOT NULL DEFAULT GETUTCDATE()
);
END
GO

-- Cada ejecución concreta de un workflow
IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = 'workflow_instances')
BEGIN
CREATE TABLE workflow_instances (
                                    id              VARCHAR(36)     NOT NULL PRIMARY KEY,
                                    workflow_name   VARCHAR(100)    NOT NULL,
                                    status          VARCHAR(20)     NOT NULL DEFAULT 'running',
    -- running, completed, failed, paused, cancelled
                                    current_step    VARCHAR(100)    NULL,
                                    input_params    NVARCHAR(MAX)   NULL,  -- JSON: parámetros iniciales
                                    context_data    NVARCHAR(MAX)   NULL,  -- JSON: datos acumulados entre pasos
                                    error_message   NVARCHAR(MAX)   NULL,
                                    started_at      DATETIME2       NOT NULL DEFAULT GETUTCDATE(),
                                    completed_at    DATETIME2       NULL,
                                    updated_at      DATETIME2       NOT NULL DEFAULT GETUTCDATE(),

                                    CONSTRAINT fk_instance_workflow
                                        FOREIGN KEY (workflow_name) REFERENCES workflow_definitions(name)
);

CREATE INDEX idx_instance_status ON workflow_instances (status);
CREATE INDEX idx_instance_workflow ON workflow_instances (workflow_name, status);
CREATE INDEX idx_instance_updated ON workflow_instances (updated_at DESC);
END
GO

-- Log de cada paso ejecutado
IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = 'workflow_step_log')
BEGIN
CREATE TABLE workflow_step_log (
                                   id              INT             IDENTITY(1,1) PRIMARY KEY,
                                   instance_id     VARCHAR(36)     NOT NULL,
                                   step_name       VARCHAR(100)    NOT NULL,
                                   step_type       VARCHAR(20)     NOT NULL DEFAULT 'step',
    -- step, queue_step, wait_step
                                   status          VARCHAR(20)     NOT NULL DEFAULT 'running',
    -- pending, running, completed, failed, skipped, waiting, retrying
                                   result          VARCHAR(10)     NULL,  -- ok, nok
                                   attempt         INT             NOT NULL DEFAULT 1,
                                   max_retries     INT             NOT NULL DEFAULT 0,
                                   input_data      NVARCHAR(MAX)   NULL,  -- JSON
                                   output_data     NVARCHAR(MAX)   NULL,  -- JSON
                                   error_message   NVARCHAR(MAX)   NULL,
                                   next_step       VARCHAR(100)    NULL,  -- Qué paso sigue (ok o nok path)
                                   started_at      DATETIME2       NOT NULL DEFAULT GETUTCDATE(),
                                   completed_at    DATETIME2       NULL,
                                   duration_ms     INT             NULL,
                                   queue_name      VARCHAR(100)    NULL,  -- Solo para QueueSteps
                                   waiting_for     NVARCHAR(MAX)   NULL,  -- Solo para WaitSteps: JSON array de steps

                                   CONSTRAINT fk_step_instance
                                       FOREIGN KEY (instance_id) REFERENCES workflow_instances(id)
);

CREATE INDEX idx_step_instance ON workflow_step_log (instance_id, started_at);
CREATE INDEX idx_step_status ON workflow_step_log (status);
CREATE INDEX idx_step_queue ON workflow_step_log (queue_name, status)
    WHERE queue_name IS NOT NULL;
END
GO

PRINT 'Workflow engine tables created successfully.';
GO