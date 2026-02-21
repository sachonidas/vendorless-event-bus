# Vendorless Event Bus — PoC

A Proof of Concept for a **vendor-agnostic, framework-free event-driven architecture** in pure PHP. It demonstrates how to build distributed systems with event publishing/consuming, the outbox pattern, workflow orchestration, and fiber-based concurrency — all without framework dependencies.

> **This is a PoC / learning project.** It is not intended for production use as-is, but rather to explore patterns and trade-offs in event-driven design.

## Why?

Most event-driven examples are tightly coupled to a specific framework or broker. This project proves that with clean interfaces (ports & adapters), you can:

- Swap **RabbitMQ** for Redis Streams, Kafka, or any other broker with zero changes to business logic.
- Replace **SQL Server** with PostgreSQL, MySQL, or any other store.
- Keep the core domain completely infrastructure-agnostic.

The only runtime dependency beyond PHP itself is `php-amqplib`.

## Architecture

```
┌─────────────────┐     ┌──────────────┐     ┌───────────────────┐
│  order-service   │     │              │     │  billing-service   │
│  (publisher)     │────>│   RabbitMQ   │────>│  (consumer)        │
│                  │     │              │     └───────────────────┘
│  Outbox → Relay  │     │  Exchange:   │
│  (SQL Server)    │     │  topic       │     ┌───────────────────┐
└─────────────────┘     │              │────>│ notification-svc   │
                         │              │     │ (consumer)         │
                         └──────────────┘     └───────────────────┘
```

One event, multiple independent consumers — each with its own queue.

## Key Patterns

- **Outbox Pattern** — Events are written to a DB table in the same transaction as the business data, then a relay process publishes them to the broker. This guarantees at-least-once delivery without distributed transactions.
- **Hexagonal Architecture** — Core interfaces (`EventPublisher`, `EventSubscriber`, `EventStorageInterface`) are decoupled from their implementations (`RabbitMQ`, `PDO`, `InMemory`).
- **Middleware Pipeline** — Composable cross-cutting concerns (logging, retries with exponential backoff).
- **Workflow Engine** — Declarative step graphs with sync steps, async queue steps, and wait/barrier steps. Includes retry policies and persistent state.
- **Fiber-based Concurrency** — The scheduler runs relay + workers as lightweight PHP Fibers (no external threading libraries).

## Tech Stack

| Component | Technology |
|-----------|-----------|
| Language | PHP 8.3 |
| Broker | RabbitMQ 3 (topic exchange, DLX) |
| Database | SQL Server 2022 |
| Concurrency | Native PHP Fibers |
| Containerization | Docker Compose |
| External libs | `php-amqplib/php-amqplib` (only dependency) |

## Project Structure

```
├── bin/
│   ├── scheduler.php          # Main process: relay + workers (Fibers)
│   ├── worker.php             # Standalone consumer
│   ├── create-order.php       # Demo: create order + outbox event
│   └── test-workflow.php      # Workflow engine demo
├── src/
│   ├── Event/                 # DomainEvent, EventEnvelope, Serializer
│   ├── Bus/                   # EventPublisher & EventSubscriber interfaces
│   ├── Store/                 # Outbox: EventStorageInterface, PdoEventStore
│   ├── Adapter/
│   │   ├── RabbitMQ/          # Publisher, Subscriber, Connection
│   │   └── InMemory/          # In-memory adapter for testing
│   ├── Middleware/             # Logging, Retry (exponential backoff)
│   ├── Workflow/              # Engine, Steps, RetryPolicy, Context
│   └── Process/               # ProcessManager (Fibers), ProcessRepository
├── api/
│   ├── public/index.php       # REST API (no framework)
│   └── routes.php
├── infra/
│   ├── Dockerfile             # PHP 8.3 + sqlsrv + sockets
│   ├── entrypoint.sh
│   └── init.sql               # Database schema (T-SQL)
├── docker-compose.yml
└── composer.json
```

## Getting Started

### Prerequisites

- Docker and Docker Compose

### Run

```bash
docker compose up -d --build
```

Wait ~30 seconds for SQL Server and RabbitMQ to become healthy, then verify:

```bash
docker compose ps
```

### Create a test order

```bash
docker compose exec app php bin/create-order.php
```

The relay (running inside the scheduler) picks up the event from the outbox and publishes it to RabbitMQ. Consumers process it independently.

### Test resilience (broker failure)

```bash
# Stop RabbitMQ
docker compose stop rabbitmq

# Create orders — they accumulate in the outbox
docker compose exec app php bin/create-order.php
docker compose exec app php bin/create-order.php

# Restart RabbitMQ — the relay catches up automatically
docker compose start rabbitmq
```

### Run a workflow

```bash
docker compose exec app php bin/test-workflow.php
```

## REST API

Available at `http://localhost:8080` when the `api` service is running.

| Endpoint | Description |
|----------|-------------|
| `GET /api/status` | Process health status |
| `GET /api/outbox` | Pending outbox events |
| `POST /api/outbox/{id}/retry` | Retry a failed event |
| `GET /api/events` | Event log |
| `GET /api/events/live` | SSE stream (real-time) |
| `GET /api/queues` | RabbitMQ queue info |
| `POST /api/workers/{name}/{cmd}` | Control workers (start/stop/restart) |
| `GET /api/workflows` | Workflow instances |

## RabbitMQ Management UI

Open http://localhost:15672 — credentials: `guest` / `guest`.

## Switching Brokers

To replace RabbitMQ with, say, Redis Streams:

1. Create `Adapter/Redis/RedisPublisher.php` implementing `EventPublisher`
2. Create `Adapter/Redis/RedisSubscriber.php` implementing `EventSubscriber`
3. Update the instantiation in your entry point
4. **Zero changes** to business logic or event handlers

## Teardown

```bash
docker compose down -v
```

## License

This project is a Proof of Concept for educational and exploratory purposes.
