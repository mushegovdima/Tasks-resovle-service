# TasksHighLoadService

Asynchronous service for long-running calculations by predefined model types.

The client sends a calculation request, receives a task ID, and computation is executed asynchronously by worker nodes.

## Service Idea

The system is built as an asynchronous computation platform:

- API accepts a calculation request.
- Request is published to Kafka tasks topic.
- Task and initial status are persisted in PostgreSQL.
- Worker pool executes the selected model type (currently stub behavior).
- Duplicate protection is applied through Redis processed marker (`SET NX EX` after successful execution).
- Worker writes status transitions to PostgreSQL as status history.
- Processing result is committed in Kafka after successful completion.
- Panic inside task execution is recovered and converted to failed status.

## Current Architecture

```
Client
    -> REST API (/api/v1/tasks)
    -> REST API (/api/v1/tasks/{id})
    -> PostgreSQL (tasks, task_status)
    -> Kafka topic: tasks
    -> Worker pool
    -> Processing
    -> Redis processed marker (SET NX EX)
    -> PostgreSQL status updates (in_progress/completed/failed)
    -> Kafka commit
```

## Available Calculation Model Types

The current service supports selecting one of existing variants via `type`:

- `email`
- `data_processing`

Any other value falls back to default processing path.

## API

### Health

- `GET /health`

### Create Calculation Task

- `POST /api/v1/tasks`
- Body:

```json
{
    "type": "data_processing",
    "payload": {
        "dataset_id": "A-42",
        "precision": "high"
    }
}
```

- Response: created `task_id` (UUID string).

Example response:

```json
{
    "task_id": "018f3cc7-7fc8-7c8c-ae53-77f3cd5059d7"
}
```

### Get Task And Current Status

- `GET /api/v1/tasks/{id}`

Returns task payload and full status history.

Example response:

```json
{
    "task": {
        "id": "018f3cc7-7fc8-7c8c-ae53-77f3cd5059d7",
        "type": "data_processing",
        "payload": {
            "dataset_id": "A-42",
            "precision": "high"
        },
        "created_at": "2026-03-09T10:00:00Z"
    },
    "status": [
        {
            "task_id": "018f3cc7-7fc8-7c8c-ae53-77f3cd5059d7",
            "status": 0,
            "timestamp": "2026-03-09T10:00:00Z",
            "message": "pending"
        },
        {
            "task_id": "018f3cc7-7fc8-7c8c-ae53-77f3cd5059d7",
            "status": 1,
            "timestamp": "2026-03-09T10:00:01Z",
            "message": "in_progress"
        },
        {
            "task_id": "018f3cc7-7fc8-7c8c-ae53-77f3cd5059d7",
            "status": 2,
            "timestamp": "2026-03-09T10:00:03Z",
            "message": "completed"
        }
    ]
}
```

Status codes:

- `0` = pending
- `1` = in_progress
- `2` = completed
- `3` = failed

## Execution Model

Current execution logic is intentionally simple and acts as a placeholder.

- `email`, `report`, `data_processing` simulate long-running computation with `sleep`.
- Unknown `type` falls back to default simulated processing.
- This keeps orchestration/infrastructure stable while model logic is still evolving.

## Idempotency Strategy

- Worker first checks if task is already marked as processed in Redis.
- If marker exists, duplicate message is skipped and committed.
- After successful processing, worker writes processed marker via `SET NX EX`.
- This strategy protects from re-processing after failures that happen after execution.

## Configuration

Main environment variables:

- `API_ADDRESS`
- `KAFKA_BROKERS`
- `KAFKA_TASKS_TOPIC`
- `KAFKA_CONSUMER_GROUP`
- `REDIS_CONNECTION`
- `REDIS_TASK_LOCK_TTL`
- `PG_CONNECTION`
- `WORKER_POOL_SIZE`

Config is loaded from `debug.env` and `.env`.

## Database Schema

Migrations are managed via [bun/migrate](https://bun.uptrace.dev/guide/migrations.html) and embedded SQL files.

Migration files: `internal/db/migrations/*.up.sql` / `*.down.sql`.

Files are discovered automatically by timestamp prefix (`YYYYMMDDHHMMSS_name.up.sql`).

To add a new migration, create a pair of files:

```
internal/db/migrations/20260201000000_add_column.up.sql
internal/db/migrations/20260201000000_add_column.down.sql
```

Bun tracks applied migrations in `bun_migrations` and `bun_migration_locks` tables (created automatically on first run).

Tables:

- `tasks`: `id`, `type`, `payload`, `created_at`
- `task_status`: `id`, `task_id`, `status`, `timestamp`, `message`

## Kafka Topic Setup

Before starting API/worker, create tasks topic in Kafka.

Topic name must match `KAFKA_TASKS_TOPIC` from your env (default: `tasks`).

Example:

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic tasks --partitions 3 --replication-factor 1
```

Verify topic exists:

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --list
```

## Run

Apply migrations (run once before first start or after adding new migrations):

```bash
go run ./cmd/migrator/main.go up
```

Check migration status:

```bash
go run ./cmd/migrator/main.go status
```

Rollback last migration group:

```bash
go run ./cmd/migrator/main.go rollback
```

Run API:

```bash
go run ./cmd/api/main.go
```

Run Worker:

```bash
go run ./cmd/worker/main.go
```

## Tech Stack

- Go
- Gin
- Apache Kafka
- Redis
- PostgreSQL
- Bun (DB layer)

## Roadmap

### Stage 1: Reliability Baseline
- Add retry policy and dead-letter flow for failed tasks.

### Stage 2: Callback Notifications
- Persist callback delivery attempts and final delivery state.

### Stage 3: API and Developer Experience

- Add filtering endpoint for tasks by status and time range.

### Stage 4: Operations and Observability

- Add Prometheus metrics (task latency, success/failure ratio, queue lag).
- Add alerting recommendations for backlog growth and callback failures.

