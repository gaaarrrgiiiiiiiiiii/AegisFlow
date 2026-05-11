# AegisFlow

**Scalable Distributed Job Orchestration Engine**

AegisFlow is a high-throughput backend job orchestration platform that reliably processes asynchronous workloads at scale. It accepts jobs through an authenticated HTTP API, distributes them across concurrent workers via Redis Streams, and guarantees exactly-once execution with automatic failure recovery.

---

## Why AegisFlow?

Modern backend systems handle workloads like email dispatch, document processing, payment reconciliation, and ETL pipelines that cannot run synchronously without degrading API responsiveness. Traditional approaches suffer from:

- **Request timeouts** on long-running operations
- **Duplicate execution** from retries and message redelivery
- **Task loss** during worker crashes or network partitions
- **Retry storms** overwhelming downstream services
- **Zero visibility** into job execution state

AegisFlow solves these with a production-grade orchestration layer that decouples API handling from task execution while maintaining strong consistency guarantees.

---

## Architecture

```
┌───────────────────────────────────────────────────────────────────┐
│                         CLIENT REQUEST                           │
│                    (with JWT Bearer Token)                        │
└──────────────────────────┬────────────────────────────────────────┘
                           │
                           ▼
┌──────────────────────────────────────────────────────────────────┐
│                     FastAPI  API  GATEWAY                        │
│                                                                  │
│  POST /tasks ─── validate + auth ─── persist metadata ───┐       │
│  GET  /tasks/{id} ─── query state + attempt history      │       │
│  POST /tasks/replay ─── requeue dead-lettered tasks      │       │
│  GET  /metrics/summary ─── throughput, latency, errors   │       │
│  GET  /audit/offsets ─── stream lag and consumer info     │       │
│  GET  /health/live|ready ─── liveness and readiness      │       │
└──────────────────────────┬───────────────────────────────────────┘
                           │
                           ▼
┌──────────────────────────────────────────────────────────────────┐
│                    REDIS  STREAMS  QUEUE                         │
│                                                                  │
│  ┌─────────────┐    Consumer Group    ┌──────────────────┐       │
│  │  Stream:     │ ──────────────────▶ │  Worker Pool     │       │
│  │  aegisflow:  │    XREADGROUP       │  (N consumers)   │       │
│  │  tasks       │ ◀────────────────── │                  │       │
│  └─────────────┘    XACK on success   └──────────────────┘       │
│                                                                  │
│  ┌──────────────────────────────────────────────────────────┐    │
│  │  Stale Job Reclaimer (XAUTOCLAIM)                        │    │
│  │  Recovers orphaned messages from crashed workers         │    │
│  └──────────────────────────────────────────────────────────┘    │
└──────────────────────────────────────────────────────────────────┘
                           │
                           ▼
┌──────────────────────────────────────────────────────────────────┐
│                    WORKER  EXECUTION  ENGINE                     │
│                                                                  │
│  1. Claim message from stream                                    │
│  2. Check idempotency ledger (skip if already succeeded)         │
│  3. Check circuit breaker (reject if downstream is failing)      │
│  4. Execute pluggable handler                                    │
│  5. Persist result + update ledger atomically                    │
│  6. ACK message (only after durable write)                       │
│                                                                  │
│  On failure:                                                     │
│  ├── Retry with exponential backoff (up to max_retry_attempts)   │
│  └── Route to Dead Letter Queue after exhaustion                 │
└──────────────────────────────────────────────────────────────────┘
                           │
                           ▼
┌──────────────────────────────────────────────────────────────────┐
│                    POSTGRESQL  PERSISTENCE                       │
│                                                                  │
│  tasks ──────────── job metadata, status, payload, result        │
│  task_attempts ──── per-attempt tracking (worker, timestamps)    │
│  idempotency_ledger ── exactly-once enforcement + result cache   │
│  dead_letter_queue ─── poison task retention with reason         │
│  replay_audit ──────── replay history for accountability         │
└──────────────────────────────────────────────────────────────────┘
```

---

## Key Features

### Core Pipeline
- **Task submission API** with client-supplied idempotency keys
- **Redis Streams queueing** with consumer group coordination
- **Async worker pool** with pluggable handler registry
- **PostgreSQL-backed** task lifecycle persistence and attempt history

### Exactly-Once Execution
- Idempotency ledger prevents duplicate business-logic execution
- SHA-256 execution hashing for result integrity verification
- ACK-after-persist guarantees no message loss on worker crash

### Fault Tolerance
- **Exponential backoff retries** with configurable max attempts
- **Circuit breaker** per task type to protect downstream dependencies
- **Dead-letter queue** routing for non-recoverable tasks
- **Stale job reclaimer** using `XAUTOCLAIM` to recover orphaned messages from crashed workers
- **DLQ replay** endpoint to reprocess failed tasks with full audit trail

### Security
- **JWT Bearer authentication** on all task and metrics endpoints
- Token-based identity extraction for audit trails
- Health probes remain unauthenticated for infrastructure monitoring

### Observability
- **GET /metrics/summary** — real-time throughput (ops/min), latency percentiles (P50/P95/P99), error rate, retry count, DLQ depth, active worker count
- **GET /audit/offsets** — stream length, consumer group lag, pending message counts
- Configurable time window for metrics computation

---

## Tech Stack

| Layer | Technology |
|-------|-----------|
| API Framework | FastAPI (async) |
| Message Broker | Redis Streams |
| Database | PostgreSQL |
| ORM | SQLAlchemy 2.0 (async) |
| Migrations | Alembic |
| Authentication | JWT (python-jose) |
| Server | Uvicorn |
| Containerization | Docker + Docker Compose |
| Testing | Pytest + pytest-asyncio |

---

## Quick Start

### Docker (Recommended)

Start PostgreSQL, Redis, API, and Worker:

```bash
docker compose up --build
```

Generate a JWT token (for development):

```python
from app.core.security import create_access_token
token = create_access_token(subject="dev-user")
print(token)
```

Submit a task:

```bash
curl -X POST http://localhost:8000/tasks \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer <YOUR_JWT_TOKEN>" \
  -d '{"task_type":"default","idempotency_key":"demo-1","payload":{"value":42}}'
```

Query task status:

```bash
curl http://localhost:8000/tasks/<task_id> \
  -H "Authorization: Bearer <YOUR_JWT_TOKEN>"
```

View metrics:

```bash
curl http://localhost:8000/metrics/summary?window=15 \
  -H "Authorization: Bearer <YOUR_JWT_TOKEN>"
```

Check health:

```bash
curl http://localhost:8000/health/ready
```

### Local Development

1. Install dependencies:
```bash
pip install -e ".[dev]"
```

2. Create environment file:
```bash
copy .env.example .env
```

3. Apply migrations:
```bash
alembic upgrade head
```

4. Start the API:
```bash
uvicorn app.main:app --reload
```

5. Start the worker (with stale job reclaimer):
```bash
python -m app.workers.main
```

6. Run tests:
```bash
pytest
```

---

## API Reference

### Task Operations (Authenticated)

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/tasks` | Submit a task (idempotent by `idempotency_key`) |
| `GET` | `/tasks/{task_id}` | Retrieve task state and attempt history |
| `POST` | `/tasks/replay` | Replay dead-lettered tasks back into the queue |

### Observability (Authenticated)

| Method | Endpoint | Description |
|--------|----------|-------------|
| `GET` | `/metrics/summary` | Throughput, latency percentiles, error rate, DLQ depth |
| `GET` | `/audit/offsets` | Stream lag, consumer group info, pending counts |

### Infrastructure (Unauthenticated)

| Method | Endpoint | Description |
|--------|----------|-------------|
| `GET` | `/health/live` | Liveness probe |
| `GET` | `/health/ready` | Readiness probe (checks database and Redis) |

---

## Exactly-Once Execution Strategy

Exactly-once in distributed systems is implemented as **exactly-once business effect**:

1. Client supplies an `idempotency_key` per logical operation
2. Worker checks the `idempotency_ledger` before executing the handler
3. If the key exists with a success status → return cached result, skip execution
4. If not present → execute handler, persist result + ledger entry atomically
5. ACK the Redis message only after the durable PostgreSQL write completes

This guarantees that retries, worker crashes, and message redelivery never cause duplicate business-side effects.

---

## Failure Recovery Design

```
Task Failure
    │
    ├── Is error retryable?
    │   ├── YES → Retry with exponential backoff
    │   │         delay = min(base_delay × 2^retry_count, max_delay)
    │   │         Re-enqueue to Redis Streams
    │   │
    │   └── NO → Route to Dead Letter Queue
    │
    ├── Max retries exceeded?
    │   └── YES → Route to Dead Letter Queue
    │
    └── Circuit breaker open?
        └── YES → Route to Dead Letter Queue (protect downstream)
```

### Stale Job Reclamation
When a worker crashes mid-processing, the assigned Redis message remains in the Pending Entries List indefinitely. The **StaleJobReclaimer** runs alongside each worker and periodically:
1. Scans the PEL for messages idle beyond a configurable threshold (default: 60s)
2. Uses `XAUTOCLAIM` to transfer ownership to the current consumer
3. The worker engine automatically reprocesses reclaimed messages

This ensures **zero task loss** even under worker failures.

---

## Configuration

All settings are configurable via environment variables. See [`.env.example`](.env.example) for defaults.

| Variable | Description | Default |
|----------|-------------|---------|
| `DATABASE_URL` | Async PostgreSQL connection string | `postgresql+asyncpg://aegisflow:aegisflow@...` |
| `REDIS_URL` | Redis connection string | `redis://redis:6379/0` |
| `TASK_STREAM_KEY` | Redis stream key for task events | `aegisflow:tasks` |
| `TASK_CONSUMER_GROUP` | Consumer group name | `aegisflow-workers` |
| `WORKER_BATCH_SIZE` | Max messages per worker poll | `20` |
| `MAX_RETRY_ATTEMPTS` | Max retries before DLQ | `3` |
| `RETRY_BASE_DELAY_MS` | Base delay for exponential backoff | `200` |
| `CIRCUIT_BREAKER_FAILURE_THRESHOLD` | Failures before circuit opens | `5` |
| `RECLAIM_INTERVAL_SECONDS` | Stale message scan interval | `30` |
| `RECLAIM_IDLE_THRESHOLD_MS` | Idle time before reclaim | `60000` |
| `JWT_SECRET_KEY` | Secret for JWT signing | (change in production) |
| `JWT_ALGORITHM` | JWT signing algorithm | `HS256` |
| `JWT_EXPIRY_MINUTES` | Token expiry duration | `60` |

---

## Data Model

```
┌─────────────────┐     ┌──────────────────┐
│     tasks       │────▶│  task_attempts    │
│─────────────────│     │──────────────────│
│ task_id (PK)    │     │ attempt_id (PK)  │
│ idempotency_key │     │ task_id (FK)     │
│ task_type       │     │ worker_id        │
│ payload (JSONB) │     │ stream_id        │
│ status          │     │ started_at       │
│ result_payload  │     │ ended_at         │
│ stream_id       │     │ result_code      │
│ created_at      │     │ error_type       │
│ updated_at      │     │ error_message    │
└────────┬────────┘     └──────────────────┘
         │
         ├────────────▶ ┌─────────────────────┐
         │              │ idempotency_ledger   │
         │              │─────────────────────│
         │              │ idempotency_key (PK) │
         │              │ task_id (FK)         │
         │              │ execution_hash       │
         │              │ first_processed_at   │
         │              │ final_status         │
         │              │ result_payload       │
         │              └─────────────────────┘
         │
         ├────────────▶ ┌──────────────────┐
         │              │ dead_letter_queue │
         │              │──────────────────│
         │              │ dlq_id (PK)      │
         │              │ task_id (FK)     │
         │              │ stream_id        │
         │              │ reason           │
         │              │ failed_at        │
         │              │ replayed_at      │
         │              └──────────────────┘
         │
         └────────────▶ ┌──────────────────┐
                        │ replay_audit     │
                        │──────────────────│
                        │ replay_id (PK)   │
                        │ task_id (FK)     │
                        │ requested_by     │
                        │ requested_at     │
                        │ replay_status    │
                        └──────────────────┘
```

---

## Project Structure

```
AegisFlow/
├── app/
│   ├── api/
│   │   ├── routes/
│   │   │   ├── tasks.py          # Task CRUD + replay endpoints
│   │   │   ├── metrics.py        # Observability metrics endpoint
│   │   │   ├── audit.py          # Stream offset audit endpoint
│   │   │   └── health.py         # Liveness and readiness probes
│   │   ├── dependencies.py       # FastAPI dependency injection (auth + services)
│   │   └── router.py             # Central route registration
│   ├── core/
│   │   ├── config.py             # Pydantic settings with env binding
│   │   ├── logging.py            # Logging configuration
│   │   └── security.py           # JWT token creation and validation
│   ├── db/
│   │   ├── base.py               # SQLAlchemy declarative base
│   │   ├── models.py             # Task, TaskAttempt, Ledger, DLQ, Replay models
│   │   └── session.py            # Async session factory and lifecycle
│   ├── queue/
│   │   ├── producer.py           # Redis Streams XADD producer
│   │   ├── redis_client.py       # Redis connection singleton
│   │   └── stream.py             # Consumer group initialization
│   ├── reliability/
│   │   ├── circuit_breaker.py    # Circuit breaker state machine
│   │   └── exceptions.py         # Transient, NonRetryable, CircuitOpen errors
│   ├── schemas/
│   │   └── tasks.py              # Pydantic request/response models
│   ├── services/
│   │   ├── task_service.py       # Task submission, retrieval, replay logic
│   │   └── metrics_service.py    # Metrics computation from DB
│   ├── workers/
│   │   ├── engine.py             # Core worker loop and message processing
│   │   ├── handlers.py           # Pluggable task handler registry
│   │   ├── main.py               # Worker entry point (engine + reclaimer)
│   │   └── reclaimer.py          # Stale job reclaimer (XAUTOCLAIM)
│   └── main.py                   # FastAPI app factory and startup
├── alembic/                      # Database migration scripts
├── tests/                        # Pytest test suite
├── docker-compose.yml            # Local development stack
├── Dockerfile                    # Container build specification
├── pyproject.toml                # Project metadata and dependencies
└── .env.example                  # Environment variable defaults
```

---

## Real-World Use Cases

AegisFlow can power:

- **Payment settlement jobs** — process batch transactions with exactly-once guarantees
- **Document generation** — render PDFs/reports asynchronously without blocking APIs
- **Notification dispatch** — email, SMS, push notifications with retry logic
- **ETL pipelines** — extract, transform, load data across services
- **Order processing** — handle fulfillment workflows with fault tolerance
- **Fraud detection pipelines** — score transactions with circuit-protected external calls

---

## Engineering Challenges Solved

| Challenge | Solution |
|-----------|----------|
| Duplicate execution | PostgreSQL idempotency ledger with execution hashing |
| Worker crash recovery | Redis Streams PEL + XAUTOCLAIM stale job reclaimer |
| Retry storms | Exponential backoff + configurable max attempts + DLQ |
| Downstream dependency failures | Per-task-type circuit breakers |
| Task loss | ACK-after-persist + dead-letter queue with 100% retention |
| Operational visibility | Metrics endpoint with P50/P95/P99 latency + throughput |

---

## License

MIT
