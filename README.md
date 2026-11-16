<div align="center">

# QueueForge

**Background jobs that survive crashes, duplicates and slow workers.**

Submit work over HTTP; QueueForge stores it in PostgreSQL, publishes it through a transactional outbox to Redis, and runs it on workers with retries, timeouts, cancellation and a dead-letter queue.

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-async-009688?logo=fastapi&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-7.4-DC382D?logo=redis&logoColor=white)
![Tests](https://img.shields.io/badge/tests-34%20unit%20%2B%206%20integration-2f7d4f)
![License](https://img.shields.io/badge/license-MIT-lightgrey)

**English** · [Русский](README.ru.md) · [Қазақша](README.kk.md)

</div>

## What it guarantees

| Problem | How QueueForge handles it |
|---|---|
| API crashes between "saved" and "queued" | The job and its outbox event commit in one transaction; a publisher moves outbox events to Redis. |
| Two identical requests at the same moment | A unique `idempotency_key` decides the winner in PostgreSQL; the loser gets the same job with `deduplicated: true`. |
| Two workers pick the same job | The claim is a row-locked state transition in PostgreSQL; each claim gets a fresh `execution_token`, and only its owner may finish the job. |
| A worker dies mid-job | Heartbeats expire, the reaper records the lost attempt and sends the job to retry or the DLQ; the old worker is fenced out. |
| Redis loses a popped item | A reconciliation pass re-publishes due `QUEUED` jobs with `ZADD NX`. |
| A task keeps failing | Exponential backoff with bounded jitter, then the dead-letter queue with an operator requeue. |
| A task hangs or must stop | Per-job `timeout_seconds` and cooperative cancellation of running jobs. |
| Someone wants arbitrary code run | Only task types registered in the application can be submitted. |

## Architecture

```mermaid
flowchart LR
    C["Client"] -->|"POST /api/v1/jobs"| API["FastAPI"]
    API --> PG[("PostgreSQL<br/>jobs + outbox")]
    PG --> OB["Outbox publisher"]
    OB --> RQ[("Redis<br/>ready queues + schedule")]
    S["Scheduler"] --> RQ
    RQ -->|"BZPOPMIN"| W["Workers"]
    W -->|"claim / finish"| PG
    W --> CB["Signed callback"]
    W --> DLQ["Dead-letter queue"]
    API --> SSE["SSE status stream"]
```

## What is new in this version

| What | How it works now |
|---|---|
| Signed callbacks | Set `QUEUEFORGE_CALLBACK_SECRET` and every callback carries `X-QueueForge-Signature: t=<unix>,v1=<hmac-sha256 of "t.body">`, so the receiver can prove the call came from QueueForge. |
| Callbacks stay outside your network | `callback_url` pointing at localhost, private ranges, link-local or cloud metadata (`169.254.169.254`) is refused when the job is submitted. Right before sending, the host is resolved again and refused if it now points inside. Set `QUEUEFORGE_CALLBACK_ALLOW_PRIVATE_NETWORKS=true` for a private compose setup. |
| Clean failure on a bad URL | An invalid callback URL is logged as a failed delivery instead of escaping the worker loop. |

Verifying a callback on the receiving side:

```python
import hashlib, hmac

def verify(body: bytes, header: str, secret: str) -> bool:
    parts = dict(item.split("=", 1) for item in header.split(","))
    expected = hmac.new(secret.encode(), f"{parts['t']}.".encode() + body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, parts["v1"])
```

## Quick start

```bash
docker compose up --build
```

Compose starts PostgreSQL, Redis, the migration job, the API, the outbox publisher, the scheduler and a worker. Copy `.env.example` to `.env` only to override defaults.

- Swagger: `http://localhost:8000/docs`
- Readiness: `http://localhost:8000/api/v1/health/ready`
- Metrics: `http://localhost:8000/api/v1/metrics`

More workers: `docker compose up --build --scale worker=4`.

## Submit a job

```bash
curl -i -X POST http://localhost:8000/api/v1/jobs \
  -H 'Content-Type: application/json' \
  -d '{
    "type": "generate_report",
    "payload": {"customer_id": 421},
    "priority": 5,
    "max_retries": 3,
    "timeout_seconds": 60,
    "idempotency_key": "report-customer-421",
    "callback_url": "https://hooks.example.com/queueforge"
  }'
```

```json
{
  "id": "9e6d61e4-528b-4d76-84b0-8063c6101c78",
  "status": "queued",
  "created_at": "2026-08-19T10:00:00Z",
  "queue_name": "default",
  "deduplicated": false
}
```

Follow it live: `curl -N http://localhost:8000/api/v1/jobs/<JOB_ID>/events`. Cancel it: `POST /api/v1/jobs/<JOB_ID>/cancel`.

### Demo task types

| Type | Payload | What it shows |
|---|---|---|
| `echo` | `{"message": "hello"}` | Returns the payload |
| `slow_task` | `{"seconds": 3}` | Timeouts and cancellation |
| `unstable_task` | `{"fail_until_attempt": 2}` | Fails on attempts 1 and 2, succeeds on 3; deterministic |

## Job states

```mermaid
stateDiagram-v2
    [*] --> QUEUED
    [*] --> SCHEDULED
    QUEUED --> RUNNING
    SCHEDULED --> RUNNING
    RUNNING --> COMPLETED
    RUNNING --> RETRYING
    RETRYING --> RUNNING
    RUNNING --> FAILED
    RUNNING --> DEAD_LETTER
    RETRYING --> DEAD_LETTER
    QUEUED --> CANCELLED
    SCHEDULED --> CANCELLED
    RETRYING --> CANCELLED
    RUNNING --> CANCELLED
```

Terminal states never go back to `RUNNING` through the state machine. Requeueing from the DLQ is an explicit operator action that resets the retry budget.

## Queues and delivery

- Ready queues are Redis sorted sets (`queueforge:queue:critical`, `:default`, `:low`). The score combines priority and arrival time: higher priority first, FIFO inside a priority.
- Workers block on `BZPOPMIN`, so an idle queue costs no CPU.
- Delayed and retry jobs wait in `queueforge:schedule`; a Lua script moves due members atomically into their ready queue.
- Delivery is at least once. The sorted-set member is the job ID, so publishing the same outbox event twice is harmless.
- Retry delay: `min(base * 2^retry, max)` with ±10% jitter by default (1 s base, 60 s cap).

## Idempotency under a race

A naive `if not exists(key): create(key)` lets two requests both pass the check. QueueForge inserts with a unique constraint inside a transaction, catches `IntegrityError`, and returns the winner's job to the loser. Only the winning transaction writes an outbox row. `tests/integration/test_idempotency.py` fires eight concurrent submissions and checks there is one job and one outbox row.

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `QUEUEFORGE_API_KEY` | empty | When set, mutating endpoints require `X-API-Key` |
| `QUEUEFORGE_RETRY_BASE_DELAY_SECONDS` | `1.0` | First retry delay |
| `QUEUEFORGE_RETRY_MAX_DELAY_SECONDS` | `60.0` | Retry delay cap |
| `QUEUEFORGE_WORKER_LOST_AFTER_SECONDS` | `30.0` | Heartbeat age after which a worker is considered lost |
| `QUEUEFORGE_CALLBACK_MAX_ATTEMPTS` | `3` | Callback delivery attempts |
| `QUEUEFORGE_CALLBACK_SECRET` | empty | HMAC secret for `X-QueueForge-Signature` |
| `QUEUEFORGE_CALLBACK_ALLOW_PRIVATE_NETWORKS` | `false` | Allow callbacks to internal addresses |

The full list is in `.env.example`.

## Run without Docker

```bash
python -m venv .venv
python -m pip install -e ".[dev]"
alembic upgrade head
uvicorn app.main:app --reload
queueforge outbox        # each in its own terminal
queueforge scheduler
queueforge worker
```

## Observability

`/api/v1/health/live`, `/api/v1/health/ready` (PostgreSQL and Redis), `/api/v1/metrics` and `/api/v1/workers`. Metrics cover accepted jobs, outcomes, retries, latency, callback outcomes (including `blocked`), heartbeats and the outbox. Logs are JSON.

## Tests

```bash
pytest tests/unit                       # 34 tests, no services
pytest -m integration tests/integration  # 6 tests on PostgreSQL + Redis
ruff check .
```

CI provisions PostgreSQL and Redis, migrates the schema and runs everything with coverage.

## Project layout

```text
app/
├── api/          routes and dependencies
├── callbacks/    callback dispatcher, URL safety and signing
├── core/         config, state machine, metrics, logging, security
├── database/     models and repositories
├── queue/        producer, consumer, outbox publisher, DLQ
├── scheduler/    scheduler and reconciler
├── services/     job service and retry policy
├── tasks/        registered task handlers
└── workers/      worker loop, executor, heartbeat, reaper
alembic/          migrations
docs/             architecture, reliability, API examples
tests/            unit and integration tests
```

Deeper notes: [ARCHITECTURE](docs/ARCHITECTURE.md), [RELIABILITY](docs/RELIABILITY.md), [API examples](docs/API_EXAMPLES.md).

## Non-goals

QueueForge does not run user-supplied code and does not try to reproduce every Celery feature. It shows the reliability decisions a full framework usually hides.

## Author

Built by [Koncha Artyom](https://github.com/artyom129). Open to freelance backend work.

## License

[MIT](LICENSE)
