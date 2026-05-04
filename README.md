# ERP Accounts Receivable Reconciliation Engine

A workflow engine that processes AR records through a four-stage reconciliation pipeline: **Ingest → Match → Validate → Route**. Each stage is a Celery task backed by PostgreSQL for state and Redis as the message broker. The pipeline is idempotent — if a worker crashes mid-run, a Beat-scheduled task detects the stall and re-enqueues from the last completed stage.

---

## Architecture

```
Client
  │
  ▼
FastAPI (port 8000)
  │   POST /reconcile/single|batch  ──► PostgreSQL (workflow_runs)
  │   GET  /runs, /runs/{id}                   │
  │   POST /runs/{id}/retry                    │
  │                                            ▼
  └──────────────────────────────► Redis (Celery broker)
                                               │
                                    ┌──────────┼──────────┐
                                    ▼          ▼          ▼
                                 Worker    Worker    Worker  (Celery)
                                    │
                          INGEST → MATCH → VALIDATE → ROUTE
                                    │
                                    ▼
                               PostgreSQL (stage_results JSONB)

Celery Beat (every 5 min): resumes any run stuck in RUNNING > 10 min
Flower (port 5555): real-time task monitor
```

### Pipeline stages

| Stage | What it does |
|---|---|
| **INGEST** | Validates required fields and coerces all numeric values to float |
| **MATCH** | Computes expected balance using the ERP formula; calculates delta |
| **VALIDATE** | Runs business rules (applied > total checks); classifies the error type |
| **ROUTE** | Produces the final decision: `AUTO_APPROVED`, `FLAG_FOR_REVIEW`, or `ESCALATE` |

### Routing decision table

| Condition | Decision |
|---|---|
| Any rule flag (applied > total) | `ESCALATE` |
| abs_delta ≤ 0.05 | `AUTO_APPROVED` |
| 0.05 < abs_delta ≤ 50.00 | `FLAG_FOR_REVIEW` |
| abs_delta > 50.00 | `ESCALATE` |

### Error classification (ValidateStage)

| error_type | Condition |
|---|---|
| `null` | No flags, abs_delta ≤ 0.05 |
| `DATA_INTEGRITY_VIOLATION` | Any applied-exceeds-total rule flag |
| `ROUNDING_ERROR` | abs_delta ≤ 1.00 |
| `COMPONENT_MISMATCH` | abs_delta ≤ 50.00 |
| `EXCHANGE_RATE_ERROR` | abs_delta > 50.00 |

---

## Prerequisites

- [Docker](https://docs.docker.com/get-docker/) and Docker Compose v2

That's it. No local Python, Postgres, or Redis installation required.

---

## Running the service

### 1. Clone and configure

```bash
git clone <repo-url>
cd erp-system
cp .env.example .env   # optional — defaults work out of the box
```

The defaults in `.env.example`:

```env
DATABASE_URL=postgresql://erp:erp@postgres:5432/erp
REDIS_URL=redis://redis:6379/0
STAGE_FAILURE_RATE=0.15   # probability of a simulated transient failure (for chaos testing)
MAX_RETRIES=3             # Celery retry attempts per stage before marking FAILED
WORKER_CONCURRENCY=4      # number of Celery worker processes
```

### 2. Start all services

```bash
docker compose up --build
```

This starts six services:

| Service | Port | Description |
|---|---|---|
| `api` | 8000 | FastAPI — all REST endpoints |
| `worker` | — | Celery worker — executes pipeline tasks |
| `beat` | — | Celery Beat — periodic stuck-run recovery |
| `flower` | 5555 | Celery task monitor UI |
| `postgres` | 5432 | PostgreSQL — workflow state |
| `redis` | 6379 | Redis — Celery broker and result backend |

The `api` and `worker` containers run `alembic upgrade head` automatically before starting. The database schema is created on first boot with no manual steps.

### 3. Verify everything is up

```bash
docker compose ps
```

All six services should show `Up`. Then:

```bash
curl http://localhost:8000/health
# {"status":"ok"}
```

### 4. Interactive API docs

Open [http://localhost:8000/docs](http://localhost:8000/docs) in your browser for the Swagger UI where you can explore and test all endpoints interactively.

### 5. Flower task monitor

Open [http://localhost:5555](http://localhost:5555) to watch Celery tasks execute in real time.

---

## Stopping and resetting

```bash
# Stop all containers, keep the database volume
docker compose down

# Stop and delete the database (clean slate)
docker compose down -v

# Restart a single service (e.g. after editing code)
docker compose restart worker beat

# Tail logs for specific services
docker compose logs -f api worker
```

---

## API Reference

Base URL: `http://localhost:8000`

All request and response bodies are JSON. Timestamps are UTC ISO-8601.

---

### POST /reconcile/single

Submit a single AR record for reconciliation. Duplicate submissions (same customer_id + same payload) are detected via SHA-256 hash and skipped — the existing `run_id` is returned instead of creating a duplicate run.

**Request body**

```json
{
  "record": {
    "customer_id": "string (required)",
    "customer_name": "string (optional)",
    "customer_balance": "float (required)",
    "invoice_total": "float (required)",
    "invoice_applied": "float (required)",
    "invoice_rate": "float (required)",
    "payment_total": "float (required)",
    "payment_applied": "float (required)",
    "payment_rate": "float (required)",
    "credit_total": "float (required)",
    "credit_applied": "float (required)",
    "credit_rate": "float (required)",
    "adjustment_total": "float (required)",
    "adjustment_applied": "float (required)",
    "adjustment_rate": "float (required)"
  }
}
```

**Response `202 Accepted`**

```json
{
  "run_id": "uuid",
  "customer_id": "string",
  "duplicate": false
}
```

`duplicate: true` means the exact same payload was already submitted before. The `run_id` returned is the original run.

**curl example — clean record (should AUTO_APPROVE)**

```bash
curl -s -X POST http://localhost:8000/reconcile/single \
  -H "Content-Type: application/json" \
  -d '{
    "record": {
      "customer_id": "C001",
      "customer_name": "Acme Corp",
      "customer_balance": 100.0,
      "invoice_total": 200.0,
      "invoice_applied": 100.0,
      "invoice_rate": 1.0,
      "payment_total": 100.0,
      "payment_applied": 100.0,
      "payment_rate": 1.0,
      "credit_total": 0.0,
      "credit_applied": 0.0,
      "credit_rate": 1.0,
      "adjustment_total": 0.0,
      "adjustment_applied": 0.0,
      "adjustment_rate": 1.0
    }
  }' | python3 -m json.tool
```

**curl example — large delta (should ESCALATE)**

```bash
curl -s -X POST http://localhost:8000/reconcile/single \
  -H "Content-Type: application/json" \
  -d '{
    "record": {
      "customer_id": "C002",
      "customer_balance": 9999.0,
      "invoice_total": 200.0,
      "invoice_applied": 100.0,
      "invoice_rate": 1.0,
      "payment_total": 100.0,
      "payment_applied": 100.0,
      "payment_rate": 1.0,
      "credit_total": 0.0,
      "credit_applied": 0.0,
      "credit_rate": 1.0,
      "adjustment_total": 0.0,
      "adjustment_applied": 0.0,
      "adjustment_rate": 1.0
    }
  }' | python3 -m json.tool
```

**curl example — rule violation (applied > total, should ESCALATE)**

```bash
curl -s -X POST http://localhost:8000/reconcile/single \
  -H "Content-Type: application/json" \
  -d '{
    "record": {
      "customer_id": "C003",
      "customer_balance": 0.0,
      "invoice_total": 100.0,
      "invoice_applied": 200.0,
      "invoice_rate": 1.0,
      "payment_total": 0.0,
      "payment_applied": 0.0,
      "payment_rate": 1.0,
      "credit_total": 0.0,
      "credit_applied": 0.0,
      "credit_rate": 1.0,
      "adjustment_total": 0.0,
      "adjustment_applied": 0.0,
      "adjustment_rate": 1.0
    }
  }' | python3 -m json.tool
```

**curl example — small delta (should FLAG_FOR_REVIEW)**

```bash
curl -s -X POST http://localhost:8000/reconcile/single \
  -H "Content-Type: application/json" \
  -d '{
    "record": {
      "customer_id": "C004",
      "customer_balance": 115.0,
      "invoice_total": 200.0,
      "invoice_applied": 100.0,
      "invoice_rate": 1.0,
      "payment_total": 100.0,
      "payment_applied": 100.0,
      "payment_rate": 1.0,
      "credit_total": 0.0,
      "credit_applied": 0.0,
      "credit_rate": 1.0,
      "adjustment_total": 0.0,
      "adjustment_applied": 0.0,
      "adjustment_rate": 1.0
    }
  }' | python3 -m json.tool
```

**curl example — duplicate submission**

Re-submit the C001 payload above. The response will have `"duplicate": true` and no new pipeline run is created.

---

### POST /reconcile/batch

Submit multiple AR records in one request. Each record is processed independently — some may be new, some duplicates. All are returned in the results list.

**Request body**

```json
{
  "records": [
    { ...record fields... },
    { ...record fields... }
  ]
}
```

At least one record is required.

**Response `202 Accepted`**

```json
{
  "submitted": 2,
  "duplicates_skipped": 1,
  "results": [
    { "run_id": "uuid", "customer_id": "C001", "duplicate": false },
    { "run_id": "uuid", "customer_id": "C002", "duplicate": true }
  ]
}
```

**curl example**

```bash
curl -s -X POST http://localhost:8000/reconcile/batch \
  -H "Content-Type: application/json" \
  -d '{
    "records": [
      {
        "customer_id": "C010",
        "customer_name": "Globex",
        "customer_balance": 0.0,
        "invoice_total": 500.0,
        "invoice_applied": 500.0,
        "invoice_rate": 1.0,
        "payment_total": 500.0,
        "payment_applied": 500.0,
        "payment_rate": 1.0,
        "credit_total": 0.0,
        "credit_applied": 0.0,
        "credit_rate": 1.0,
        "adjustment_total": 0.0,
        "adjustment_applied": 0.0,
        "adjustment_rate": 1.0
      },
      {
        "customer_id": "C011",
        "customer_name": "Initech",
        "customer_balance": 250.0,
        "invoice_total": 1000.0,
        "invoice_applied": 500.0,
        "invoice_rate": 0.5,
        "payment_total": 0.0,
        "payment_applied": 0.0,
        "payment_rate": 1.0,
        "credit_total": 0.0,
        "credit_applied": 0.0,
        "credit_rate": 1.0,
        "adjustment_total": 0.0,
        "adjustment_applied": 0.0,
        "adjustment_rate": 1.0
      }
    ]
  }' | python3 -m json.tool
```

---

### GET /runs/{run_id}

Fetch the full state of a single run. Poll this endpoint after submission to track progress.

**Path parameter:** `run_id` — UUID returned from `/reconcile/single` or `/reconcile/batch`

**Response `200 OK`**

```json
{
  "run_id": "630007f7-492a-468d-bdcf-458c5fe5c650",
  "customer_id": "C001",
  "status": "COMPLETED",
  "current_stage": "DONE",
  "stage_results": {
    "INGEST": {
      "customer_id": "C001",
      "customer_name": "Acme Corp",
      "customer_balance": 100.0,
      "invoice_total": 200.0,
      "...": "..."
    },
    "MATCH": {
      "expected_balance": 100.0,
      "delta": 0.0,
      "abs_delta": 0.0
    },
    "VALIDATE": {
      "is_valid": true,
      "rule_flags": [],
      "error_type": null
    },
    "ROUTE": {
      "decision": "AUTO_APPROVED"
    }
  },
  "retry_counts": {
    "INGEST": 0,
    "MATCH": 0,
    "VALIDATE": 0,
    "ROUTE": 0
  },
  "error_message": null
}
```

**Status values:**

| status | Meaning |
|---|---|
| `PENDING` | Accepted, not yet picked up by a worker |
| `RUNNING` | A worker is actively executing a stage |
| `COMPLETED` | All four stages finished successfully |
| `FAILED` | A non-retriable error occurred or retries were exhausted |

**curl example**

```bash
# Replace the UUID with the run_id from your submission
curl -s http://localhost:8000/runs/630007f7-492a-468d-bdcf-458c5fe5c650 \
  | python3 -m json.tool
```

**Poll until complete (bash loop)**

```bash
RUN_ID="630007f7-492a-468d-bdcf-458c5fe5c650"
while true; do
  STATUS=$(curl -s http://localhost:8000/runs/$RUN_ID | python3 -c "import sys,json; print(json.load(sys.stdin)['status'])")
  echo "Status: $STATUS"
  [ "$STATUS" = "COMPLETED" ] || [ "$STATUS" = "FAILED" ] && break
  sleep 1
done
```

---

### GET /runs

List workflow runs with optional filters and pagination.

**Query parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `status` | string | — | Filter by `PENDING`, `RUNNING`, `COMPLETED`, or `FAILED` |
| `customer_id` | string | — | Filter by customer ID |
| `limit` | integer | 50 | Max records to return (1–500) |
| `offset` | integer | 0 | Number of records to skip |

**Response `200 OK`**

```json
{
  "total": 42,
  "limit": 50,
  "offset": 0,
  "runs": [
    { ...RunResponse... },
    { ...RunResponse... }
  ]
}
```

Results are ordered by `created_at` descending (newest first).

**curl examples**

```bash
# All runs (newest first, up to 50)
curl -s http://localhost:8000/runs | python3 -m json.tool

# Only completed runs
curl -s "http://localhost:8000/runs?status=COMPLETED" | python3 -m json.tool

# Only failed runs
curl -s "http://localhost:8000/runs?status=FAILED" | python3 -m json.tool

# Runs for a specific customer
curl -s "http://localhost:8000/runs?customer_id=C001" | python3 -m json.tool

# Paginate — second page of 10
curl -s "http://localhost:8000/runs?limit=10&offset=10" | python3 -m json.tool

# Combine filters
curl -s "http://localhost:8000/runs?status=FAILED&customer_id=C001" | python3 -m json.tool
```

---

### POST /runs/{run_id}/retry

Re-enqueue a `FAILED` run. The pipeline resumes from the stage recorded in `current_stage` — already-completed stages are skipped by the idempotency guard in each task. Returns `409` if the run is not in `FAILED` status.

**Path parameter:** `run_id` — UUID of the failed run

**Response `200 OK`**

```json
{
  "run_id": "630007f7-492a-468d-bdcf-458c5fe5c650",
  "status": "RUNNING",
  "message": "Run re-enqueued from stage VALIDATE"
}
```

**curl example**

```bash
curl -s -X POST \
  http://localhost:8000/runs/630007f7-492a-468d-bdcf-458c5fe5c650/retry \
  | python3 -m json.tool
```

**Error responses**

```bash
# 404 — run does not exist
{"detail": "Run 630007f7-... not found"}

# 409 — run is not in FAILED state
{"detail": "Run 630007f7-... has status 'RUNNING'; only FAILED runs can be retried"}
```

---

### GET /health

Liveness check. Returns `200` if the API process is up.

```bash
curl -s http://localhost:8000/health
# {"status":"ok"}
```

---

## End-to-end walkthrough

```bash
# 1. Submit a record
RUN_ID=$(curl -s -X POST http://localhost:8000/reconcile/single \
  -H "Content-Type: application/json" \
  -d '{
    "record": {
      "customer_id": "C099",
      "customer_balance": 100.0,
      "invoice_total": 200.0, "invoice_applied": 100.0, "invoice_rate": 1.0,
      "payment_total": 100.0, "payment_applied": 100.0, "payment_rate": 1.0,
      "credit_total": 0.0,    "credit_applied": 0.0,    "credit_rate": 1.0,
      "adjustment_total": 0.0,"adjustment_applied": 0.0,"adjustment_rate": 1.0
    }
  }' | python3 -c "import sys,json; print(json.load(sys.stdin)['run_id'])")

echo "Submitted run: $RUN_ID"

# 2. Poll for completion
curl -s http://localhost:8000/runs/$RUN_ID | python3 -m json.tool

# 3. Check the routing decision
curl -s http://localhost:8000/runs/$RUN_ID \
  | python3 -c "import sys,json; d=json.load(sys.stdin); print(d['stage_results'].get('ROUTE', {}).get('decision', 'not yet'))"

# 4. If it failed (due to STAGE_FAILURE_RATE chaos), retry it
curl -s -X POST http://localhost:8000/runs/$RUN_ID/retry | python3 -m json.tool
```

---

## Project structure

```
erp-system/
├── app/
│   ├── api/
│   │   ├── routes.py          # FastAPI route handlers
│   │   └── schemas.py         # Pydantic request/response models
│   ├── db/
│   │   ├── crud.py            # Synchronous DB operations (used by Celery workers)
│   │   ├── database.py        # Async + sync SQLAlchemy engine setup
│   │   └── models.py          # WorkflowRun ORM model
│   ├── workflow/
│   │   ├── pipeline.py        # submit_workflow() + Beat resume task
│   │   ├── tasks.py           # Four Celery tasks + BaseWorkflowTask
│   │   └── stages/
│   │       ├── base.py        # Stage ABC, StageError, ValidationError
│   │       ├── ingest.py      # Field validation and type coercion
│   │       ├── match.py       # ERP balance formula and delta calculation
│   │       ├── validate.py    # Business rule checks and error classification
│   │       └── route.py       # Final routing decision
│   ├── celery_app.py          # Celery app + Beat schedule
│   ├── config.py              # Pydantic Settings (reads .env)
│   └── main.py                # FastAPI app + lifespan
├── migrations/
│   └── versions/
│       └── 0001_create_workflow_runs.py
├── docker-compose.yml
├── Dockerfile
├── docker-entrypoint.sh       # Runs alembic upgrade head before service start
└── requirements.txt
```

---

## Configuration reference

All settings are read from environment variables (or `.env` file).

| Variable | Default | Description |
|---|---|---|
| `DATABASE_URL` | `postgresql://erp:erp@postgres:5432/erp` | PostgreSQL connection string |
| `REDIS_URL` | `redis://redis:6379/0` | Redis connection string |
| `STAGE_FAILURE_RATE` | `0.15` | Probability (0.0–1.0) of a simulated transient failure per stage. Set to `0` to disable chaos. |
| `MAX_RETRIES` | `3` | Maximum Celery retry attempts per stage before the run is marked `FAILED` |
| `WORKER_CONCURRENCY` | `4` | Number of Celery worker processes |

To change any value without rebuilding, edit `.env` and restart the affected service:

```bash
docker compose restart worker beat
```

---

## Troubleshooting

**API container exits immediately**

```bash
docker compose logs api
```

Most likely cause: `docker-entrypoint.sh` is not executable. Fix:

```bash
chmod +x docker-entrypoint.sh
docker compose up --build
```

**Runs stuck in RUNNING**

The Beat scheduler checks every 5 minutes for runs that have been `RUNNING` for more than 10 minutes and re-enqueues them automatically. You can also retry manually:

```bash
curl -s -X POST http://localhost:8000/runs/<run_id>/retry | python3 -m json.tool
```

**All runs failing due to simulated errors**

Set `STAGE_FAILURE_RATE=0` in your `.env` file and restart the worker:

```bash
docker compose restart worker
```

**View worker logs in real time**

```bash
docker compose logs -f worker
```

**Connect to PostgreSQL directly**

```bash
docker compose exec postgres psql -U erp -d erp

-- Check all runs
SELECT run_id, customer_id, status, current_stage, created_at FROM workflow_runs ORDER BY created_at DESC;

-- Check stage results for a specific run
SELECT stage_results FROM workflow_runs WHERE run_id = '<uuid>';
```
