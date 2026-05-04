# ERP AR Reconciliation Workflow Engine — Requirements, Codebase Analysis & Implementation Plan

---

## 1. Requirements Analysis

### 1.1 Source

`TODO.md` — verbatim requirement:

> Build an asynchronous AR reconciliation workflow engine using the provided dataset.
> The system must process records through modular stages: **ingestion, matching, validation, and decision routing**. Each stage may fail randomly and be retried. The workflow must **resume from the last successful stage** rather than restarting from scratch.
> This is not an ML accuracy assignment.
> The system should support **parallel execution**, **persistence of workflow state**, and **safe handling of duplicate or repeated submissions**.
> Use Python and a backend-oriented stack of your choice. We care more about **workflow orchestration, state management, retries, and system design** than advanced matching logic.

### 1.2 Functional Requirements

| #  | Requirement                                                                                                       | Notes                                                 |
| -- | ----------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------- |
| F1 | Process each customer record through four ordered stages: ingestion → matching → validation → decision routing | Each stage is a discrete, independently failable unit |
| F2 | Each stage can fail randomly; failed stages must be retried                                                       | Retry must be per-stage, not per-record from scratch  |
| F3 | Workflow state must be persisted between retries/restarts                                                         | A process crash must not lose progress                |
| F4 | On retry, resume from the**last successful stage checkpoint**                                               | Stage outputs must be stored before advancing         |
| F5 | Multiple records must be processed in**parallel**                                                           | Configurable concurrency level                        |
| F6 | Duplicate or repeated submissions of the same record must be handled safely                                       | Idempotency — no double-processing                   |
| F7 | Expose a mechanism to submit records and query their status                                                       | REST API or CLI acceptable                            |

### 1.3 Non-Functional Requirements (Inferred)

- Written in Python.
- Backend-oriented stack (no frontend required).
- Emphasis on clean orchestration, not ML or matching accuracy.
- The matching logic used by the existing scripts is sufficient as-is.

---

## 2. Dataset & Codebase Analysis

### 2.1 Dataset: `erp_export.csv`

- **1,000 rows**, one per customer.
- **15 columns**: three per transaction type (total, applied amount, exchange rate) across four types, plus Customer ID, Customer Name, and Customer Balance.

| Column Group     | Columns                                                                           |
| ---------------- | --------------------------------------------------------------------------------- |
| Identity         | `Customer ID`, `Customer Name`                                                |
| Reported Balance | `Customer Balance`                                                              |
| Invoice          | `Invoice Total`, `Invoice applied amount`, `Invoice exchange rate`          |
| Payment          | `Payment Total`, `Payment applied amount`, `Payment exchange rate`          |
| Credit           | `Credit Total`, `Credit applied amount`, `Credit exchange rate`             |
| Adjustment       | `Adjustment Total`, `Adjustment applied amount`, `Adjustment exchange rate` |

**ERP Balance Formula** (defined in `generate_ar.py`):

```
Expected Balance =
    (Invoice Total − Invoice applied amount) × Invoice exchange rate
  − (Payment Total − Payment applied amount) × Payment exchange rate
  − (Credit Total  − Credit applied amount)  × Credit exchange rate
  + (Adjustment Total − Adjustment applied amount) × Adjustment exchange rate
```

**Injected errors** (~12% of rows, four modes):

1. Rounding/truncation noise added to balance.
2. Single wrong exchange rate applied to all components.
3. Credit component omitted from balance calculation.
4. Applied amount exceeds total (bad ETL bump).

### 2.2 Existing Python Scripts

#### `generate_ar.py`

- Data generator only. Produces `erp_export.csv` with synthetic errors.
- Not part of the runtime system. Acts as the data source.

#### `reconcile.py` — Rule-Based Reconciliation

- Computes `Expected Balance` using the ERP formula.
- Calculates `Delta = Customer Balance − Expected Balance`.
- Flags rows where `|Delta| > 0.05` (penny-rounding tolerance).
- Applies a heuristic `likely_cause()` function: checks for applied-exceeds-total violations, then labels the largest contributing component.
- Output: `mismatches_rule_based.csv`.

#### `anomalies.py` — ML Anomaly Detection

- Trains `LinearRegression(X=12 financial components, y=Customer Balance)`.
- Uses residuals (`|reported − predicted|`) as anomaly signal.
- Threshold: `mean + 2.5 × std` or `≥ 5.00` absolute residual.
- Output: `anomalies_ml.csv`.

### 2.3 Critical Gap

The existing scripts are **batch scripts**, not a workflow engine. They:

- Run top-to-bottom sequentially with no stage checkpointing.
- Have no retry logic, no state persistence, no deduplication, no parallelism.
- Cannot resume if a failure occurs mid-run.

The entire task is to build a system *around* this logic, promoting the reconciliation steps into managed workflow stages.

---

## 3. Architecture Design

### 3.1 Chosen Stack

| Layer               | Technology                                                                                     | Rationale                                                                                                        |
| ------------------- | ---------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------- |
| REST API            | **FastAPI**                                                                              | Async-native, Pydantic validation, industry standard                                                             |
| Task queue / broker | **Celery + Redis**                                                                       | Purpose-built for distributed task execution, retries, chaining, and backoff — no need to hand-roll any of this |
| State persistence   | **PostgreSQL**                                                                           | JSONB for queryable stage results,`ON CONFLICT DO NOTHING` for atomic dedup, row-level locking, proper types   |
| ORM / DB driver     | **SQLAlchemy** (async via `asyncpg` for FastAPI; sync `psycopg2` for Celery workers) | Single schema definition used by both async API and sync workers                                                 |
| DB migrations       | **Alembic**                                                                              | Version-controlled schema                                                                                        |
| Data I/O            | **API request payload**                                                                  | Records are submitted directly in the request body; no CSV, no pre-seeding, no file I/O anywhere in the pipeline |
| Infra               | **Docker Compose**                                                                       | One `docker compose up` boots Postgres + Redis + API + Worker + Flower                                         |
| Monitoring          | **Flower**                                                                               | Real-time Celery task dashboard, zero extra code                                                                 |

All services are dockerized — the "heavy infra" objection disappears entirely. Choosing Celery + Redis + Postgres also signals the same decision you'd make on a real team.

### 3.2 Stage Pipeline

```
API payload (customer_id + 15 financial fields)
        │  stored in input_payload at submission time
        ▼
┌─────────────────┐
│  Stage 1:       │  — Read input_payload from workflow_runs, validate types,
│  INGESTION      │    check for missing/negative fields
└────────┬────────┘    Output: clean dict of all 15 fields
         │
         ▼
┌─────────────────┐
│  Stage 2:       │  — Apply ERP formula, compute expected balance
│  MATCHING       │    Compare to reported balance, compute delta
└────────┬────────┘    Output: {expected, delta, abs_delta}
         │
         ▼
┌─────────────────┐
│  Stage 3:       │  — Business rule checks (applied > total, tolerance)
│  VALIDATION     │    Classify error type (rounding / rate / component / ETL)
└────────┬────────┘    Output: {is_valid, error_type, rule_flags[]}
         │
         ▼
┌─────────────────┐
│  Stage 4:       │  — Route to one of three outcomes:
│  DECISION       │    AUTO_APPROVED  (|delta| ≤ 0.05)
│  ROUTING        │    FLAG_FOR_REVIEW (0.05 < |delta| ≤ 50)
└─────────────────┘    ESCALATE       (|delta| > 50 or applied > total)
```

Each stage:

- Receives the **accumulated state** from all prior stages.
- Appends its own output dict to that state.
- Is independently retriable — if Stage 3 crashes, Stages 1 and 2 are not re-run.

### 3.3 Workflow State Machine

```
              submit
PENDING ──────────────► RUNNING
                           │
                    ┌──────┴──────┐
                    │  per stage  │
                    │  checkpoint │
                    └──────┬──────┘
                           │ all stages pass
                       COMPLETED
                           │
              stage fails  │ (retries exhausted)
                       FAILED
```

On restart or retry, the engine reads `current_stage` from the DB and re-enters the pipeline at that stage, using the already-persisted `stage_results` as inputs.

### 3.4 Database Schema (PostgreSQL)

One table. Alembic manages it.

#### `workflow_runs` — orchestration state + submitted payload

```sql
CREATE TABLE workflow_runs (
    run_id          UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id     VARCHAR(20) NOT NULL,
    submission_hash CHAR(64)    UNIQUE NOT NULL,
    input_payload   JSONB       NOT NULL,
    status          VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    current_stage   VARCHAR(20),
    stage_results   JSONB       NOT NULL DEFAULT '{}',
    retry_counts    JSONB       NOT NULL DEFAULT '{}',
    error_message   TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_customer_id   ON workflow_runs(customer_id);
CREATE INDEX idx_status        ON workflow_runs(status);
CREATE INDEX idx_stage_results ON workflow_runs USING GIN(stage_results);
```

**Key decisions:**

- `input_payload JSONB` — stores the raw submitted record at insertion time. The INGEST stage reads from here, validates, and writes normalised output to `stage_results["INGEST"]`. This cleanly separates "what came in" from "what the pipeline produced".
- No FK to any source table — the workflow engine is data-source agnostic. It processes whatever record is submitted.
- `JSONB` on `stage_results` — queryable. `WHERE stage_results->'ROUTE'->>'decision' = 'ESCALATE'` works natively.
- GIN index on `stage_results` — efficient JSONB path queries across all runs.
- `ON CONFLICT (submission_hash) DO NOTHING RETURNING run_id` — atomic dedup in one SQL statement.

### 3.5 Concurrency Model

```
API POST /reconcile/batch
        │
        ▼  writes N rows to workflow_runs (PENDING), enqueues N Celery chains
        │
        Redis broker
        │
        ├── Celery worker process 1 ── chain: INGEST → MATCH → VALIDATE → ROUTE ► DONE  (record A)
        ├── Celery worker process 2 ── chain: INGEST → MATCH → VALIDATE → ROUTE ► DONE  (record B)
        └── Celery worker process N ── chain: INGEST ──► FAIL ──retry──► MATCH … ► DONE  (record C)
```

- The API is non-blocking: it inserts rows and enqueues tasks in a loop, then returns `202 Accepted` immediately.
- Worker concurrency is controlled by `CELERY_WORKER_CONCURRENCY` (default `prefork` with CPU count processes). Scale horizontally by adding worker containers.
- Each Celery chain is independent — one chain failing does not block others.
- Retry, backoff, and max-attempts are declared on the task decorator; no manual retry loop needed.

### 3.6 Retry Strategy

Retry is handled natively by Celery — no Tenacity needed:

```python
@celery_app.task(
    bind=True,
    name="workflow.ingest",
    autoretry_for=(StageError,),
    max_retries=3,
    retry_backoff=True,          # exponential: 2s, 4s, 8s
    retry_backoff_max=60,
    retry_jitter=True,           # adds random jitter to avoid thundering herd
)
def ingest_task(self, run_id: str) -> str:
    ...
```

- `autoretry_for=(StageError,)` — only transient failures trigger a retry; `ValidationError` (bad data, non-retriable) is not in the list and propagates immediately to mark the run `FAILED`.
- `retry_backoff=True` + `retry_jitter=True` — exponential backoff with jitter, built in.
- After `max_retries` exhausted, Celery calls the task's `on_failure` hook, which writes the error message and sets `status=FAILED` in Postgres.

### 3.7 Deduplication

```python
submission_hash = sha256(f"{customer_id}:{payload_json}".encode()).hexdigest()
```

```sql
INSERT INTO workflow_runs (customer_id, submission_hash, status)
VALUES (%s, %s, 'PENDING')
ON CONFLICT (submission_hash) DO NOTHING
RETURNING run_id;
```

If `RETURNING` yields no row → duplicate. Fetch the existing `run_id` and return it to the caller with `status: DUPLICATE_IGNORED`. No application-level try/except race condition — the uniqueness is enforced atomically at the DB level.

The hash covers the full payload, so:

- Same `customer_id` + same data → duplicate, no-op.
- Same `customer_id` + corrected data → new hash, new run processed normally.

---

## 4. Project Structure

```
erp-system/
├── archive (1)/                  # Original dataset and analysis scripts (unchanged)
│   ├── erp_export.csv
│   ├── generate_ar.py
│   ├── reconcile.py
│   └── anomalies.py
│
├── app/
│   ├── __init__.py
│   ├── main.py                   # FastAPI app + lifespan (runs migrations on startup)
│   ├── config.py                 # Pydantic Settings (DATABASE_URL, REDIS_URL, STAGE_FAILURE_RATE, …)
│   ├── celery_app.py             # Celery instance, broker/backend config
│   │
│   ├── db/
│   │   ├── __init__.py
│   │   ├── database.py           # SQLAlchemy async engine (asyncpg) + sync engine (psycopg2)
│   │   └── models.py             # SQLAlchemy ORM: WorkflowRun
│   │
│   ├── workflow/
│   │   ├── __init__.py
│   │   ├── tasks.py              # Celery tasks: ingest_task, match_task, validate_task, route_task
│   │   ├── pipeline.py           # chain() builder + submit_workflow() + resume_stuck_runs()
│   │   └── stages/
│   │       ├── __init__.py
│   │       ├── base.py           # StageError, ValidationError, abstract Stage
│   │       ├── ingest.py         # Stage 1: validate input_payload, normalise to typed dict
│   │       ├── match.py          # Stage 2: ERP formula, delta computation
│   │       ├── validate.py       # Stage 3: business rule checks
│   │       └── route.py          # Stage 4: decision routing
│   │
│   └── api/
│       ├── __init__.py
│       ├── routes.py             # POST /reconcile/batch, GET /runs/{run_id}, etc.
│       └── schemas.py            # Pydantic request/response models
│
├── docker-entrypoint.sh          # alembic upgrade head && exec "$@"
├── migrations/
│   ├── env.py
│   ├── script.py.mako
│   └── versions/
│       └── 0001_create_workflow_runs.py
├── docker-compose.yml            # postgres + redis + api + worker + beat + flower
├── Dockerfile                    # Single image; entrypoint runs migrations before service starts
├── alembic.ini
├── .env.example                  # DATABASE_URL, REDIS_URL, STAGE_FAILURE_RATE, etc.
├── requirements.txt
└── README.md
```

---

## 5. API Endpoints

| Method   | Path                     | Description                                         |
| -------- | ------------------------ | --------------------------------------------------- |
| `POST` | `/reconcile/batch`     | Submit a list of customer IDs (or "all") to process |
| `POST` | `/reconcile/single`    | Submit one customer record by ID                    |
| `GET`  | `/runs/{run_id}`       | Get full state of a single workflow run             |
| `GET`  | `/runs`                | List all runs (filterable by status, customer_id)   |
| `POST` | `/runs/{run_id}/retry` | Manually trigger retry of a FAILED run              |
| `GET`  | `/health`              | Liveness check                                      |

**Example — submit batch:**

```json
POST /reconcile/batch
{
  "records": [
    {
      "customer_id": "CUST-0001",
      "customer_name": "Customer 0001",
      "customer_balance": 3486.58,
      "invoice_total": 3892.38,  "invoice_applied": 241.57,  "invoice_rate": 1.1371,
      "payment_total": 3316.88,  "payment_applied": 2375.22, "payment_rate": 0.8873,
      "credit_total": 910.95,    "credit_applied": 676.97,   "credit_rate": 1.0237,
      "adjustment_total": 1310.49, "adjustment_applied": 944.51, "adjustment_rate": 1.1211
    }
  ]
}

Response 202:
{ "submitted": 1, "duplicates_skipped": 0, "run_ids": ["abc-123"] }
```

**Example — query run:**

```json
GET /runs/abc-123

{
  "run_id": "abc-123",
  "customer_id": "CUST-0001",
  "status": "COMPLETED",
  "current_stage": "DONE",
  "stage_results": {
    "INGEST":   { "customer_id": "CUST-0001", "invoice_total": 3892.38, ... },
    "MATCH":    { "expected_balance": 3486.58, "delta": 0.0, "abs_delta": 0.0 },
    "VALIDATE": { "is_valid": true, "error_type": null, "rule_flags": [] },
    "ROUTE":    { "decision": "AUTO_APPROVED" }
  },
  "retry_counts": { "INGEST": 0, "MATCH": 1, "VALIDATE": 0, "ROUTE": 0 },
  "created_at": "2026-05-03T10:00:00Z",
  "updated_at": "2026-05-03T10:00:01Z"
}
```

---

## 6. Key Implementation Details

### 6.1 Celery Task Design

Each stage is a Celery task that takes only `run_id` as its argument. **Postgres is the state bus between tasks** — not the Celery message payload. This keeps Redis messages tiny and avoids serialisation limits on large intermediate results.

```python
@celery_app.task(bind=True, name="workflow.match", autoretry_for=(StageError,),
                 max_retries=3, retry_backoff=True, retry_jitter=True)
def match_task(self, run_id: str) -> str:
    run = db.get_run(run_id)

    if "MATCH" in run.stage_results:   # idempotent: already done, skip
        return run_id

    db.set_current_stage(run_id, "MATCH")

    if random.random() < settings.STAGE_FAILURE_RATE:
        raise StageError("Simulated transient failure in MATCH")

    ingest_output = run.stage_results["INGEST"]
    result = MatchStage().execute(ingest_output)

    db.checkpoint(run_id, "MATCH", result)  # write before returning
    return run_id
```

The `if stage_name in run.stage_results` guard at the top is the **resume-from-checkpoint** mechanism — when Celery re-queues a task after a worker crash, the task reads Postgres, sees the stage was already completed, and passes through in microseconds without re-executing work.

### 6.2 Stage Base Class

```python
class Stage(ABC):
    name: str
    # Pure function: receives prior stage outputs, returns this stage's output dict only.
    @abstractmethod
    def execute(self, state: dict) -> dict:
        ...
```

Stages are synchronous pure functions — they do not touch the DB. The Celery task wrapper handles DB reads, checkpoint writes, and failure simulation.

### 6.3 Random Failure Simulation — Why `STAGE_FAILURE_RATE` Exists

The TODO explicitly states: *"each stage may fail randomly and be retried."* The four reconciliation stages run deterministic arithmetic on synthetic CSV data — they will never fail naturally. Without injected failures, the retry and resume-from-checkpoint machinery is dead code that can't be demonstrated or tested.

`STAGE_FAILURE_RATE` is a **chaos injection knob** set via environment variable (default `0.15` = 15% per stage). Each task rolls a random float at execution time; if it falls below the rate, a `StageError` is raised before any real work is done. Celery catches it, backs off, and retries. The Postgres checkpoint guard ensures work is not repeated on the retry.

```python
# In each Celery task, before stage logic runs:
if random.random() < settings.STAGE_FAILURE_RATE:
    raise StageError(f"Simulated transient failure in {stage_name}")
```

Set `STAGE_FAILURE_RATE=0` to run clean; set `STAGE_FAILURE_RATE=0.5` to stress-test retry/resume. This would be removed (or gated behind a non-production env flag) before a real deployment.

### 6.4 Pipeline Submission & Resume

```python
# pipeline.py
from celery import chain

STAGE_TASKS = [ingest_task, match_task, validate_task, route_task]
STAGE_NAMES = ["INGEST", "MATCH", "VALIDATE", "ROUTE"]

def submit_workflow(run_id: str, from_stage: str = "INGEST"):
    start_index = STAGE_NAMES.index(from_stage)
    tasks = [t.s(run_id) for t in STAGE_TASKS[start_index:]]
    chain(*tasks).apply_async()
```

**Resume after worker crash:** A Celery Beat periodic task (every 5 min) queries Postgres for runs stuck in `RUNNING` state older than 10 minutes and calls `submit_workflow(run_id, from_stage=run.current_stage)`. The checkpoint guard in each task ensures no double-processing.

### 6.5 Docker Compose Services & Entrypoint

`docker-entrypoint.sh` runs before `api` and `worker` start — just migrations, nothing else:

```bash
#!/bin/bash
set -e
alembic upgrade head   # idempotent: skips already-applied revisions
exec "$@"
```

```yaml
services:
  postgres:
    image: postgres:15
    environment: { POSTGRES_DB: erp, POSTGRES_USER: erp, POSTGRES_PASSWORD: erp }
    volumes: ["pgdata:/var/lib/postgresql/data"]

  redis:
    image: redis:7-alpine

  api:
    build: .
    entrypoint: ["./docker-entrypoint.sh"]
    command: uvicorn app.main:app --host 0.0.0.0 --port 8000
    depends_on: [postgres, redis]
    ports: ["8000:8000"]
    volumes: ["./data:/app/data:ro"]      # CSV mounted read-only for seed.py

  worker:
    build: .
    entrypoint: ["./docker-entrypoint.sh"]
    command: celery -A app.celery_app worker --loglevel=info --concurrency=4
    depends_on: [postgres, redis]
    volumes: ["./data:/app/data:ro"]

  beat:
    build: .
    command: celery -A app.celery_app beat --loglevel=info
    depends_on: [postgres, redis]

  flower:
    build: .
    command: celery -A app.celery_app flower --port=5555
    ports: ["5555:5555"]

volumes:
  pgdata:
```

The `data/` volume is mounted only in containers that run the entrypoint (api + worker). After seed completes, no container needs the file again — all runtime reads go through `customer_records`.

### 6.6 IngestStage — Validates the Submitted Payload

```python
class IngestStage(Stage):
    name = "INGEST"

    REQUIRED_FIELDS = [
        "customer_id", "customer_balance",
        "invoice_total", "invoice_applied", "invoice_rate",
        "payment_total", "payment_applied", "payment_rate",
        "credit_total", "credit_applied", "credit_rate",
        "adjustment_total", "adjustment_applied", "adjustment_rate",
    ]

    def execute(self, state: dict) -> dict:
        payload = state["input_payload"]
        missing = [f for f in self.REQUIRED_FIELDS if f not in payload]
        if missing:
            raise ValidationError(f"Missing fields: {missing}")
        # Coerce all numeric fields to float (payload arrives as JSON numbers)
        return {k: float(v) if k != "customer_id" else v for k, v in payload.items()}
```

The INGEST stage reads from `state["input_payload"]` — which the task wrapper pre-loads from `workflow_runs.input_payload` — validates presence of required fields, and returns a normalised dict. No file I/O, no DB lookup, no coupling to any data source.

### 6.7 Matching Logic (Stage 2)

Directly ports `reconcile.py` logic:

```python
expected = (
    (inv_total - inv_applied) * inv_rate
  - (pay_total - pay_applied) * pay_rate
  - (cred_total - cred_applied) * cred_rate
  + (adj_total - adj_applied) * adj_rate
)
delta = round(customer_balance - expected, 2)
```

No ML required; rule-based delta is sufficient for the workflow demonstration.

### 6.8 Validation Rules (Stage 3)

```python
RULES = [
    ("invoice_applied > invoice_total", lambda s: s["invoice_applied"] > s["invoice_total"] + 0.01),
    ("payment_applied > payment_total", lambda s: s["payment_applied"] > s["payment_total"] + 0.01),
    ("credit_applied > credit_total",   lambda s: s["credit_applied"]  > s["credit_total"]  + 0.01),
    ("adjust_applied > adjust_total",   lambda s: s["adjust_applied"]  > s["adjust_total"]  + 0.01),
]
```

### 6.9 Decision Routing (Stage 4)

```python
def route(abs_delta, rule_flags) -> str:
    if rule_flags:
        return "ESCALATE"          # data integrity violation
    if abs_delta <= 0.05:
        return "AUTO_APPROVED"
    if abs_delta <= 50.00:
        return "FLAG_FOR_REVIEW"
    return "ESCALATE"
```

---

## 7. Implementation Phases

### Phase 1 — Infra & Foundation (Day 1)

- [X] `docker-compose.yml`, `Dockerfile`, `docker-entrypoint.sh`, `.env.example`.
- [X] `app/config.py`: Pydantic `Settings` (DATABASE_URL, REDIS_URL, STAGE_FAILURE_RATE, MAX_RETRIES, WORKER_CONCURRENCY).
- [X] `app/db/models.py`: SQLAlchemy ORM `WorkflowRun` with `input_payload JSONB`; `RunStatus` / `StageName` enums.
- [X] `app/db/database.py`: async engine (`asyncpg`) for FastAPI + sync engine (`psycopg2`) for Celery tasks.
- [X] Alembic: `alembic.ini`, `migrations/env.py`, `0001_create_workflow_runs.py`.
- [X] `app/celery_app.py`: Celery instance, `broker_url=redis://...`, `result_backend=redis://...`, task autodiscovery.

### Phase 2 — Stage Implementations (Day 1–2)

- [X] `app/workflow/stages/base.py`: `Stage` ABC, `StageError`, `ValidationError`.
- [X] `app/workflow/stages/ingest.py`: reads `input_payload` from state, validates required fields, returns normalised dict.
- [X] `app/workflow/stages/match.py`: ERP formula, delta computation (port from `reconcile.py`).
- [X] `app/workflow/stages/validate.py`: Business rule checks, error type classification.
- [X] `app/workflow/stages/route.py`: Decision routing (AUTO_APPROVED / FLAG_FOR_REVIEW / ESCALATE).

### Phase 3 — Celery Tasks & Pipeline (Day 2)

- [ ] `app/workflow/tasks.py`: Four Celery tasks (`ingest_task`, `match_task`, `validate_task`, `route_task`), each with `autoretry_for`, `retry_backoff`, `retry_jitter`, `on_failure` hook.
- [ ] `app/workflow/pipeline.py`: `submit_workflow(run_id, from_stage)`, `resume_stuck_runs()` (periodic beat task).
- [ ] DB helper functions: `get_run`, `checkpoint`, `set_current_stage`, `mark_failed`, `mark_completed`.

### Phase 4 — API Layer (Day 2–3)

- [ ] `app/api/schemas.py`: Pydantic models for request/response.
- [ ] `app/api/routes.py`: All endpoints including `/runs/{run_id}/retry`.
- [ ] `app/main.py`: FastAPI lifespan — verify DB connectivity only; migrations and seed already ran via entrypoint.

### Phase 5 — Testing & Demo (Day 3)

- [ ] Unit tests for each `Stage.execute()` (pure functions, no DB/Celery needed).
- [ ] Integration tests (pytest + `celery_worker` fixture): submit batch of 50 records, assert all reach `COMPLETED` or `FAILED`; re-submit same batch, assert all return `DUPLICATE_IGNORED`; assert `STAGE_FAILURE_RATE=0.5` produces retried-then-completed or failed runs.
- [ ] `README.md`: `docker compose up`, curl examples, Flower URL.

---

## 8. Critical Design Decisions & Trade-offs

| Decision               | Choice                                                 | Rejected Alternative                            | Why                                                                                                                                                   |
| ---------------------- | ------------------------------------------------------ | ----------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| Task queue             | **Celery + Redis**                               | Pure `asyncio` + manual retry loop            | Celery gives retry, backoff, jitter, chaining, monitoring (Flower) for free. Rolling the equivalent in asyncio is building a worse version of Celery. |
| State persistence      | **PostgreSQL**                                   | SQLite                                          | JSONB queries, native UUID,`ON CONFLICT`, row-level locking, no WAL workarounds, production-ready                                                   |
| Message payload        | **Only `run_id` passed between tasks**         | Full state dict in message                      | Keeps Redis messages tiny; avoids Celery 64KB default message size limit; Postgres is authoritative source of truth                                   |
| Retry mechanism        | **Celery `autoretry_for` + `retry_backoff`** | Tenacity                                        | Celery's retry is aware of the task lifecycle; retried tasks go back through the broker, enabling worker-level load balancing                         |
| Resume-from-checkpoint | **Per-task `if stage in stage_results` guard** | Re-run full chain                               | Reading one Postgres row is O(1); skipping is safe and idempotent; no extra orchestration state needed                                                |
| Stuck-run recovery     | **Celery Beat periodic task**                    | Manual re-queue                                 | Automated, no operator intervention; scans for `RUNNING` rows older than N minutes                                                                  |
| Record data source     | **API request payload**                          | Pre-seeded DB table / CSV file / in-memory dict | Engine is data-source agnostic; caller submits the record; stored in `input_payload` JSONB at submission time; no startup dependencies              |
| Dedup                  | **`ON CONFLICT DO NOTHING` + `RETURNING`**   | App-level try/except                            | Single atomic SQL statement; no race between check and insert                                                                                         |
| Failure simulation     | **`STAGE_FAILURE_RATE` env var per-stage**     | Hardcoded chaos                                 | Controllable without code changes; set to `0` for clean runs, `0.5` to stress-test                                                                |
| Infra                  | **Docker Compose**                               | Local venv only                                 | Eliminates "works on my machine"; single `docker compose up` for full stack                                                                         |

---

## 9. What Is NOT In Scope

- No ML model (anomaly detection from `anomalies.py` is excluded per the requirement: "This is not an ML accuracy assignment").
- No authentication/authorization on the API.
- No real ERP system integration (the CSV is the data source).
- No front-end or dashboard.
- No distributed multi-node execution (single-process asyncio is sufficient).

---

## 10. Risks & Mitigations

| Risk                                                                       | Mitigation                                                                                                                                                                      |
| -------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Celery Beat re-queues a run that is still actively running (false "stuck") | Set the stuck-run threshold well above the longest expected pipeline duration; additionally check `updated_at` freshness, not just `status=RUNNING`                         |
| Postgres connection pool exhaustion under high worker concurrency          | `psycopg2` connection pool per worker process; `CELERY_WORKER_CONCURRENCY` env var caps worker count                                                                        |
| Submitted payload missing required fields                                  | `IngestStage` raises `ValidationError` (non-retriable); run is marked `FAILED` immediately with a clear field list                                                        |
| Two workers race to execute the same stage simultaneously                  | The `ON CONFLICT DO NOTHING` dedup on submission prevents duplicate runs; the checkpoint guard inside each task is idempotent even if two workers somehow start the same task |
| `stage_results` JSONB grows unbounded for large datasets                 | Results are per-run (one customer's output); for 1K records each row is ~1KB; no issue                                                                                          |
| Flower exposes task details without auth                                   | Acceptable for a demo; add `--basic_auth=user:pass` flag in production                                                                                                        |
