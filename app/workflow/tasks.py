import random

from app.celery_app import celery_app
from app.config import settings
from app.db.crud import checkpoint, get_run, mark_failed, set_current_stage
from app.workflow.stages.base import Stage, StageError, ValidationError
from app.workflow.stages.ingest import IngestStage
from app.workflow.stages.match import MatchStage
from app.workflow.stages.route import RouteStage
from app.workflow.stages.validate import ValidateStage

# ---------------------------------------------------------------------------
# Shared base task — marks the run FAILED in Postgres when on_failure fires.
# on_failure is called when:
#   - max_retries exhausted after repeated StageError (MaxRetriesExceededError)
#   - ValidationError raised (not in autoretry_for, so fails immediately)
# ---------------------------------------------------------------------------

class BaseWorkflowTask(celery_app.Task):
    abstract = True

    def on_failure(self, exc, task_id, args, kwargs, einfo):
        run_id = args[0] if args else kwargs.get("run_id")
        if run_id:
            mark_failed(str(run_id), f"{type(exc).__name__}: {exc}")


# ---------------------------------------------------------------------------
# Shared stage execution logic
# ---------------------------------------------------------------------------

def _run_stage(
    task_self,
    run_id: str,
    stage_name: str,
    stage: Stage,
    *,
    final: bool = False,
) -> str:
    """
    Template for every reconciliation stage task:
      1. Fetch current run state from Postgres.
      2. Idempotency guard — skip if this stage was already checkpointed.
      3. Record which stage is executing (set_current_stage).
      4. Optionally inject a simulated transient failure (STAGE_FAILURE_RATE).
      5. Execute the pure-function stage.
      6. Checkpoint the result (marks COMPLETED if final=True).

    Raises:
        StageError       — triggers Celery autoretry with exponential backoff.
        ValidationError  — non-retriable; on_failure marks the run FAILED.
    """
    run = get_run(run_id)

    if stage_name in (run.stage_results or {}):
        # Stage already completed on a prior attempt — skip without re-executing.
        # For the final stage, also ensure status is COMPLETED in case the
        # previous attempt checkpointed but died before writing COMPLETED.
        if final and run.status != "COMPLETED":
            checkpoint(run_id, stage_name, run.stage_results[stage_name], final=True)
        return run_id

    set_current_stage(run_id, stage_name)

    if random.random() < settings.stage_failure_rate:
        raise StageError(f"Simulated transient failure in {stage_name}")

    state = {"input_payload": run.input_payload, **(run.stage_results or {})}
    result = stage.execute(state)

    checkpoint(
        run_id,
        stage_name,
        result,
        attempt=task_self.request.retries,
        final=final,
    )
    return run_id


# ---------------------------------------------------------------------------
# Four stage tasks — one per pipeline step
# ---------------------------------------------------------------------------

_TASK_KWARGS = dict(
    bind=True,
    base=BaseWorkflowTask,
    autoretry_for=(StageError,),
    max_retries=settings.max_retries,
    retry_backoff=True,
    retry_backoff_max=60,
    retry_jitter=True,
)


@celery_app.task(name="workflow.ingest", **_TASK_KWARGS)
def ingest_task(self, run_id: str) -> str:
    return _run_stage(self, run_id, "INGEST", IngestStage())


@celery_app.task(name="workflow.match", **_TASK_KWARGS)
def match_task(self, run_id: str) -> str:
    return _run_stage(self, run_id, "MATCH", MatchStage())


@celery_app.task(name="workflow.validate", **_TASK_KWARGS)
def validate_task(self, run_id: str) -> str:
    return _run_stage(self, run_id, "VALIDATE", ValidateStage())


@celery_app.task(name="workflow.route", **_TASK_KWARGS)
def route_task(self, run_id: str) -> str:
    return _run_stage(self, run_id, "ROUTE", RouteStage(), final=True)
