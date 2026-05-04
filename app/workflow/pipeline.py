from celery import chain as celery_chain

from app.celery_app import celery_app
from app.db.crud import get_stuck_runs
from app.workflow.tasks import ingest_task, match_task, route_task, validate_task

_STAGE_ORDER = ["INGEST", "MATCH", "VALIDATE", "ROUTE"]
_STAGE_TASKS = {
    "INGEST":   ingest_task,
    "MATCH":    match_task,
    "VALIDATE": validate_task,
    "ROUTE":    route_task,
}


def submit_workflow(run_id: str, from_stage: str = "INGEST") -> None:
    """
    Build and enqueue a Celery chain starting from from_stage.
    Stages before from_stage are omitted — their outputs already exist
    in stage_results, so each task's idempotency guard will skip them
    if the chain is resumed mid-pipeline.
    """
    start_idx = _STAGE_ORDER.index(from_stage)
    tasks = [_STAGE_TASKS[s].si(run_id) for s in _STAGE_ORDER[start_idx:]]
    celery_chain(*tasks).apply_async()


@celery_app.task(name="workflow.resume_stuck_runs")
def resume_stuck_runs() -> None:
    """
    Periodic Beat task: find RUNNING runs whose updated_at is stale
    (worker likely died mid-pipeline) and re-enqueue them from their
    last recorded stage. The idempotency guard in each task prevents
    double-execution of already-checkpointed stages.
    """
    stuck = get_stuck_runs(older_than_minutes=10)
    for run in stuck:
        from_stage = run.current_stage or "INGEST"
        if from_stage == "DONE":
            continue
        submit_workflow(str(run.run_id), from_stage=from_stage)
