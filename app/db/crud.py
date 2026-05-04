import uuid as uuid_lib
from datetime import datetime, timedelta, timezone

from sqlalchemy import cast, select, update
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.sql import func

from app.db.database import get_sync_session
from app.db.models import WorkflowRun


def _to_uuid(run_id: str) -> uuid_lib.UUID:
    return uuid_lib.UUID(str(run_id))


# ---------------------------------------------------------------------------
# Reads
# ---------------------------------------------------------------------------

def get_run(run_id: str) -> WorkflowRun:
    """Fetch a WorkflowRun by run_id. Detaches the object before returning."""
    with get_sync_session() as session:
        run = session.get(WorkflowRun, _to_uuid(run_id))
        if run is None:
            raise ValueError(f"WorkflowRun {run_id!r} not found")
        session.expunge(run)
        return run


def get_stuck_runs(older_than_minutes: int = 10) -> list[WorkflowRun]:
    """Return RUNNING runs whose updated_at is older than the threshold."""
    threshold = datetime.now(timezone.utc) - timedelta(minutes=older_than_minutes)
    with get_sync_session() as session:
        runs = session.execute(
            select(WorkflowRun).where(
                WorkflowRun.status == "RUNNING",
                WorkflowRun.updated_at < threshold,
            )
        ).scalars().all()
        for run in runs:
            session.expunge(run)
        return list(runs)


# ---------------------------------------------------------------------------
# Writes
# ---------------------------------------------------------------------------

def set_current_stage(run_id: str, stage: str) -> None:
    """Mark the run RUNNING and record which stage is executing."""
    with get_sync_session() as session:
        session.execute(
            update(WorkflowRun)
            .where(WorkflowRun.run_id == _to_uuid(run_id))
            .values(status="RUNNING", current_stage=stage, updated_at=func.now())
        )


def checkpoint(
    run_id: str,
    stage: str,
    result: dict,
    attempt: int = 0,
    final: bool = False,
) -> None:
    """
    Atomically append stage output to stage_results and record the attempt count.
    If final=True the run is also marked COMPLETED in the same transaction,
    eliminating the gap between a successful ROUTE checkpoint and mark_completed.
    """
    new_status = "COMPLETED" if final else "RUNNING"
    new_stage = "DONE" if final else stage
    with get_sync_session() as session:
        session.execute(
            update(WorkflowRun)
            .where(WorkflowRun.run_id == _to_uuid(run_id))
            .values(
                stage_results=WorkflowRun.stage_results.op("||")(
                    cast({stage: result}, JSONB)
                ),
                retry_counts=WorkflowRun.retry_counts.op("||")(
                    cast({stage: attempt}, JSONB)
                ),
                status=new_status,
                current_stage=new_stage,
                updated_at=func.now(),
            )
        )


def mark_failed(run_id: str, error_message: str) -> None:
    with get_sync_session() as session:
        session.execute(
            update(WorkflowRun)
            .where(WorkflowRun.run_id == _to_uuid(run_id))
            .values(status="FAILED", error_message=error_message, updated_at=func.now())
        )


def mark_running(run_id: str) -> None:
    """Reset a FAILED run to RUNNING so it can be retried (Phase 4 retry endpoint)."""
    with get_sync_session() as session:
        session.execute(
            update(WorkflowRun)
            .where(WorkflowRun.run_id == _to_uuid(run_id))
            .values(status="RUNNING", error_message=None, updated_at=func.now())
        )
