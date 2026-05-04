import asyncio
import hashlib
import json
from uuid import UUID

from fastapi import APIRouter, HTTPException, Query
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert

from app.api.schemas import (
    BatchRequest,
    BatchResponse,
    RetryResponse,
    RunListResponse,
    RunResponse,
    SingleRequest,
    SubmittedRun,
)
from app.db.crud import mark_running
from app.db.database import get_async_session
from app.db.models import WorkflowRun
from app.workflow.pipeline import submit_workflow

router = APIRouter()


def _submission_hash(customer_id: str, payload: dict) -> str:
    raw = f"{customer_id}:{json.dumps(payload, sort_keys=True)}"
    return hashlib.sha256(raw.encode()).hexdigest()


async def _lookup_run_id_by_hash(sub_hash: str) -> UUID:
    async with get_async_session() as session:
        row = await session.execute(
            select(WorkflowRun.run_id).where(WorkflowRun.submission_hash == sub_hash)
        )
        return row.scalar_one()


async def _insert_run(record_dict: dict) -> tuple[UUID | None, str, bool]:
    """
    Insert a WorkflowRun row using ON CONFLICT DO NOTHING.
    Returns (run_id, submission_hash, duplicate).
    run_id is None when it's a duplicate — caller should look it up by hash.
    """
    customer_id = str(record_dict["customer_id"])
    sub_hash = _submission_hash(customer_id, record_dict)

    stmt = (
        pg_insert(WorkflowRun)
        .values(
            customer_id=customer_id,
            submission_hash=sub_hash,
            input_payload=record_dict,
        )
        .on_conflict_do_nothing(index_elements=["submission_hash"])
        .returning(WorkflowRun.run_id)
    )

    async with get_async_session() as session:
        result = await session.execute(stmt)
        row = result.fetchone()

    if row is None:
        return None, sub_hash, True
    return row[0], sub_hash, False


@router.post("/reconcile/single", response_model=SubmittedRun, status_code=202)
async def reconcile_single(body: SingleRequest) -> SubmittedRun:
    record_dict = body.record.model_dump()
    run_id, sub_hash, duplicate = await _insert_run(record_dict)

    if duplicate:
        run_id = await _lookup_run_id_by_hash(sub_hash)
    else:
        await asyncio.to_thread(submit_workflow, str(run_id))

    return SubmittedRun(
        run_id=run_id,
        customer_id=str(record_dict["customer_id"]),
        duplicate=duplicate,
    )


@router.post("/reconcile/batch", response_model=BatchResponse, status_code=202)
async def reconcile_batch(body: BatchRequest) -> BatchResponse:
    results: list[SubmittedRun] = []
    submitted = 0
    duplicates_skipped = 0

    for record in body.records:
        record_dict = record.model_dump()
        run_id, sub_hash, duplicate = await _insert_run(record_dict)

        if duplicate:
            duplicates_skipped += 1
            run_id = await _lookup_run_id_by_hash(sub_hash)
        else:
            submitted += 1
            await asyncio.to_thread(submit_workflow, str(run_id))

        results.append(SubmittedRun(
            run_id=run_id,
            customer_id=str(record_dict["customer_id"]),
            duplicate=duplicate,
        ))

    return BatchResponse(submitted=submitted, duplicates_skipped=duplicates_skipped, results=results)


@router.get("/runs/{run_id}", response_model=RunResponse)
async def get_run(run_id: UUID) -> RunResponse:
    async with get_async_session() as session:
        run = await session.get(WorkflowRun, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail=f"Run {run_id} not found")
    return RunResponse.model_validate(run)


@router.get("/runs", response_model=RunListResponse)
async def list_runs(
    status: str | None = Query(None, description="Filter by status: PENDING, RUNNING, COMPLETED, FAILED"),
    customer_id: str | None = Query(None),
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
) -> RunListResponse:
    async with get_async_session() as session:
        base_query = select(WorkflowRun)
        if status:
            base_query = base_query.where(WorkflowRun.status == status.upper())
        if customer_id:
            base_query = base_query.where(WorkflowRun.customer_id == customer_id)

        count_result = await session.execute(
            select(func.count()).select_from(base_query.subquery())
        )
        total = count_result.scalar_one()

        rows = await session.execute(
            base_query.order_by(WorkflowRun.created_at.desc()).limit(limit).offset(offset)
        )
        runs = rows.scalars().all()

    return RunListResponse(
        total=total,
        limit=limit,
        offset=offset,
        runs=[RunResponse.model_validate(r) for r in runs],
    )


@router.post("/runs/{run_id}/retry", response_model=RetryResponse)
async def retry_run(run_id: UUID) -> RetryResponse:
    async with get_async_session() as session:
        run = await session.get(WorkflowRun, run_id)

    if run is None:
        raise HTTPException(status_code=404, detail=f"Run {run_id} not found")
    if run.status != "FAILED":
        raise HTTPException(
            status_code=409,
            detail=f"Run {run_id} has status '{run.status}'; only FAILED runs can be retried",
        )

    from_stage = run.current_stage or "INGEST"
    if from_stage == "DONE":
        from_stage = "INGEST"

    await asyncio.to_thread(mark_running, str(run_id))
    await asyncio.to_thread(submit_workflow, str(run_id), from_stage)

    return RetryResponse(
        run_id=run_id,
        status="RUNNING",
        message=f"Run re-enqueued from stage {from_stage}",
    )


@router.get("/health")
async def health() -> dict:
    return {"status": "ok"}
