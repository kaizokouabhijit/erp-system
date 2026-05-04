from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class RecordPayload(BaseModel):
    customer_id: str
    customer_name: str | None = None
    customer_balance: float
    invoice_total: float
    invoice_applied: float
    invoice_rate: float
    payment_total: float
    payment_applied: float
    payment_rate: float
    credit_total: float
    credit_applied: float
    credit_rate: float
    adjustment_total: float
    adjustment_applied: float
    adjustment_rate: float


class SingleRequest(BaseModel):
    record: RecordPayload


class BatchRequest(BaseModel):
    records: list[RecordPayload] = Field(..., min_length=1)


class RunResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    run_id: UUID
    customer_id: str
    status: str
    current_stage: str | None
    stage_results: dict[str, Any]
    retry_counts: dict[str, Any]
    error_message: str | None


class SubmittedRun(BaseModel):
    run_id: UUID
    customer_id: str
    duplicate: bool


class BatchResponse(BaseModel):
    submitted: int
    duplicates_skipped: int
    results: list[SubmittedRun]


class RunListResponse(BaseModel):
    total: int
    limit: int
    offset: int
    runs: list[RunResponse]


class RetryResponse(BaseModel):
    run_id: UUID
    status: str
    message: str
