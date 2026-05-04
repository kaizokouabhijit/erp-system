import enum
import uuid

from sqlalchemy import Column, DateTime, String, Text
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import DeclarativeBase
from sqlalchemy.sql import func


class Base(DeclarativeBase):
    pass


class RunStatus(str, enum.Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


class StageName(str, enum.Enum):
    INGEST = "INGEST"
    MATCH = "MATCH"
    VALIDATE = "VALIDATE"
    ROUTE = "ROUTE"
    DONE = "DONE"


class WorkflowRun(Base):
    __tablename__ = "workflow_runs"

    run_id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    customer_id = Column(String(20), nullable=False)
    submission_hash = Column(String(64), unique=True, nullable=False)
    input_payload = Column(JSONB, nullable=False)
    status = Column(String(20), nullable=False, default=RunStatus.PENDING)
    current_stage = Column(String(20), nullable=True)
    stage_results = Column(JSONB, nullable=False, default=dict)
    retry_counts = Column(JSONB, nullable=False, default=dict)
    error_message = Column(Text, nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at = Column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )
