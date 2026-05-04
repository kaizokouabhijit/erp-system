"""create workflow_runs

Revision ID: 0001
Revises:
Create Date: 2026-05-04
"""
import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB, UUID

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "workflow_runs",
        sa.Column(
            "run_id",
            UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column("customer_id", sa.String(20), nullable=False),
        sa.Column("submission_hash", sa.String(64), unique=True, nullable=False),
        sa.Column("input_payload", JSONB, nullable=False),
        sa.Column("status", sa.String(20), nullable=False, server_default="PENDING"),
        sa.Column("current_stage", sa.String(20), nullable=True),
        sa.Column("stage_results", JSONB, nullable=False, server_default="{}"),
        sa.Column("retry_counts", JSONB, nullable=False, server_default="{}"),
        sa.Column("error_message", sa.Text, nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
    )
    op.create_index("idx_customer_id", "workflow_runs", ["customer_id"])
    op.create_index("idx_status", "workflow_runs", ["status"])
    op.create_index(
        "idx_stage_results",
        "workflow_runs",
        ["stage_results"],
        postgresql_using="gin",
    )


def downgrade() -> None:
    op.drop_index("idx_stage_results", table_name="workflow_runs")
    op.drop_index("idx_status", table_name="workflow_runs")
    op.drop_index("idx_customer_id", table_name="workflow_runs")
    op.drop_table("workflow_runs")
