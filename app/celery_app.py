from celery import Celery

from app.config import settings

celery_app = Celery(
    "erp_reconciliation",
    broker=settings.redis_url,
    backend=settings.redis_url,
    include=["app.workflow.tasks", "app.workflow.pipeline"],
)

celery_app.conf.update(
    task_serializer="json",
    accept_content=["json"],
    result_serializer="json",
    timezone="UTC",
    enable_utc=True,
    task_track_started=True,
    worker_prefetch_multiplier=1,
    task_acks_late=True,
    beat_schedule={
        "resume-stuck-runs": {
            "task": "workflow.resume_stuck_runs",
            "schedule": 300.0,  # every 5 minutes
        }
    },
)
