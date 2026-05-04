from abc import ABC, abstractmethod


class StageError(Exception):
    """Transient failure — Celery will retry this stage with exponential backoff."""


class ValidationError(Exception):
    """Non-retriable failure — bad input data; marks the run FAILED immediately."""


class Stage(ABC):
    """
    Pure function unit of the reconciliation pipeline.

    Each stage receives the full accumulated state dict and returns only its
    own output dict. It never touches the database or raises StageError itself
    — those concerns belong to the Celery task wrapper.

    State dict shape when a stage executes:
        {
            "input_payload": {...},       # raw submitted record, always present
            "INGEST":   {...} | missing,  # present if that stage already completed
            "MATCH":    {...} | missing,
            "VALIDATE": {...} | missing,
        }
    """

    name: str

    @abstractmethod
    def execute(self, state: dict) -> dict:
        """Return this stage's output. Raise ValidationError for non-retriable failures."""
