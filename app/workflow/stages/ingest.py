from app.workflow.stages.base import Stage, ValidationError

_NUMERIC_FIELDS = [
    "customer_balance",
    "invoice_total", "invoice_applied", "invoice_rate",
    "payment_total", "payment_applied", "payment_rate",
    "credit_total", "credit_applied", "credit_rate",
    "adjustment_total", "adjustment_applied", "adjustment_rate",
]

_REQUIRED_FIELDS = ["customer_id"] + _NUMERIC_FIELDS


class IngestStage(Stage):
    name = "INGEST"

    def execute(self, state: dict) -> dict:
        payload = state["input_payload"]

        missing = [f for f in _REQUIRED_FIELDS if f not in payload]
        if missing:
            raise ValidationError(f"Missing required fields: {missing}")

        result: dict = {"customer_id": str(payload["customer_id"])}

        if "customer_name" in payload:
            result["customer_name"] = str(payload["customer_name"])

        for field in _NUMERIC_FIELDS:
            try:
                result[field] = float(payload[field])
            except (TypeError, ValueError):
                raise ValidationError(
                    f"Field '{field}' must be numeric, got {payload[field]!r}"
                )

        return result
