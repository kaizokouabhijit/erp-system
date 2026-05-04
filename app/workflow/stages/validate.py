from app.workflow.stages.base import Stage

# Each rule is (flag_name, predicate). A tolerance of 0.01 absorbs floating-point
# drift; anything larger is a genuine applied-exceeds-total violation.
_RULES: list[tuple[str, object]] = [
    ("invoice_applied_exceeds_total",    lambda s: s["invoice_applied"]    > s["invoice_total"]    + 0.01),
    ("payment_applied_exceeds_total",    lambda s: s["payment_applied"]    > s["payment_total"]    + 0.01),
    ("credit_applied_exceeds_total",     lambda s: s["credit_applied"]     > s["credit_total"]     + 0.01),
    ("adjustment_applied_exceeds_total", lambda s: s["adjustment_applied"] > s["adjustment_total"] + 0.01),
]


def _classify_error(abs_delta: float, rule_flags: list[str]) -> str | None:
    if not rule_flags and abs_delta <= 0.05:
        return None
    if rule_flags:
        return "DATA_INTEGRITY_VIOLATION"
    if abs_delta <= 1.0:
        return "ROUNDING_ERROR"
    if abs_delta <= 50.0:
        return "COMPONENT_MISMATCH"
    return "EXCHANGE_RATE_ERROR"


class ValidateStage(Stage):
    """
    Runs business rule checks against the ingested record and the computed delta.

    Rule flags signal data integrity violations (applied > total).
    error_type provides a heuristic classification of what likely went wrong,
    mirroring the likely_cause() logic in reconcile.py.
    """

    name = "VALIDATE"

    def execute(self, state: dict) -> dict:
        ingest = state["INGEST"]
        match = state["MATCH"]

        rule_flags = [name for name, check in _RULES if check(ingest)]
        abs_delta = match["abs_delta"]
        is_valid = not rule_flags and abs_delta <= 0.05

        return {
            "is_valid": is_valid,
            "rule_flags": rule_flags,
            "error_type": _classify_error(abs_delta, rule_flags),
        }
