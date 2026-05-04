from app.workflow.stages.base import Stage

# Thresholds mirror the plan's decision table.
_TOLERANCE = 0.05
_REVIEW_LIMIT = 50.0


class RouteStage(Stage):
    """
    Produces the final reconciliation decision for a customer record.

    Decisions:
        AUTO_APPROVED   — delta within rounding tolerance, no rule violations
        FLAG_FOR_REVIEW — delta above tolerance but below escalation threshold
        ESCALATE        — large delta or data integrity violation
    """

    name = "ROUTE"

    def execute(self, state: dict) -> dict:
        validate = state["VALIDATE"]
        abs_delta = state["MATCH"]["abs_delta"]

        if validate["rule_flags"]:
            decision = "ESCALATE"
        elif abs_delta <= _TOLERANCE:
            decision = "AUTO_APPROVED"
        elif abs_delta <= _REVIEW_LIMIT:
            decision = "FLAG_FOR_REVIEW"
        else:
            decision = "ESCALATE"

        return {"decision": decision}
