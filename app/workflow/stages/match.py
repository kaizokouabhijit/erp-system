from app.workflow.stages.base import Stage


class MatchStage(Stage):
    """
    Applies the ERP balance formula and computes the delta between
    the reported customer balance and the expected balance.

    ERP formula (from reconcile.py):
        expected = (inv_total - inv_applied) * inv_rate
                 - (pay_total - pay_applied) * pay_rate
                 - (crd_total - crd_applied) * crd_rate
                 + (adj_total - adj_applied) * adj_rate
    """

    name = "MATCH"

    def execute(self, state: dict) -> dict:
        s = state["INGEST"]

        expected = (
            (s["invoice_total"] - s["invoice_applied"]) * s["invoice_rate"]
            - (s["payment_total"] - s["payment_applied"]) * s["payment_rate"]
            - (s["credit_total"] - s["credit_applied"]) * s["credit_rate"]
            + (s["adjustment_total"] - s["adjustment_applied"]) * s["adjustment_rate"]
        )
        expected = round(expected, 2)
        delta = round(s["customer_balance"] - expected, 2)

        return {
            "expected_balance": expected,
            "delta": delta,
            "abs_delta": abs(delta),
        }
