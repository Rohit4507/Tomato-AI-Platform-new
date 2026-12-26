"""Mock orders DB + refund policy for the Phase 5 reference agent (M8).

In production these would be real services; here they are deterministic
in-memory records so the agent loop (LLM tool calls -> execution ->
policy) can be demonstrated and tested offline.

Policy (deterministic, provider-independent):
- order not found            -> reject
- refund_eligible is False   -> reject (with the stored reason)
- amount > ₹5,000            -> escalate to a human (agent limit)
- otherwise                  -> issue refund
"""
import time
import uuid
from dataclasses import dataclass, field

AGENT_REFUND_LIMIT_INR = 5_000


@dataclass
class Order:
    order_id: str
    customer_name: str
    item: str
    amount_inr: int
    status: str = "delivered"       # delivered | refund_initiated | escalated
    refund_eligible: bool = True
    ineligible_reason: str | None = None
    days_since_delivery: int = 0
    refund_id: str | None = None
    escalation_ticket: str | None = None
    updated_at: float = field(default_factory=time.time)

    def to_dict(self) -> dict:
        return {"order_id": self.order_id, "customer_name": self.customer_name,
                "item": self.item, "amount_inr": self.amount_inr,
                "status": self.status, "refund_eligible": self.refund_eligible,
                "ineligible_reason": self.ineligible_reason,
                "days_since_delivery": self.days_since_delivery,
                "refund_id": self.refund_id,
                "escalation_ticket": self.escalation_ticket}


_SEED = [
    Order("TMT-1001", "Aarav Sharma", "Wireless headphones", 999,
          refund_eligible=True, days_since_delivery=3),
    Order("TMT-1002", "Meera Iyer", "Refrigerator", 12_500,
          refund_eligible=True, days_since_delivery=6),
    Order("TMT-1003", "Rohan Das", "Digital gift card", 2_000,
          refund_eligible=False, ineligible_reason="digital goods are non-refundable",
          days_since_delivery=1),
    Order("TMT-1004", "Sara Khan", "Running shoes (damaged sole)", 2_499,
          refund_eligible=True, days_since_delivery=2),
]


class OrderStore:
    """In-memory stand-in for the orders service. Seeded deterministically."""

    def __init__(self, seed: bool = True):
        self._orders: dict[str, Order] = {}
        if seed:
            for o in _SEED:
                self._orders[o.order_id] = Order(
                    order_id=o.order_id, customer_name=o.customer_name,
                    item=o.item, amount_inr=o.amount_inr, status=o.status,
                    refund_eligible=o.refund_eligible,
                    ineligible_reason=o.ineligible_reason,
                    days_since_delivery=o.days_since_delivery)

    def get(self, order_id: str) -> Order | None:
        return self._orders.get(order_id)

    def list_orders(self) -> list[Order]:
        return list(self._orders.values())

    def issue_refund(self, order_id: str) -> Order | None:
        order = self._orders.get(order_id)
        if order is None:
            return None
        if order.status != "refund_initiated":
            order.status = "refund_initiated"
            order.refund_id = "rfnd_" + uuid.uuid4().hex[:10]
            order.updated_at = time.time()
        return order

    def escalate(self, order_id: str, reason: str = "") -> Order | None:
        order = self._orders.get(order_id)
        if order is None:
            return None
        if order.status != "escalated":
            order.status = "escalated"
            order.escalation_ticket = "esc_" + uuid.uuid4().hex[:10]
            order.updated_at = time.time()
        return order


class RefundPolicy:
    """The deterministic decision layer between LLM conversation and tools."""

    def __init__(self, limit_inr: int = AGENT_REFUND_LIMIT_INR):
        self.limit_inr = limit_inr

    def decide(self, order: Order | None) -> tuple[str, str]:
        """-> (action, reason): action in refund|escalate|reject."""
        if order is None:
            return "reject", "order not found"
        if not order.refund_eligible:
            return "reject", order.ineligible_reason or "order is not eligible for a refund"
        if order.amount_inr > self.limit_inr:
            return ("escalate",
                    f"amount ₹{order.amount_inr:,} exceeds the ₹{self.limit_inr:,} "
                    "agent limit — a human must handle this refund")
        return "refund", "eligible refund within agent limit"
