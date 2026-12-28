"""Phase 5 reference refund agent (M8).

The agent talks to LLMs ONLY through the gateway (same pipeline as any
product team: per-team key, prompt registry, redaction, routing,
chaos header all apply). Tools execute on the mock orders DB.

Loop shape (works with the deterministic mock provider AND real LLMs):
1. LLM turn with tools offered. Tool calls execute immediately.
2. Tool execution is guardrailed deterministically (ToolExecutor):
   issue_refund refuses ineligible orders and amounts over the agent
   limit, telling the caller to escalate instead.
3. When the LLM stops calling tools, the agent's policy step looks at
   the (already looked-up) order: if no terminal action happened yet
   (the mock LLM never calls issue_refund itself), policy decides and
   the agent executes refund/escalate through the same executor, then
   one final gateway turn phrases the reply. With a real LLM that calls
   issue_refund itself, the policy step sees it done and skips.

Every gateway turn's x-tomato-request-id is collected, so a whole
conversation's traces link together in the trace store.
"""
import json
import logging
import re
import uuid
from dataclasses import dataclass, field

from .orders import Order, OrderStore, RefundPolicy

log = logging.getLogger("tomato.agent")

_ORDER_ID = re.compile(r"TMT-\d+")

AGENT_SYSTEM = (
    "You are Tomato's refund assistant. Use lookup_order to check an order "
    "before acting. Use issue_refund only for eligible orders up to "
    "₹5,000. For larger amounts use escalate_to_human. If the customer "
    "has not given an order id, ask for it — but only for refund/order "
    "requests. If the customer asks a general question unrelated to "
    "refunds or orders, just answer it helpfully and normally."
)

# Refund-intent words: a message with none of these (and no order id) is a
# general question, not a refund request missing its order id.
_REFUND_INTENT = re.compile(
    r"\b(refund|return|replace|cancel|tracking|track|delivery|delivered|"
    r"package|payment|invoice)\b", re.IGNORECASE)

TOOL_DEFS = [
    {"type": "function", "function": {
        "name": "lookup_order",
        "description": "Look up an order by id (format TMT-1001).",
        "parameters": {"type": "object",
                       "properties": {"order_id": {"type": "string"}},
                       "required": ["order_id"]}}},
    {"type": "function", "function": {
        "name": "issue_refund",
        "description": "Issue a refund for an eligible order up to ₹5,000.",
        "parameters": {"type": "object",
                       "properties": {"order_id": {"type": "string"}},
                       "required": ["order_id"]}}},
    {"type": "function", "function": {
        "name": "escalate_to_human",
        "description": "Escalate an order to a human agent (required above ₹5,000).",
        "parameters": {"type": "object",
                       "properties": {"order_id": {"type": "string"},
                                      "reason": {"type": "string"}},
                       "required": ["order_id", "reason"]}}},
]


def extract_order_id(text: str) -> str | None:
    m = _ORDER_ID.search(text or "")
    return m.group(0) if m else None


# --------------------------------------------------------------------------
# gateway client (in-process ASGI by default, real HTTP if configured)
# --------------------------------------------------------------------------
class GatewayClient:
    def __init__(self, app=None, base_url: str | None = None):
        self._app = app
        self._base_url = base_url

    async def chat(self, messages, api_key: str, tools=None, prompt=None,
                   chaos: str | None = None, model: str = "auto"):
        """Returns (status, data_dict, headers_dict_lowercase)."""
        import httpx
        body = {"model": model, "messages": messages, "temperature": 0}
        if tools:
            body["tools"] = tools
        if prompt:
            body["prompt"] = prompt
        headers = {"Authorization": f"Bearer {api_key}",
                   "Content-Type": "application/json"}
        if chaos:
            headers["X-Tomato-Chaos"] = chaos
        if self._app is not None:
            transport = httpx.ASGITransport(app=self._app)
            async with httpx.AsyncClient(transport=transport,
                                         base_url="http://tomato.internal") as c:
                resp = await c.post("/v1/chat/completions", json=body, headers=headers)
        else:
            async with httpx.AsyncClient(base_url=self._base_url, timeout=120) as c:
                resp = await c.post("/v1/chat/completions", json=body, headers=headers)
        try:
            data = resp.json()
        except Exception:  # noqa: BLE001
            data = {"error": {"message": resp.text[:300]}}
        return resp.status_code, data, {k.lower(): v for k, v in resp.headers.items()}


# --------------------------------------------------------------------------
# guardrailed tool execution on the orders DB
# --------------------------------------------------------------------------
class ToolExecutor:
    def __init__(self, store: OrderStore, policy: RefundPolicy):
        self.store = store
        self.policy = policy

    def execute(self, name: str, args: dict) -> dict:
        args = args or {}
        order_id = args.get("order_id")
        if name == "lookup_order":
            if not order_id:
                return {"error": "order_id is required"}
            order = self.store.get(order_id)
            if order is None:
                return {"error": "order_not_found", "order_id": order_id}
            return order.to_dict()
        if name == "issue_refund":
            order = self.store.get(order_id) if order_id else None
            if order is None:
                return {"error": "order_not_found", "order_id": order_id}
            if not order.refund_eligible:
                return {"error": "not_eligible",
                        "detail": order.ineligible_reason or "order is not refundable"}
            if order.amount_inr > self.policy.limit_inr:
                return {"error": "amount_exceeds_agent_limit",
                        "detail": f"₹{order.amount_inr:,} exceeds the "
                                  f"₹{self.policy.limit_inr:,} agent limit; "
                                  "use escalate_to_human instead"}
            return self.store.issue_refund(order_id).to_dict()
        if name == "escalate_to_human":
            order = self.store.get(order_id) if order_id else None
            if order is None:
                return {"error": "order_not_found", "order_id": order_id}
            return self.store.escalate(order_id, str(args.get("reason", ""))).to_dict()
        return {"error": "unknown_tool", "tool": name}


# --------------------------------------------------------------------------
# agent
# --------------------------------------------------------------------------
@dataclass
class TurnRecord:
    request_id: str
    provider: str | None = None
    model: str | None = None
    tool_calls: list = field(default_factory=list)
    text: str = ""


@dataclass
class ConversationResult:
    conversation_id: str
    outcome: str            # refund_issued|escalated|rejected|needs_more_info|answered|failed
    reply: str
    order_id: str | None = None
    order: dict | None = None
    action_detail: str = ""
    trace_request_ids: list = field(default_factory=list)
    turns: list = field(default_factory=list)
    chaos: str | None = None

    def to_dict(self) -> dict:
        return {"conversation_id": self.conversation_id, "outcome": self.outcome,
                "reply": self.reply, "order_id": self.order_id, "order": self.order,
                "action_detail": self.action_detail,
                "trace_request_ids": self.trace_request_ids,
                "turns": self.turns, "chaos": self.chaos}


class RefundAgent:
    def __init__(self, gateway: GatewayClient, orders: OrderStore,
                 policy: RefundPolicy | None = None,
                 prompt_id: str | None = "refund-triage", max_turns: int = 6):
        self.gateway = gateway
        self.orders = orders
        self.policy = policy or RefundPolicy()
        self.executor = ToolExecutor(orders, self.policy)
        self.prompt_id = prompt_id
        self.max_turns = max_turns

    def _prompt_ref(self, hint: str | None, user_message: str):
        if not self.prompt_id:
            return None
        return {"id": self.prompt_id,
                "variables": {"order_id": hint or "", "issue": user_message}}

    async def _chat_turn(self, messages, api_key, prompt_ref, chaos, tools):
        """One gateway call; drops a missing prompt ref once and retries."""
        status, data, hdrs = await self.gateway.chat(
            messages, api_key, tools=tools, prompt=prompt_ref, chaos=chaos)
        if prompt_ref and status == 404:
            code = ((data.get("error") or {}).get("code") or "")
            if code == "prompt_not_found":
                log.info("agent prompt %s not found — continuing without it",
                         self.prompt_id)
                status, data, hdrs = await self.gateway.chat(
                    messages, api_key, tools=tools, prompt=None, chaos=chaos)
        return status, data, hdrs

    async def run(self, user_message: str, api_key: str,
                  chaos: str | None = None) -> ConversationResult:
        conv_id = "conv_" + uuid.uuid4().hex[:12]
        hint = extract_order_id(user_message)
        result = ConversationResult(conversation_id=conv_id, outcome="failed",
                                    reply="", order_id=hint, chaos=chaos)
        prompt_ref = self._prompt_ref(hint, user_message)
        # Always send the agent system rules: with a prompt ref the gateway
        # prepends the rendered template to this system message, so the
        # general-question instruction applies on top of the refund prompt.
        messages: list[dict] = [{"role": "system", "content": AGENT_SYSTEM}]
        messages.append({"role": "user", "content": user_message})

        looked_up: Order | None = None
        terminal_action: str | None = None
        reply_text = ""

        for _ in range(self.max_turns):
            status, data, hdrs = await self._chat_turn(
                messages, api_key, prompt_ref, chaos, tools=TOOL_DEFS)
            rid = hdrs.get("x-tomato-request-id", "")
            if rid:
                result.trace_request_ids.append(rid)
            if status >= 400:
                err = (data.get("error") or {}).get("message", data)
                result.outcome = "failed"
                result.reply = f"gateway request failed (HTTP {status}): {err}"
                return self._finish(result, looked_up)
            msg = {}
            try:
                msg = data["choices"][0]["message"] or {}
            except Exception:  # noqa: BLE001
                msg = {}
            tool_calls = msg.get("tool_calls") or []
            text = msg.get("content") if isinstance(msg.get("content"), str) else ""
            result.turns.append(TurnRecord(
                request_id=rid, provider=hdrs.get("x-tomato-provider"),
                model=hdrs.get("x-tomato-model"),
                tool_calls=[tc.get("function", {}).get("name") for tc in tool_calls],
                text=text[:300]).__dict__)
            if not tool_calls:
                reply_text = text
                break
            messages.append(msg)
            for tc in tool_calls:
                fn = tc.get("function") or {}
                name = fn.get("name")
                raw_args = fn.get("arguments")
                if isinstance(raw_args, str):
                    try:
                        args = json.loads(raw_args) if raw_args else {}
                    except ValueError:
                        args = {}
                elif isinstance(raw_args, dict):
                    args = raw_args
                else:
                    args = {}
                if name == "lookup_order" and not args.get("order_id") and hint:
                    args["order_id"] = hint        # agent assists a lazy LLM
                exec_result = self.executor.execute(name, args)
                messages.append({"role": "tool",
                                 "tool_call_id": tc.get("id", "call"),
                                 "name": name,
                                 "content": json.dumps(exec_result)})
                if name == "lookup_order" and "error" not in exec_result:
                    looked_up = self.orders.get(exec_result["order_id"])
                elif name == "issue_refund" and "error" not in exec_result:
                    terminal_action = "refund"
                elif name == "escalate_to_human" and "error" not in exec_result:
                    terminal_action = "escalate"
        else:
            result.outcome = "failed"
            result.reply = "agent exceeded max turns without finishing"
            return self._finish(result, looked_up)

        # ---- policy step ----------------------------------------------------
        order = looked_up
        if order is None and hint:
            res = self.executor.execute("lookup_order", {"order_id": hint})
            if "error" not in res:
                order = self.orders.get(hint)
        result.order_id = order.order_id if order else hint

        if terminal_action == "refund":
            result.outcome = "refund_issued"
            result.action_detail = f"refund {order.refund_id} issued by LLM tool call" \
                if order else "refund issued"
            result.reply = reply_text or self._confirm_text(order, "refund")
        elif terminal_action == "escalate":
            result.outcome = "escalated"
            result.action_detail = f"escalated ({order.escalation_ticket}) by LLM tool call" \
                if order else "escalated"
            result.reply = reply_text or self._confirm_text(order, "escalate")
        elif order is None:
            if hint:
                result.outcome = "rejected"
                result.action_detail = "order not found"
                result.reply = (f"I'm sorry, I couldn't find an order with id {hint}. "
                                "Please double-check the order id.")
            elif reply_text and not _REFUND_INTENT.search(user_message or ""):
                # General question, not a refund request: keep the LLM's
                # actual answer instead of demanding an order id.
                result.outcome = "answered"
                result.reply = reply_text
            else:
                result.outcome = "needs_more_info"
                result.reply = ("Could you please share your order id "
                                "(format TMT-1001) so I can check your refund?")
        else:
            action, reason = self.policy.decide(order)
            result.action_detail = reason
            if action == "reject":
                result.outcome = "rejected"
                result.reply = (f"I'm sorry, order {order.order_id} can't be refunded: "
                                f"{reason}.")
            else:
                tool_name = "issue_refund" if action == "refund" else "escalate_to_human"
                args = {"order_id": order.order_id}
                if tool_name == "escalate_to_human":
                    args["reason"] = reason
                exec_result = self.executor.execute(tool_name, args)
                if "error" in exec_result:      # guardrail said no (defensive)
                    result.outcome = "failed"
                    result.reply = f"refund action blocked: {exec_result}"
                    return self._finish(result, order)
                result.outcome = "refund_issued" if action == "refund" else "escalated"
                note = (f"[Internal: {tool_name} completed for order {order.order_id}. "
                        "Confirm the outcome to the customer in one polite message.]")
                messages.append({"role": "user", "content": note})
                status, data, hdrs = await self._chat_turn(
                    messages, api_key, prompt_ref, chaos, tools=None)
                rid = hdrs.get("x-tomato-request-id", "")
                if rid:
                    result.trace_request_ids.append(rid)
                text = ""
                try:
                    text = data["choices"][0]["message"].get("content") or ""
                except Exception:  # noqa: BLE001
                    pass
                result.turns.append(TurnRecord(
                    request_id=rid, provider=hdrs.get("x-tomato-provider"),
                    model=hdrs.get("x-tomato-model"), tool_calls=[],
                    text=text[:300]).__dict__)
                result.reply = text or self._confirm_text(order, action)
        return self._finish(result, order)

    def _confirm_text(self, order: Order | None, action: str) -> str:
        if order is None:
            return "Done."
        if action == "refund":
            return (f"Your refund of ₹{order.amount_inr:,} for order "
                    f"{order.order_id} has been initiated ({order.refund_id}). "
                    "It should reach you in 5-7 business days.")
        return (f"Order {order.order_id} has been escalated to a human agent "
                f"(ticket {order.escalation_ticket}). They will contact you shortly.")

    def _finish(self, result: ConversationResult, order: Order | None) -> ConversationResult:
        if order is not None:
            result.order_id = order.order_id
            result.order = order.to_dict()
        return result
