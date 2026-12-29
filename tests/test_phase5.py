"""Phase 5: refund agent — tool loop, policy guardrails, trace linkage, chaos."""
import asyncio
import json
import re
import time

import pytest
from fastapi.testclient import TestClient

from tomato.agent import ToolExecutor
from tomato.config import Settings
from tomato.main import create_app
from tomato.orders import OrderStore, RefundPolicy
from tomato.providers import MockProvider
from tomato.providers.base import ModelInfo, Provider
from tomato.traces import MemoryTraceStore


class ScriptedToolProvider(Provider):
    """Backup provider for the chaos test: real tool-call behaviour
    (lookup_order when asked about a refund/order, summary after tools)."""

    def __init__(self, name="backup"):
        self.name = name
        self.models = [ModelInfo(f"{name}-1", name, 2, 3, 1.0, 1.0, 100)]
        self.calls = 0

    async def complete(self, model, payload):
        self.calls += 1
        messages = payload.get("messages", []) or []
        for m in reversed(messages):
            if m.get("role") == "tool":
                return {"choices": [{"message": {"role": "assistant",
                                                 "content": "backup handled it"},
                                     "finish_reason": "stop"}],
                        "usage": {"prompt_tokens": 10, "completion_tokens": 5,
                                  "total_tokens": 15}}
        text = ""
        for m in reversed(messages):
            if m.get("role") == "user" and isinstance(m.get("content"), str):
                text = m["content"]
                break
        low = text.lower()
        if payload.get("tools") and ("refund" in low or "order" in low):
            m = re.search(r"TMT-\d+", text)
            oid = m.group(0) if m else "TMT-1001"
            return {"choices": [{"message": {"role": "assistant", "content": None,
                                             "tool_calls": [{
                                                 "id": "call_b1", "type": "function",
                                                 "function": {"name": "lookup_order",
                                                              "arguments": json.dumps({"order_id": oid})}}]},
                                 "finish_reason": "tool_calls"}],
                    "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}}
        return {"choices": [{"message": {"role": "assistant", "content": f"echo:{text}"},
                             "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}}

    async def stream(self, model, payload):
        yield b"data: [DONE]\n\n"


def make_app(providers, trace_store=None, **settings_kw):
    settings = Settings(eval_hooks_enabled=True, mock_enabled=False,
                        embedder="hash", **settings_kw)
    return create_app(settings=settings, providers=providers, trace_store=trace_store)


def team_key(client) -> str:
    return client.post("/api/eval/team", json={"rpm": 600}).json()["api_key"]


def converse(client, key, message, **extra):
    return client.post("/agent/conversations", json={"message": message, **extra},
                       headers={"Authorization": f"Bearer {key}"})


def _wait_traces(tstore, n, deadline_s=5.0):
    end = time.time() + deadline_s
    while time.time() < end:
        if asyncio.run(tstore.count()) >= n:
            return
        time.sleep(0.05)
    raise AssertionError(f"expected >= {n} traces, got {asyncio.run(tstore.count())}")


# ------------------------------------------------------------------ unit: tools
def test_tool_executor_guardrails():
    ex = ToolExecutor(OrderStore(), RefundPolicy())
    ok = ex.execute("lookup_order", {"order_id": "TMT-1001"})
    assert ok["amount_inr"] == 999 and "error" not in ok
    assert ex.execute("lookup_order", {"order_id": "TMT-9999"})["error"] == "order_not_found"
    # over the ₹5,000 agent limit -> refuse, point at escalate
    r = ex.execute("issue_refund", {"order_id": "TMT-1002"})
    assert r["error"] == "amount_exceeds_agent_limit" and "escalate" in r["detail"]
    # ineligible -> refuse
    r = ex.execute("issue_refund", {"order_id": "TMT-1003"})
    assert r["error"] == "not_eligible" and "non-refundable" in r["detail"]
    # happy path + idempotency, escalation path
    r = ex.execute("issue_refund", {"order_id": "TMT-1001"})
    assert r["status"] == "refund_initiated" and r["refund_id"]
    assert ex.execute("issue_refund", {"order_id": "TMT-1001"})["refund_id"] == r["refund_id"]
    r = ex.execute("escalate_to_human", {"order_id": "TMT-1002", "reason": "too big"})
    assert r["status"] == "escalated" and r["escalation_ticket"]
    assert ex.execute("escalate_to_human", {"order_id": "TMT-9999"})["error"] == "order_not_found"
    assert ex.execute("launch_missiles", {})["error"] == "unknown_tool"


def test_refund_policy_decide():
    p = RefundPolicy()
    store = OrderStore()
    assert p.decide(None)[0] == "reject"
    assert p.decide(store.get("TMT-1003"))[0] == "reject"
    assert p.decide(store.get("TMT-1002"))[0] == "escalate"
    assert p.decide(store.get("TMT-1001"))[0] == "refund"


# ------------------------------------------------------------- gate conversations
def test_agent_refund_issued_small_order():
    app = make_app([MockProvider()])
    client = TestClient(app)
    key = team_key(client)
    r = converse(client, key, "I want a refund for order TMT-1001, it arrived broken")
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["outcome"] == "refund_issued", body
    assert body["order_id"] == "TMT-1001"
    assert body["order"]["status"] == "refund_initiated" and body["order"]["refund_id"]
    assert len(body["trace_request_ids"]) >= 2       # multi-turn, linked traces
    assert app.state.order_store.get("TMT-1001").status == "refund_initiated"


def test_agent_escalates_large_order():
    app = make_app([MockProvider()])
    client = TestClient(app)
    key = team_key(client)
    r = converse(client, key, "Please refund order TMT-1002, the fridge is faulty")
    body = r.json()
    assert body["outcome"] == "escalated", body
    assert body["order"]["status"] == "escalated" and body["order"]["escalation_ticket"]
    assert "₹5,000" in body["action_detail"]


def test_agent_rejects_ineligible_order():
    app = make_app([MockProvider()])
    client = TestClient(app)
    key = team_key(client)
    r = converse(client, key, "Refund my order TMT-1003 please")
    body = r.json()
    assert body["outcome"] == "rejected", body
    assert "non-refundable" in body["reply"]
    assert app.state.order_store.get("TMT-1003").status == "delivered"   # untouched


def test_agent_unknown_order_and_missing_info():
    app = make_app([MockProvider()])
    client = TestClient(app)
    key = team_key(client)
    r = converse(client, key, "I want a refund for order TMT-9999")
    assert r.json()["outcome"] == "rejected"
    assert "TMT-9999" in r.json()["reply"]
    # (refund-without-id -> needs_more_info is covered by the policy branch
    # with real LLMs; the mock heuristic guesses TMT-1001 for refund texts,
    # so it cannot exercise that path deterministically)
    # general question (no refund intent, no order id) gets a direct answer
    r = converse(client, key, "hello, how are you today?")
    assert r.json()["outcome"] == "answered"
    assert "order id" not in r.json()["reply"].lower().split("mock response")[0]


def test_agent_conversation_endpoint_and_auth():
    app = make_app([MockProvider()])
    client = TestClient(app)
    assert client.post("/agent/conversations", json={"message": "hi"}).status_code == 401
    key = team_key(client)
    r = converse(client, key, "Refund order TMT-1004, damaged shoes")
    assert r.status_code == 200 and r.json()["outcome"] == "refund_issued"
    cid = r.json()["conversation_id"]
    got = client.get(f"/agent/conversations/{cid}",
                     headers={"Authorization": f"Bearer {key}"})
    assert got.status_code == 200 and got.json()["conversation_id"] == cid
    assert client.get("/agent/conversations/conv_missing",
                      headers={"Authorization": f"Bearer {key}"}).status_code == 404
    order = client.get("/agent/orders/TMT-1004",
                       headers={"Authorization": f"Bearer {key}"}).json()["order"]
    assert order["status"] == "refund_initiated"


def test_agent_traces_linked_by_request_id():
    tstore = MemoryTraceStore()
    app = make_app([MockProvider()], trace_store=tstore)
    with TestClient(app) as client:
        key = team_key(client)
        body = converse(client, key,
                        "I need a refund for order TMT-1001 please").json()
        assert body["outcome"] == "refund_issued"
        _wait_traces(tstore, len(body["trace_request_ids"]))
    recs = asyncio.run(tstore.recent(limit=50))
    by_id = {r["request_id"]: r for r in recs}
    for rid in body["trace_request_ids"]:
        assert rid in by_id, rid                     # every turn traceable
        assert by_id[rid]["prompt_id"] == "refund-triage"   # agent runs on the prompt
        assert by_id[rid]["status"] == 200


# ------------------------------------------------------------------------ chaos
def test_agent_chaos_falls_back_and_still_works():
    backup = ScriptedToolProvider()
    tstore = MemoryTraceStore()
    app = make_app([MockProvider(), backup], trace_store=tstore)
    with TestClient(app) as client:
        key = team_key(client)
        r = converse(client, key, "I want a refund for order TMT-1001",
                     chaos="fail-provider=mock")
        body = r.json()
        assert body["outcome"] == "refund_issued", body
        assert backup.calls >= 1                     # gateway fell back to backup
        _wait_traces(tstore, len(body["trace_request_ids"]))
    recs = asyncio.run(tstore.recent(limit=50))
    by_id = {r["request_id"]: r for r in recs}
    chaos_seen = any(a.get("outcome") == "chaos"
                     for rid in body["trace_request_ids"]
                     for a in (by_id[rid]["attempts"] or []))
    assert chaos_seen                                # chaos attempt recorded in trace


def test_agent_chaos_single_provider_fails_gracefully():
    app = make_app([MockProvider()])
    client = TestClient(app)
    key = team_key(client)
    r = converse(client, key, "I want a refund for order TMT-1001",
                 chaos="fail-provider=mock")
    body = r.json()
    assert body["outcome"] == "failed"
    assert "503" in body["reply"]
    assert app.state.order_store.get("TMT-1001").status == "delivered"   # no half-state
