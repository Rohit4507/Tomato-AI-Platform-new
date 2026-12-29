"""Gemini 3 thought signatures on the OpenAI-compatible path (Phase 9.2).

Gemini attaches extra_content.google.thought_signature to the tool calls
it makes and rejects later requests whose history has a function call
without one ("Function call is missing a thought_signature..."). Calls
signed by Gemini itself round-trip verbatim through this gateway (proven
in Phase 5/9 agent tests). Calls from OTHER providers in a failover chain
(e.g. Groq answering turn 1 under the cheapest policy) are unsigned;
Gemini documents the placeholder "skip_thought_signature_validator" for
exactly that case, and OpenAICompatProvider fills it in on Gemini-bound
requests only.
"""
import asyncio
import copy
import json

import httpx
import pytest

from tomato.providers.base import ModelInfo, ProviderError
from tomato.providers.openai_compat import (
    GEMINI_SIGNATURE_PLACEHOLDER,
    OpenAICompatProvider,
    fill_missing_thought_signatures,
)

SIG = "real-signature-from-gemini"


def _tc(cid="call_1", signature=None, extra=None):
    tc = {"id": cid, "type": "function",
          "function": {"name": "lookup_order", "arguments": "{}"}}
    if signature:
        tc["extra_content"] = {"google": {"thought_signature": signature}}
    if extra:
        tc["extra_content"] = extra
    return tc


def _payload_with(tool_calls):
    return {"model": "x", "messages": [
        {"role": "user", "content": "refund for TMT-1002"},
        {"role": "assistant", "content": "", "tool_calls": tool_calls},
        {"role": "tool", "tool_call_id": tool_calls[0]["id"],
         "content": "{\"status\": \"delivered\"}"}]}


# --------------------------------------------------------------------- unit
def test_placeholder_filled_for_unsigned_tool_call():
    payload = _payload_with([_tc()])
    out = fill_missing_thought_signatures(payload)
    tc = out["messages"][1]["tool_calls"][0]
    assert tc["extra_content"]["google"]["thought_signature"] == \
        GEMINI_SIGNATURE_PLACEHOLDER
    # everything else intact
    assert tc["function"] == {"name": "lookup_order", "arguments": "{}"}
    assert out["messages"][2]["content"] == '{"status": "delivered"}'


def test_real_signature_preserved_verbatim():
    payload = _payload_with([_tc(signature=SIG)])
    out = fill_missing_thought_signatures(payload)
    assert out is payload                      # nothing to do: same object


def test_fill_does_not_mutate_caller_payload():
    payload = _payload_with([_tc()])
    before = copy.deepcopy(payload)
    fill_missing_thought_signatures(payload)
    assert payload == before


def test_other_extra_content_keys_preserved():
    payload = _payload_with([_tc(extra={"google": {"other": 1}, "x": 2})])
    out = fill_missing_thought_signatures(payload)
    ec = out["messages"][1]["tool_calls"][0]["extra_content"]
    assert ec["x"] == 2 and ec["google"]["other"] == 1
    assert ec["google"]["thought_signature"] == GEMINI_SIGNATURE_PLACEHOLDER


def test_no_tool_history_unchanged():
    payload = {"messages": [{"role": "user", "content": "hello"}]}
    assert fill_missing_thought_signatures(payload) is payload
    assert fill_missing_thought_signatures({}) == {}


def test_payload_injection_gated_to_gemini_endpoints():
    gemini = OpenAICompatProvider(
        "gemini", "https://generativelanguage.googleapis.com/v1beta/openai",
        "k", [ModelInfo("gemini-3.5-flash-lite", "gemini", 1, 3)])
    groq = OpenAICompatProvider(
        "groq", "https://api.groq.com/openai/v1", "k",
        [ModelInfo("openai/gpt-oss-20b", "groq", 1, 3)])
    payload = _payload_with([_tc()])
    g = gemini._payload("gemini-3.5-flash-lite", payload, False)
    assert g["messages"][1]["tool_calls"][0]["extra_content"]["google"][
        "thought_signature"] == GEMINI_SIGNATURE_PLACEHOLDER
    r = groq._payload("openai/gpt-oss-20b", payload, False)
    assert "extra_content" not in r["messages"][1]["tool_calls"][0]


# ------------------------------------------------------- wire-level (strict)
def _strict_handler(seen):
    """Simulates Google's validation: any assistant tool_call in history
    without a google thought_signature -> the exact prod 400."""
    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        seen.append(body)
        for m in body.get("messages", []):
            for tc in m.get("tool_calls") or []:
                ec = (tc.get("extra_content") or {}).get("google") or {}
                if not ec.get("thought_signature"):
                    return httpx.Response(400, json={"error": {
                        "message": "Function call is missing a "
                                   "thought_signature in functionCall parts"}})
        return httpx.Response(200, json={
            "choices": [{"message": {"role": "assistant", "content": "done"},
                         "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 5, "completion_tokens": 2,
                      "total_tokens": 7}})
    return handler


def _install_mock_transport(monkeypatch, handler):
    class _Client(httpx.AsyncClient):
        def __init__(self, *a, **kw):
            kw["transport"] = httpx.MockTransport(handler)
            super().__init__(*a, **kw)
    monkeypatch.setattr(httpx, "AsyncClient", _Client)


def test_unsigned_history_gets_placeholder_on_the_wire(monkeypatch):
    seen = []
    _install_mock_transport(monkeypatch, _strict_handler(seen))
    gemini = OpenAICompatProvider(
        "gemini", "https://generativelanguage.googleapis.com/v1beta/openai",
        "k", [ModelInfo("gemini-3.5-flash-lite", "gemini", 1, 3)])

    async def go():
        # history as produced by a Groq turn 1 (no signature anywhere)
        return await gemini.complete("gemini-3.5-flash-lite",
                                     _payload_with([_tc()]))
    resp = asyncio.run(go())          # must NOT raise the prod 400
    assert resp["choices"][0]["message"]["content"] == "done"
    wire_tc = seen[0]["messages"][1]["tool_calls"][0]
    assert wire_tc["extra_content"]["google"]["thought_signature"] == \
        GEMINI_SIGNATURE_PLACEHOLDER


def test_signed_history_reaches_wire_unchanged(monkeypatch):
    seen = []
    _install_mock_transport(monkeypatch, _strict_handler(seen))
    gemini = OpenAICompatProvider(
        "gemini", "https://generativelanguage.googleapis.com/v1beta/openai",
        "k", [ModelInfo("gemini-3.5-flash-lite", "gemini", 1, 3)])

    async def go():
        return await gemini.complete("gemini-3.5-flash-lite",
                                     _payload_with([_tc(signature=SIG)]))
    asyncio.run(go())
    wire_tc = seen[0]["messages"][1]["tool_calls"][0]
    assert wire_tc["extra_content"]["google"]["thought_signature"] == SIG


def test_strict_handler_rejects_unsigned_without_fix(monkeypatch):
    """Control: the simulator really enforces what Google enforces —
    bypassing the provider (raw httpx) with unsigned history gets the 400."""
    seen = []
    _install_mock_transport(monkeypatch, _strict_handler(seen))

    async def go():
        async with httpx.AsyncClient() as c:
            return await c.post(
                "https://generativelanguage.googleapis.com/v1beta/openai"
                "/chat/completions",
                json=_payload_with([_tc()]))
    resp = asyncio.run(go())
    assert resp.status_code == 400
    assert "thought_signature" in resp.json()["error"]["message"]
