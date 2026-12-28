"""Phase 3: PII redaction, JSON-schema repair, semantic cache, traces, Postgres."""
import os
import asyncio
import copy
import json
import time

import pytest
from fastapi.testclient import TestClient

from tomato.cache import HashEmbedder, SemanticCache, cosine, entities
from tomato.config import Settings
from tomato.main import create_app
from tomato.pii import Redactor, redact_for_log, verhoeff_valid
from tomato.providers.base import ModelInfo, Provider
from tomato.traces import MemoryTraceStore


def _verhoeff_check_digit(base: str) -> str:
    from tomato.pii import _VERHOEFF_D, _VERHOEFF_P
    c = 0
    for i, ch in enumerate(reversed(base), start=1):
        c = _VERHOEFF_D[c][_VERHOEFF_P[i % 8][int(ch)]]
    return str([0, 4, 3, 2, 1, 5, 6, 7, 8, 9][c])


AADHAAR = "23456789012" + _verhoeff_check_digit("23456789012")   # checksum-valid
AADHAAR_BAD = AADHAAR[:-1] + str((int(AADHAAR[-1]) + 1) % 10)


# --------------------------------------------------------------------- PII unit
def test_verhoeff_aadhaar_detection():
    assert verhoeff_valid(AADHAAR)
    assert not verhoeff_valid(AADHAAR_BAD)
    r = Redactor()
    out = r.redact(f"aadhaar {AADHAAR[:4]} {AADHAAR[4:8]} {AADHAAR[8:]} end")
    assert "[[AADHAAR_1]]" in out and AADHAAR[:4] not in out
    r2 = Redactor()   # checksum-invalid 12-digit runs are NOT aadhaar
    out2 = r2.redact(f"tracking {AADHAAR_BAD} end")
    assert AADHAAR_BAD in out2


def test_pii_all_types_redact_and_restore():
    text = ("phone +91 98765 43210, backup 8765432109, pan ABCDE1234F, "
            "card 4111 1111 1111 1111, mail raju.k@gmail.com, upi raju@okhdfcbank, "
            "ifsc HDFC0001234, devaphone ९८७६५४३२१०, "
            "badcard 4111 1111 1111 1112, order ORD-12345")
    r = Redactor()
    red = r.redact(text)
    for raw in ("98765", "8765432109", "ABCDE1234F", "4111 1111 1111 1111",
                "gmail.com", "okhdfcbank", "HDFC0001234", "९८७६"):
        assert raw not in red, raw
    assert "4111 1111 1111 1112" in red          # Luhn-invalid: untouched
    assert "ORD-12345" in red                     # order id is not PII
    for ph in ("[[PHONE_1]]", "[[PAN_1]]", "[[CARD_1]]", "[[EMAIL_1]]",
               "[[UPI_1]]", "[[IFSC_1]]", "[[PHONE_3]]"):
        assert ph in red, ph
    assert r.restore(red) == text
    assert set(r.found) == {"PHONE", "PAN", "CARD", "EMAIL", "UPI", "IFSC"}


def test_stream_restorer_split_placeholder():
    r = Redactor()
    r.redact("call 9876543210")                    # mapping: [[PHONE_1]]
    sr = r.new_stream_restorer()
    out = "".join(sr.feed(p) for p in ["call [[PHO", "NE_1]] or [[PH", "ONE_1]]!"]) + sr.flush()
    assert out == "call 9876543210 or 9876543210!"
    sr2 = r.new_stream_restorer()                  # literal brackets pass through
    out2 = "".join(sr2.feed(p) for p in ["arr [[1]]…", "done"]) + sr2.flush()
    assert "[[1]]" in out2


def test_redact_messages_multimodal_and_tool_args_and_log():
    r = Redactor()
    msgs = [{"role": "user", "content": [{"type": "text",
                                          "text": "mail me at a@b.com"}]},
            {"role": "assistant", "content": None,
             "tool_calls": [{"function": {"arguments": "{\"phone\": \"9876543210\"}"}}]}]
    out = r.redact_messages(msgs)
    assert "a@b.com" not in out[0]["content"][0]["text"]
    assert "9876543210" not in out[1]["tool_calls"][0]["function"]["arguments"]
    assert "9876543210" not in redact_for_log("phone 9876543210")


def test_entity_fingerprint_amounts_negation_ids():
    assert entities("refund ₹5,000") == entities("refund 5000 rupees")
    assert entities("refund ₹500") != entities("refund ₹5000")
    assert entities("refund $500") != entities("refund ₹500")
    assert entities("pay 5 lakh rupees") == entities("pay 500000 rupees")
    assert entities("I want to cancel") != entities("I do not want to cancel")
    assert "id:ord12345" in entities("order ORD-12345 status?")
    assert "pct:500" in entities("discount 5% today") or \
        "pct:500" == next(iter(entities("discount 5% today")))
    # prefix antonyms + scope words must never collide with their base forms
    assert entities("non-refundable item") != entities("refundable item")
    assert entities("nonrefundable item") != entities("refundable item")
    assert entities("unpaid invoice") != entities("paid invoice")
    assert entities("above 500 rupees") != entities("below 500 rupees")


# ------------------------------------------------------------------ HTTP helpers
class CaptureProvider(Provider):
    """Counts calls, records payloads, answers by echoing the last user text
    (or pops scripted responses). Prices 1.0/1.0 USD per 1M -> usage cost
    control is deterministic: 15 tokens * 1.0 * 85 = 1275 micro-INR."""

    def __init__(self, name="cap", scripted=None, stream_chunks=None):
        self.name = name
        self.models = [ModelInfo(f"{name}-1", name, 1, 3, 1.0, 1.0, 100)]
        self.calls = 0
        self.payloads = []
        self._scripted = list(scripted or [])
        self.stream_chunks = stream_chunks

    def _answer(self, model, payload):
        if self._scripted:
            return self._scripted.pop(0)
        last = ""
        for m in payload.get("messages", []):
            if m.get("role") == "user" and isinstance(m.get("content"), str):
                last = m["content"]
        return {"id": f"{self.name}-resp", "model": model,
                "choices": [{"message": {"role": "assistant",
                                         "content": f"ans:{last}"},
                             "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 10, "completion_tokens": 5,
                          "total_tokens": 15}}

    async def complete(self, model, payload):
        self.calls += 1
        self.payloads.append(copy.deepcopy(payload))
        return self._answer(model, payload)

    async def stream(self, model, payload):
        self.calls += 1
        self.payloads.append(copy.deepcopy(payload))
        for chunk in self.stream_chunks or []:
            yield chunk


def make_app(provider, trace_store=None, **settings_kw):
    settings = Settings(eval_hooks_enabled=True, mock_enabled=False,
                        embedder="hash", **settings_kw)
    return create_app(settings=settings, providers=[provider],
                      trace_store=trace_store)


def make_team(client, **payload) -> str:
    r = client.post("/api/eval/team", json=payload)
    assert r.status_code == 200, r.text
    return r.json()["api_key"]


def chat(client, key, content, **extra):
    body = {"model": "auto", "messages": [{"role": "user", "content": content}], **extra}
    return client.post("/v1/chat/completions", json=body,
                       headers={"Authorization": f"Bearer {key}"})


# ------------------------------------------------------------------- PII on wire
def test_pii_provider_never_sees_raw_response_restored():
    cap = CaptureProvider()
    client = TestClient(make_app(cap))
    key = make_team(client)
    r = chat(client, key, f"call me on 9876543210, aadhaar {AADHAAR}")
    assert r.status_code == 200, r.text
    seen = cap.payloads[0]["messages"][0]["content"]
    assert "9876543210" not in seen and AADHAAR not in seen
    assert "[[PHONE_1]]" in seen and "[[AADHAAR_1]]" in seen
    # echo answer contained placeholders -> restored for the client
    assert "9876543210" in r.json()["choices"][0]["message"]["content"]
    assert AADHAAR in r.json()["choices"][0]["message"]["content"] or \
        AADHAAR[:4] in r.json()["choices"][0]["message"]["content"]


def _sse(content_pieces, model="cap-1"):
    out = []
    for p in content_pieces:
        out.append(f'data: {json.dumps({"id": "x", "object": "chat.completion.chunk", "model": model, "choices": [{"index": 0, "delta": {"content": p}}]})}\n\n'.encode())
    out.append(b'data: {"id":"x","choices":[],"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}\n\n')
    out.append(b"data: [DONE]\n\n")
    return out


def test_pii_streaming_restore_across_chunks():
    cap = CaptureProvider(stream_chunks=_sse(["reach me [[PHO", "NE_1]] anytime"]))
    client = TestClient(make_app(cap))
    key = make_team(client)
    r = chat(client, key, "my number is 9876543210", stream=True)
    assert r.status_code == 200, r.text
    body = r.text
    assert "9876543210" in body
    assert "[[PHONE" not in body
    assert "[DONE]" in body


# ----------------------------------------------------------------------- cache
def test_cache_exact_hit_and_zero_settle():
    cap = CaptureProvider()
    client = TestClient(make_app(cap))
    key = make_team(client)
    r1 = chat(client, key, "what is the refund policy?")
    assert r1.status_code == 200 and r1.headers["x-tomato-cache"] == "miss"
    spent1 = client.get("/v1/usage", headers={"Authorization": f"Bearer {key}"}).json()["spent_micro_inr"]
    assert spent1 == 1275, spent1   # 15 tokens * $1.0/1M * 85 INR/USD * 1e6
    r2 = chat(client, key, "what is the refund policy?")
    assert r2.headers["x-tomato-cache"] == "hit_exact"
    assert cap.calls == 1
    spent2 = client.get("/v1/usage", headers={"Authorization": f"Bearer {key}"}).json()["spent_micro_inr"]
    assert spent2 == spent1         # cache hit settled at 0


def test_cache_amount_guard_rs500_vs_rs5000():
    cap = CaptureProvider()
    client = TestClient(make_app(cap))
    key = make_team(client)
    chat(client, key, "How much refund for damaged item worth ₹500?")
    r = chat(client, key, "How much refund for damaged item worth ₹5000?")
    assert r.headers["x-tomato-cache"] == "miss"     # never serve wrong amount
    assert cap.calls == 2
    assert "5000" in r.json()["choices"][0]["message"]["content"]


def test_cache_negation_guard():
    cap = CaptureProvider()
    client = TestClient(make_app(cap))
    key = make_team(client)
    chat(client, key, "I want to cancel my order")
    r = chat(client, key, "I do not want to cancel my order")
    assert r.headers["x-tomato-cache"] == "miss"
    assert cap.calls == 2


def test_cache_non_prefix_and_scope_guard():
    cap = CaptureProvider()
    client = TestClient(make_app(cap))
    # budgeted team: cache must default ON now (M4 reachable with {budget_inr})
    key = make_team(client, budget_inr=100)
    chat(client, key, "Is this item refundable?")
    r = chat(client, key, "Is this item non-refundable?")
    assert r.headers["x-tomato-cache"] == "miss"      # non- prefix antonym
    assert cap.calls == 2
    r = chat(client, key, "Is this item refundable?")
    assert r.headers["x-tomato-cache"] == "hit_exact"  # default-on proven
    assert cap.calls == 2
    chat(client, key, "refund above 500 rupees limit?")
    r = chat(client, key, "refund below 500 rupees limit?")
    assert r.headers["x-tomato-cache"] == "miss"      # scope/antonym guard
    assert cap.calls == 4


def test_cache_header_off_bypasses():
    cap = CaptureProvider()
    client = TestClient(make_app(cap))
    key = make_team(client)
    chat(client, key, "how do I change my address?")
    r = client.post("/v1/chat/completions",
                    json={"model": "auto", "messages": [
                        {"role": "user", "content": "how do I change my address?"}]},
                    headers={"Authorization": f"Bearer {key}",
                             "X-Tomato-Cache": "off"})
    assert r.headers["x-tomato-cache"] == "bypass"
    assert cap.calls == 2


def test_cache_semantic_hit_paraphrase():
    cap = CaptureProvider()
    client = TestClient(make_app(cap))
    key = make_team(client, cache_threshold=0.7)   # hash embedder: cosine 0.765
    chat(client, key, "How do I reset my password?")
    r = chat(client, key, "How can I reset my password?")
    assert r.headers["x-tomato-cache"] == "hit_semantic"
    assert cap.calls == 1


def test_cache_cross_team_isolation():
    cap = CaptureProvider()
    client = TestClient(make_app(cap))
    k1, k2 = make_team(client), make_team(client)
    chat(client, k1, "same question for everyone")
    r = chat(client, k2, "same question for everyone")
    assert r.headers["x-tomato-cache"] == "miss"     # other team's entry invisible
    assert cap.calls == 2


def test_cache_bypasses_tools_temperature_pii():
    cap = CaptureProvider()
    client = TestClient(make_app(cap))
    key = make_team(client)
    tools = [{"type": "function", "function": {"name": "look", "parameters": {}}}]
    chat(client, key, "lookup this", tools=tools)
    r = chat(client, key, "lookup this", tools=tools)
    assert r.headers["x-tomato-cache"] == "bypass" and cap.calls == 2
    chat(client, key, "creative story", temperature=0.7)
    r = chat(client, key, "creative story", temperature=0.7)
    assert r.headers["x-tomato-cache"] == "bypass" and cap.calls == 4
    chat(client, key, "call 9876543210 back")
    r = chat(client, key, "call 9876543210 back")
    assert r.headers["x-tomato-cache"] == "bypass" and cap.calls == 6


def test_cache_ttl_expiry():
    cap = CaptureProvider()
    client = TestClient(make_app(cap))
    key = make_team(client, cache_ttl_s=1)
    chat(client, key, "short lived answer")
    time.sleep(1.1)
    r = chat(client, key, "short lived answer")
    assert r.headers["x-tomato-cache"] == "miss"
    assert cap.calls == 2


def test_cache_hit_replayed_as_stream():
    cap = CaptureProvider()
    client = TestClient(make_app(cap))
    key = make_team(client)
    chat(client, key, "stream my cached answer please")
    r = chat(client, key, "stream my cached answer please", stream=True)
    assert r.headers["x-tomato-cache"] == "hit_exact"
    assert r.status_code == 200
    content = ""
    for line in r.text.splitlines():
        if line.startswith("data:") and "[DONE]" not in line:
            obj = json.loads(line[5:])
            for ch in obj.get("choices") or []:
                content += (ch.get("delta") or {}).get("content") or ""
    assert content.strip() == "ans:stream my cached answer please"
    assert "[DONE]" in r.text
    assert cap.calls == 1


def test_cache_stats_endpoint():
    cap = CaptureProvider()
    client = TestClient(make_app(cap))
    key = make_team(client)
    chat(client, key, "stats please")
    chat(client, key, "stats please")
    u = client.get("/v1/usage", headers={"Authorization": f"Bearer {key}"}).json()
    assert u["cache"]["hits_exact"] == 1 and u["cache"]["misses"] == 1
    st = client.get("/api/status").json()
    assert st["cache"]["embedder"] == "hash-ngram" and st["cache"]["entries"] >= 1


# ------------------------------------------------------------------ JSON schema
SCHEMA = {"type": "object",
          "properties": {"x": {"type": "integer"}},
          "required": ["x"], "additionalProperties": False}
RF = {"response_format": {"type": "json_schema",
                          "json_schema": {"name": "s", "schema": SCHEMA}}}


def _json_resp(text):
    return {"choices": [{"message": {"role": "assistant", "content": text},
                         "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}}


def test_schema_repair_once_then_success():
    cap = CaptureProvider(scripted=[_json_resp('{"x": "not-a-number"}'),
                                     _json_resp('{"x": 42}')])
    client = TestClient(make_app(cap))
    key = make_team(client)
    r = chat(client, key, "give me x", **RF)
    assert r.status_code == 200, r.text
    assert json.loads(r.json()["choices"][0]["message"]["content"]) == {"x": 42}
    assert cap.calls == 2      # exactly one repair retry
    repair_msgs = cap.payloads[1]["messages"]
    assert "did not match the required JSON schema" in repair_msgs[-1]["content"]


def test_schema_still_invalid_after_repair_502():
    cap = CaptureProvider(scripted=[_json_resp('{"y": 1}'), _json_resp('{"y": 2}')])
    client = TestClient(make_app(cap))
    key = make_team(client)
    r = chat(client, key, "give me x", **RF)
    assert r.status_code == 502
    assert r.json()["error"]["code"] == "schema_validation_failed"
    assert cap.calls == 2


def test_schema_valid_first_try_and_bad_client_schema_400():
    cap = CaptureProvider(scripted=[_json_resp('```json\n{"x": 7}\n```')])
    client = TestClient(make_app(cap))
    key = make_team(client)
    r = chat(client, key, "give me x", **RF)     # fenced JSON also accepted
    assert r.status_code == 200 and cap.calls == 1
    bad_rf = {"response_format": {"type": "json_schema",
                                  "json_schema": {"name": "b",
                                                  "schema": {"type": "nonsense-xyz"}}}}
    r2 = chat(client, key, "give me x", **bad_rf)
    assert r2.status_code == 400 and cap.calls == 1   # never reached provider


# ----------------------------------------------------------------------- traces
def _wait_traces(tstore, n, deadline_s=5.0):
    """The pipeline worker runs in TestClient's portal loop; poll the store
    (loop-agnostic) instead of awaiting queue.join() across loops."""
    end = time.time() + deadline_s
    while time.time() < end:
        if asyncio.run(tstore.count()) >= n:
            return
        time.sleep(0.05)
    raise AssertionError(f"expected >= {n} traces, got {asyncio.run(tstore.count())}")


def test_trace_records_and_cache_hit_traced():
    cap = CaptureProvider()
    tstore = MemoryTraceStore()
    app = make_app(cap, trace_store=tstore)
    with TestClient(app) as client:
        key = make_team(client)
        chat(client, key, "trace me please")
        chat(client, key, "trace me please")     # cache hit
        _wait_traces(tstore, 2)
    recs = asyncio.run(tstore.recent(limit=10))
    assert len(recs) == 2
    miss = [r for r in recs if r["cache_status"] == "miss"][0]
    hit = [r for r in recs if r["cache_status"] == "hit_exact"][0]
    assert miss["provider"] == "cap" and miss["status"] == 200
    assert miss["total_tokens"] == 15 and miss["cost_micro_inr"] == 1275
    assert miss["attempts"][0]["outcome"] == "succeeded"
    assert miss["route"] == "cheapest" and miss["prompt_preview"]
    assert hit["cost_micro_inr"] == 0


def test_trace_preview_has_no_raw_pii():
    cap = CaptureProvider()
    tstore = MemoryTraceStore()
    app = make_app(cap, trace_store=tstore)
    with TestClient(app) as client:
        key = make_team(client)
        chat(client, key, "call 9876543210 about order")
        _wait_traces(tstore, 1)
    recs = asyncio.run(tstore.recent(limit=5))
    assert recs and "9876543210" not in recs[0]["prompt_preview"]
    assert "[[PHONE_1]]" in recs[0]["prompt_preview"]


# -------------------------------------------------------------------- Postgres
PG_DSN = os.environ.get("TOMATO_TEST_PG_DSN",
                      "host=/tmp port=5433 user=postgres dbname=postgres")


def _pg_available() -> bool:
    try:
        import psycopg
        with psycopg.connect(PG_DSN, connect_timeout=2) as c:
            c.execute("SELECT 1")
        return True
    except Exception:
        return False


@pytest.mark.skipif(not _pg_available(), reason="local Postgres not running")
def test_postgres_team_and_trace_stores():
    from tomato.pgstore import PostgresTeamStore, PostgresTraceStore
    from tomato.traces import TraceRecord

    ts = PostgresTraceStore(PG_DSN)
    ts.ensure_schema()
    tms = PostgresTeamStore(PG_DSN)
    tms.ensure_schema()
    team, raw_key = tms.create_eval_team(
        {"name": "pg-test", "rpm": 30, "blocked_topics": ["Spam"], "policy": "fastest"})
    try:
        # fresh store + refresh sees the team (this is the 1s poll path)
        tms2 = PostgresTeamStore(PG_DSN)
        assert asyncio.run(tms2.refresh_async()) >= 1
        got = tms2.authenticate(f"Bearer {raw_key}")
        assert got is not None and got.id == team.id
        assert got.policy == "fastest" and got.blocked_topics == ["spam"]
        # control-plane update lands in cache immediately
        tms2.update_team(team.id, rpm=99)
        assert tms2.get_team(team.id).rpm == 99

        rec = TraceRecord(request_id="req_pgtest_1", team_id=team.id, route="fastest",
                          provider="cap", model="cap-1", status=200,
                          total_tokens=15, cost_micro_inr=1275,
                          prompt_preview="hello [[PHONE_1]]")
        asyncio.run(ts.write_batch([rec]))
        assert asyncio.run(ts.count(team_id=team.id)) == 1
        recent = asyncio.run(ts.recent(limit=5, team_id=team.id))
        assert recent[0]["request_id"] == "req_pgtest_1"
        assert recent[0]["cost_micro_inr"] == 1275
    finally:
        import psycopg
        with psycopg.connect(PG_DSN) as c:
            c.execute("DELETE FROM traces WHERE team_id=%s", (team.id,))
            c.execute("DELETE FROM teams WHERE id=%s", (team.id,))
            c.commit()
