"""Phase 6: metrics/traces APIs, shadow, A/B routing, MCP, admin UI, loadtest math."""
import os
import asyncio
import copy
import importlib.util
import time
from datetime import datetime, timezone

import pytest
from fastapi.testclient import TestClient

from tomato.config import Settings
from tomato.main import create_app
from tomato.providers.base import ModelInfo, Provider
from tomato.traces import MemoryTraceStore, TraceRecord

ADMIN = {"Authorization": "Bearer test-admin"}


class FixedProvider(Provider):
    """Deterministic text answer; usage 15 tokens; price configurable."""

    def __init__(self, name, text=None, price=1.0):
        self.name = name
        self.models = [ModelInfo(f"{name}-1", name, 1, 3, price, price, 100)]
        self.calls = 0
        self.payloads = []
        self._text = text

    async def complete(self, model, payload):
        self.calls += 1
        self.payloads.append(copy.deepcopy(payload))
        last = ""
        for m in payload.get("messages", []):
            if m.get("role") == "user" and isinstance(m.get("content"), str):
                last = m["content"]
        return {"choices": [{"message": {"role": "assistant",
                                         "content": self._text if self._text is not None else f"ans:{last}"},
                             "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}}

    async def stream(self, model, payload):
        yield b"data: [DONE]\n\n"


def make_app(providers, trace_store=None, **settings_kw):
    settings = Settings(eval_hooks_enabled=True, mock_enabled=False,
                        embedder="hash", admin_token="test-admin", **settings_kw)
    return create_app(settings=settings, providers=providers, trace_store=trace_store)


def team(client, **payload):
    r = client.post("/api/eval/team", json={"rpm": 6000, **payload})
    assert r.status_code == 200, r.text
    return r.json()["api_key"], r.json()["team_id"]


def chat(client, key, content, **extra):
    body = {"model": "auto", "messages": [{"role": "user", "content": content}], **extra}
    return client.post("/v1/chat/completions", json=body,
                       headers={"Authorization": f"Bearer {key}"})


def _wait_for(fn, deadline_s=5.0):
    end = time.time() + deadline_s
    while time.time() < end:
        if fn():
            return True
        time.sleep(0.05)
    return False


# ---------------------------------------------------------------------- metrics
def test_metrics_overview_and_traces_endpoints():
    cap = FixedProvider("cap")
    tstore = MemoryTraceStore()
    app = make_app([cap], trace_store=tstore)
    with TestClient(app) as client:
        empty = client.get("/admin/metrics/overview", headers=ADMIN).json()
        assert empty["requests"] == 0 and empty["error_rate"] == 0.0

        k1, t1 = team(client)
        k2, t2 = team(client)
        chat(client, k1, "hello one")
        chat(client, k1, "hello two")
        chat(client, k1, "hello three")
        chat(client, k2, "hello four")
        # one error via chaos (only provider) -> 503 trace
        r = client.post("/v1/chat/completions",
                        json={"model": "auto", "messages": [{"role": "user", "content": "boom"}]},
                        headers={"Authorization": f"Bearer {k1}", "X-Tomato-Chaos": "fail-provider=cap"})
        assert r.status_code == 503
        assert _wait_for(lambda: asyncio.run(tstore.count()) >= 5)

        agg = client.get("/admin/metrics/overview", headers=ADMIN).json()
        assert agg["requests"] == 5
        assert agg["errors"] == 1 and agg["error_rate"] == 0.2
        assert agg["latency_ms"]["p95"] is not None
        assert agg["by_team"][0]["team_id"] == t1            # 3 priced reqs > 1
        assert agg["by_team"][0]["total_cost_micro_inr"] == 3 * 1275
        assert agg["by_provider"][0]["provider"] == "cap"

        lst = client.get(f"/admin/traces?team_id={t2}", headers=ADMIN).json()["traces"]
        assert len(lst) == 1 and lst[0]["team_id"] == t2
        rid = lst[0]["request_id"]
        one = client.get(f"/admin/traces/{rid}", headers=ADMIN).json()["trace"]
        assert one["request_id"] == rid
        assert client.get("/admin/traces/req_missing", headers=ADMIN).status_code == 404
        assert client.get("/admin/metrics/overview").status_code == 401   # admin auth


# ----------------------------------------------------------------------- shadow
def _wait_shadow(app, n=1):
    return _wait_for(lambda: asyncio.run(app.state.shadow_store.count()) >= n)


def test_shadow_records_agreement_and_summary():
    a = FixedProvider("capA", text="same answer", price=1.0)
    b = FixedProvider("capB", text="same answer", price=2.0)
    app = make_app([a, b])
    client = TestClient(app)
    key, tid = team(client, shadow_model="capB-1", cache_enabled=False)
    r = chat(client, key, "shadow me")
    assert r.status_code == 200 and r.headers["x-tomato-model"] == "capA-1"
    assert _wait_shadow(app)
    recs = asyncio.run(app.state.shadow_store.recent(limit=5))
    assert recs[0]["agreement"] is True and recs[0]["similarity"] == 1.0
    assert recs[0]["shadow_model"] == "capB-1"
    s = client.get("/admin/shadow", headers=ADMIN).json()["summary"]
    assert s["comparisons"] >= 1
    assert s["by_pair"][0]["agreement_rate"] == 1.0


def test_shadow_disagreement_and_disabled():
    a = FixedProvider("capA", text="primary words here", price=1.0)
    b = FixedProvider("capB", text="totally different stuff", price=2.0)
    app = make_app([a, b])
    client = TestClient(app)
    key, _ = team(client, shadow_model="capB-1", cache_enabled=False)
    chat(client, key, "compare me")
    assert _wait_shadow(app)
    rec = asyncio.run(app.state.shadow_store.recent(limit=1))[0]
    assert rec["agreement"] is False and rec["similarity"] < 0.5

    key2, _ = team(client, cache_enabled=False)     # no shadow_model configured
    chat(client, key2, "no shadow please")
    time.sleep(0.3)
    assert asyncio.run(app.state.shadow_store.count()) == 1


# --------------------------------------------------------------------------- A/B
def test_ab_routing_100_and_0_percent():
    a = FixedProvider("capA", text="A", price=1.0)
    b = FixedProvider("capB", text="B", price=2.0)
    tstore = MemoryTraceStore()
    app = make_app([a, b], trace_store=tstore)
    client = TestClient(app)
    key_b, _ = team(client, ab_model="capB-1", ab_percent=100, cache_enabled=False)
    r = chat(client, key_b, "bucket please")
    assert r.headers["x-tomato-model"] == "capB-1"
    assert r.headers.get("x-tomato-ab") == "B"
    key_0, _ = team(client, ab_model="capB-1", ab_percent=0, cache_enabled=False)
    r = chat(client, key_0, "normal please")
    assert r.headers["x-tomato-model"] == "capA-1"       # cheapest primary
    assert "x-tomato-ab" not in r.headers


def test_ab_routing_split_and_trace():
    a = FixedProvider("capA", text="A", price=1.0)
    b = FixedProvider("capB", text="B", price=2.0)
    tstore = MemoryTraceStore()
    app = make_app([a, b], trace_store=tstore)
    with TestClient(app) as client:
        key, _ = team(client, ab_model="capB-1", ab_percent=50, cache_enabled=False)
        for i in range(30):
            chat(client, key, f"split request {i}")
        assert _wait_for(lambda: asyncio.run(tstore.count()) >= 30)
    recs = asyncio.run(tstore.query(limit=100))
    buckets = {r["ab_bucket"] for r in recs}
    assert buckets == {"A", "B"}
    b_models = {r["model"] for r in recs if r["ab_bucket"] == "B"}
    assert b_models == {"capB-1"}


# -------------------------------------------------------------------------- MCP
def _mcp(client, method, params=None, rid=1, headers=None):
    body = {"jsonrpc": "2.0", "method": method, "id": rid}
    if params is not None:
        body["params"] = params
    return client.post("/mcp", json=body,
                       headers=ADMIN if headers is None else headers)


def test_mcp_protocol_and_tools():
    cap = FixedProvider("cap")
    tstore = MemoryTraceStore()
    app = make_app([cap], trace_store=tstore)
    client_cm = TestClient(app)
    client = client_cm.__enter__()
    assert _mcp(client, "initialize").status_code == 200
    init = _mcp(client, "initialize").json()
    assert init["result"]["protocolVersion"] == "2024-11-05"
    tools = _mcp(client, "tools/list").json()["result"]["tools"]
    names = {t["name"] for t in tools}
    assert {"top_spending_team", "team_spend", "error_rate",
            "provider_health", "cache_stats", "recent_traces"} <= names

    key, tid = team(client, cache_enabled=False)
    chat(client, key, "spend a little")
    chat(client, key, "spend a little more")
    assert _wait_for(lambda: asyncio.run(tstore.count()) >= 2)
    r = _mcp(client, "tools/call", {"name": "top_spending_team",
                                    "arguments": {"window": "24h"}}).json()
    import json as _json
    payload = _json.loads(r["result"]["content"][0]["text"])
    assert payload["team_id"] == tid and payload["spend_micro_inr"] == 2 * 1275

    r = _mcp(client, "tools/call", {"name": "provider_health", "arguments": {}}).json()
    payload = _json.loads(r["result"]["content"][0]["text"])
    assert "cap" in payload["providers"]

    err = _mcp(client, "tools/call", {"name": "nope", "arguments": {}}).json()
    assert err["error"]["code"] == -32602
    err = _mcp(client, "bogus/method").json()
    assert err["error"]["code"] == -32601
    assert _mcp(client, "tools/list", headers={}).status_code == 401


def test_mcp_top_spending_team_yesterday():
    tstore = MemoryTraceStore()
    app = make_app([FixedProvider("cap")], trace_store=tstore)
    client = TestClient(app)
    now = datetime.now(timezone.utc)
    yday = now.replace(hour=12, minute=0, second=0, microsecond=0).timestamp() - 86400
    asyncio.run(tstore.write_batch([
        TraceRecord(request_id="r_old_big", ts=yday, team_id="team_big",
                    provider="cap", model="cap-1", status=200,
                    total_tokens=100, cost_micro_inr=900000, latency_ms=50),
        TraceRecord(request_id="r_old_small", ts=yday + 60, team_id="team_small",
                    provider="cap", model="cap-1", status=200,
                    total_tokens=10, cost_micro_inr=1000, latency_ms=5),
        TraceRecord(request_id="r_now", ts=now.timestamp(), team_id="team_small",
                    provider="cap", model="cap-1", status=200,
                    total_tokens=10, cost_micro_inr=500000, latency_ms=5),
    ]))
    import json as _json
    r = _mcp(client, "tools/call", {"name": "top_spending_team",
                                    "arguments": {"window": "yesterday"}}).json()
    payload = _json.loads(r["result"]["content"][0]["text"])
    assert payload["team_id"] == "team_big"          # yesterday's big spender
    assert payload["spend_micro_inr"] == 900000


# ------------------------------------------------------------------ admin UI/load
def test_admin_ui_served():
    client = TestClient(make_app([FixedProvider("cap")]))
    r = client.get("/admin-ui")
    assert r.status_code == 200
    assert "text/html" in r.headers["content-type"]
    for marker in ("Tomato", "Overview", "Traces", "Teams", "Prompts", "Evals", "Agent"):
        assert marker in r.text, marker


def test_loadtest_percentile_unit():
    spec = importlib.util.spec_from_file_location("loadtest", "scripts/loadtest.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert mod.percentile(list(range(1, 101)), 0.95) == 96
    assert mod.percentile([5], 0.5) == 5
    assert mod.percentile([], 0.95) is None


def test_admin_console_aggregate():
    cap = FixedProvider("cap")
    tstore = MemoryTraceStore()
    app = make_app([cap], trace_store=tstore)
    with TestClient(app) as client:
        key, tid = team(client, cache_enabled=False, shadow_model="cap-1",
                        ab_model="cap-1", ab_percent=50)
        chat(client, key, "console check")
        assert _wait_for(lambda: asyncio.run(tstore.count()) >= 1)
        r = client.get("/admin/console?window_s=86400", headers=ADMIN)
        assert r.status_code == 200, r.text
        c = r.json()
        for k in ("teams", "metrics", "traces", "prompts", "shadow",
                  "providers", "models", "breakers", "cache", "generated_at"):
            assert k in c, k
        mine = [t for t in c["teams"] if t["id"] == tid][0]
        assert mine["shadow_model"] == "cap-1" and mine["ab_percent"] == 50
        assert mine["policy"] and "blocked_topics" in mine
        assert c["metrics"]["requests"] >= 1
        assert c["traces"] and c["traces"][0]["request_id"]
        assert "refund-triage" in c["prompts"]
        assert client.get("/admin/console").status_code == 401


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
def test_postgres_aggregate_shadow_and_team_fields():
    from tomato.pgstore import PostgresShadowStore, PostgresTeamStore, PostgresTraceStore
    from tomato.shadow import ShadowRecord

    ts = PostgresTraceStore(PG_DSN)
    ts.ensure_schema()
    ss = PostgresShadowStore(PG_DSN)
    ss.ensure_schema()
    tms = PostgresTeamStore(PG_DSN)
    tms.ensure_schema()
    team, raw = tms.create_eval_team(
        {"name": "pg-p6", "shadow_model": "capB-1", "ab_model": "capB-1", "ab_percent": 25})
    try:
        tms.refresh()
        got = tms.get_team(team.id)
        assert got.shadow_model == "capB-1" and got.ab_percent == 25   # migrated cols
        for i, cost in enumerate((100, 200, 300)):
            asyncio.run(ts.write_batch([TraceRecord(
                request_id=f"req_p6_{i}", team_id=team.id, provider="cap",
                model="cap-1", status=200, total_tokens=15, cost_micro_inr=cost,
                latency_ms=10 * (i + 1), cache_status="miss")]))
        agg = asyncio.run(ts.aggregate(None))
        mine = [g for g in agg["by_team"] if g["team_id"] == team.id][0]
        assert mine["requests"] == 3 and mine["total_cost_micro_inr"] == 600
        listed = asyncio.run(ts.query(limit=5, team_id=team.id))
        assert len(listed) == 3

        asyncio.run(ss.record(ShadowRecord(
            request_id="req_p6_0", team_id=team.id, primary_model="capA-1",
            shadow_model="capB-1", agreement=True, similarity=0.9, shadow_ms=12)))
        summ = asyncio.run(ss.summary())
        pair = [g for g in summ["by_pair"] if g["shadow_model"] == "capB-1"][0]
        assert pair["comparisons"] >= 1 and pair["agreement_rate"] == 1.0
    finally:
        import psycopg
        with psycopg.connect(PG_DSN) as c:
            c.execute("DELETE FROM shadow_comparisons WHERE team_id=%s", (team.id,))
            c.execute("DELETE FROM traces WHERE team_id=%s", (team.id,))
            c.execute("DELETE FROM teams WHERE id=%s", (team.id,))
            c.commit()
