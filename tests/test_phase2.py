"""Phase 2: breaker, limiter (memory + Redis Lua), executor, HTTP integration."""
import asyncio
import json

import pytest
from fastapi.testclient import TestClient

from tomato.breaker import Breaker
from tomato.config import Settings
from tomato.executor import AllProvidersFailed, ClientError, Executor
from tomato.limiter import MemoryLimiter, RedisLimiter
from tomato.main import create_app
from tomato.pricing import estimate_micro_inr
from tomato.providers.base import ModelInfo, Provider, ProviderError
from tomato.router import Router


class FakeClock:
    def __init__(self, start=1000.0):
        self.t = start

    def __call__(self):
        return self.t

    def advance(self, s):
        self.t += s


# --------------------------------------------------------------------- breaker
def test_breaker_opens_after_5_consecutive_and_single_probe():
    clock = FakeClock()
    b = Breaker("p", clock=clock)
    for _ in range(5):
        assert b.allow()
        b.record(False)
    assert b.snapshot()["state"] == "open"
    assert not b.allow()                      # open: refused, no network call
    clock.advance(31)                         # cooldown 30s elapsed
    assert b.allow()                          # the one probe
    assert not b.allow()                      # second concurrent probe refused
    b.record(True)
    assert b.snapshot()["state"] == "closed"


def test_breaker_failed_probe_doubles_cooldown():
    clock = FakeClock()
    b = Breaker("p", clock=clock)
    for _ in range(5):
        b.record(False)
    clock.advance(31)
    assert b.allow()
    b.record(False)                           # probe failed -> reopen, cooldown 60s
    assert b.snapshot()["state"] == "open"
    clock.advance(31)
    assert not b.allow()                      # 31s < 60s doubled cooldown
    clock.advance(31)
    assert b.allow()


def test_breaker_rate_trip_and_hard_disable_and_release():
    clock = FakeClock()
    b = Breaker("p", clock=clock)
    for _ in range(5):
        b.record(True)
    for _ in range(5):
        b.record(False)                       # 50% of 10 -> trip (also 5 consecutive)
    assert b.snapshot()["state"] == "open"
    b.record_hard_failure()
    assert b.snapshot()["state"] == "disabled"
    clock.advance(31)
    assert not b.allow()                      # hard disable outlasts cooldown
    b.clear_hard_disable()
    assert b.allow()                          # half-open probe now allowed
    b.release()                               # caller went away: slot freed
    assert b.allow()


# --------------------------------------------------------------------- limiter
def test_memory_limiter_rpm_budget_and_idempotent_settle():
    clock = FakeClock()
    lim = MemoryLimiter(clock=clock)

    async def run():
        a1 = await lim.admit("k1", 2, "team1", 1000, None, 100, 10, "r1")
        assert a1.ok
        a2 = await lim.admit("k1", 2, "team1", 1000, None, 100, 10, "r2")
        assert a2.ok
        a3 = await lim.admit("k1", 2, "team1", 1000, None, 100, 10, "r3")
        assert not a3.ok and a3.reason == "rate_limit_exceeded" and a3.retry_after_s >= 1
        # budget: spent 0 + reserved 200 + est 900 > 1000
        a4 = await lim.admit("k2", 60, "team1", 1000, None, 900, 10, "r4")
        assert not a4.ok and a4.reason == "budget_exceeded"
        await lim.settle("r1", "team1", 150, 12)
        await lim.settle("r1", "team1", 150, 12)      # duplicate: no-op
        await lim.settle("r2", "team1", 0, 0)
        u = await lim.usage("team1")
        assert u["spent_micro_inr"] == 150 and u["tokens_used"] == 12
        clock.advance(61)                              # RPM window slides away
        a5 = await lim.admit("k1", 2, "team1", 1000, None, 100, 10, "r5")
        assert a5.ok

    asyncio.run(run())


def test_redis_limiter_lua_via_fakeredis():
    fakeredis = pytest.importorskip("fakeredis.aioredis")
    client = fakeredis.FakeRedis(decode_responses=True)
    lim = RedisLimiter(client)

    async def run():
        a1 = await lim.admit("k1", 2, "team1", 1000, None, 100, 10, "r1")
        assert a1.ok
        a2 = await lim.admit("k1", 2, "team1", 1000, None, 100, 10, "r2")
        assert a2.ok
        a3 = await lim.admit("k1", 2, "team1", 1000, None, 100, 10, "r3")
        assert not a3.ok and a3.reason == "rate_limit_exceeded"
        a4 = await lim.admit("k2", 60, "team1", 1000, None, 900, 10, "r4")
        assert not a4.ok and a4.reason == "budget_exceeded"
        await lim.settle("r1", "team1", 150, 12)
        await lim.settle("r1", "team1", 150, 12)      # duplicate settle: no-op
        u = await lim.usage("team1")
        assert u["spent_micro_inr"] == 150 and u["reserved_micro_inr"] == 100
        await lim.settle("r2", "team1", 0, 0)
        await client.aclose()

    asyncio.run(run())


def test_estimate_caps_output_and_marks_up():
    m = ModelInfo("m", "p", 1, 1, price_in=1.0, price_out=1.0)
    small = estimate_micro_inr(m, 100, 10, 85.0)
    huge = estimate_micro_inr(m, 100, 100000, 85.0)
    capped = estimate_micro_inr(m, 100, 512, 85.0)
    assert huge == capped < small * 100  # 512 cap, not 100k


# -------------------------------------------------------------------- executor
class ScriptedProvider(Provider):
    """Outcomes: dict (complete ok) | ProviderError | list[bytes] (stream chunks)."""

    def __init__(self, name, outcomes, model=None):
        self.name = name
        self.outcomes = list(outcomes)
        self.calls = 0
        self.models = [model or ModelInfo(f"{name}-1", name, 1, 3, 1.0, 1.0, 100)]

    def _next(self):
        self.calls += 1
        if not self.outcomes:
            raise AssertionError(f"{self.name} called more times than scripted")
        out = self.outcomes.pop(0)
        if isinstance(out, Exception):
            raise out
        return out

    async def complete(self, model, payload):
        return self._next()

    async def stream(self, model, payload):
        out = self._next()
        for chunk in out:
            yield chunk


def ok_resp(text="hi"):
    return {"id": "x", "choices": [{"message": {"role": "assistant", "content": text}}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}}


def make_executor(providers):
    router = Router()
    ex = Executor(router, Settings(), sleep=lambda s: asyncio.sleep(0))
    cands = [(p, p.models[0]) for p in providers]
    return ex, router, cands


def test_executor_retries_once_then_falls_back():
    a = ScriptedProvider("a", [ProviderError("boom", 500), ProviderError("boom2", 500)])
    b = ScriptedProvider("b", [ok_resp("from b")])
    ex, _router, cands = make_executor([a, b])

    async def run():
        resp, report = await ex.complete(cands, {"messages": []}, set())
        assert resp["choices"][0]["message"]["content"] == "from b"
        assert report.used_fallback and report.served_provider is b
        assert a.calls == 2  # initial + 1 retry, then fallback

    asyncio.run(run())


def test_executor_client_error_fails_fast_no_fallback():
    a = ScriptedProvider("a", [ProviderError("bad request", 400)])
    b = ScriptedProvider("b", [ok_resp()])
    ex, router, cands = make_executor([a, b])

    async def run():
        with pytest.raises(ClientError):
            await ex.complete(cands, {"messages": []}, set())
        assert b.calls == 0
        assert router.breakers.get("a").snapshot()["window_requests"] == 0  # no breaker hit

    asyncio.run(run())


def test_executor_retry_after_long_wait_skips_retry():
    a = ScriptedProvider("a", [ProviderError("slow down", 429, retry_after=30), ok_resp("a2")])
    b = ScriptedProvider("b", [ok_resp("from b")])
    ex, _router, cands = make_executor([a, b])

    async def run():
        resp, _report = await ex.complete(cands, {"messages": []}, set())
        assert a.calls == 1  # Retry-After > 2s: straight to fallback
        assert resp["choices"][0]["message"]["content"] == "from b"

    asyncio.run(run())


def test_executor_chaos_never_touches_breaker():
    a = ScriptedProvider("a", [ok_resp("a")])
    b = ScriptedProvider("b", [ok_resp("b")])
    ex, router, cands = make_executor([a, b])

    async def run():
        resp, report = await ex.complete(cands, {"messages": []}, {"a"})
        assert a.calls == 0
        assert report.attempts[0].outcome == "chaos"
        assert router.breakers.get("a").snapshot()["window_requests"] == 0

    asyncio.run(run())


def test_executor_breaker_open_skips_then_panic_mode():
    a = ScriptedProvider("a", [ok_resp("a recovered")])
    b = ScriptedProvider("b", [ProviderError("down", 503), ProviderError("down", 503)])
    ex, router, cands = make_executor([a, b])
    br = router.breakers.get("a")
    for _ in range(5):
        br.record(False)
    assert br.snapshot()["state"] == "open"

    async def run():
        resp, report = await ex.complete(cands, {"messages": []}, set())
        assert resp["choices"][0]["message"]["content"] == "a recovered"  # panic-mode last resort
        assert any(at.outcome == "circuit_open" for at in report.attempts)

    asyncio.run(run())


def test_executor_stream_fallback_before_first_chunk():
    a = ScriptedProvider("a", [ProviderError("down", 503)] * 2)
    b = ScriptedProvider("b", [[b"data: hello\n\n", b"data: [DONE]\n\n"]])
    ex, _router, cands = make_executor([a, b])

    async def run():
        first, agen, report = await ex.start_stream(cands, {"messages": []}, set())
        chunks = [first]
        async for c in agen:
            chunks.append(c)
        assert b"hello" in b"".join(chunks)
        assert report.served_provider is b

    asyncio.run(run())


# -------------------------------------------------------------------- HTTP
def http_client(providers=None, **settings_kw):
    settings = Settings(eval_hooks_enabled=True, mock_enabled=True, **settings_kw)
    store = None
    app = create_app(settings=settings, providers=providers)
    return TestClient(app), app


def test_http_rpm_429_with_retry_after():
    client, _app = http_client()
    key = client.post("/api/eval/team", json={"rpm": 2}).json()["api_key"]
    h = {"Authorization": f"Bearer {key}"}
    body = {"model": "auto", "messages": [{"role": "user", "content": "hi"}]}
    assert client.post("/v1/chat/completions", json=body, headers=h).status_code == 200
    assert client.post("/v1/chat/completions", json=body, headers=h).status_code == 200
    r = client.post("/v1/chat/completions", json=body, headers=h)
    assert r.status_code == 429
    assert r.json()["error"]["code"] == "rate_limit_exceeded"
    assert int(r.headers["retry-after"]) >= 1


def test_http_budget_429_and_usage_endpoint():
    pricey = ModelInfo("pricey-1", "pricey", 1, 3, price_in=100.0, price_out=100.0)
    fake = ScriptedProvider("pricey", [ok_resp()], model=pricey)
    client, app = http_client(providers=[fake])
    team, raw_key = app.state.store.create_eval_team({"budget_inr": 0.01, "rpm": 60})
    h = {"Authorization": f"Bearer {raw_key}"}
    r = client.post("/v1/chat/completions",
                    json={"model": "auto", "messages": [{"role": "user", "content": "hello there"}]},
                    headers=h)
    assert r.status_code == 429, r.text
    assert r.json()["error"]["code"] == "budget_exceeded"
    assert fake.calls == 0  # refused before any provider spend
    u = client.get("/v1/usage", headers=h)
    assert u.status_code == 200 and u.json()["spent_micro_inr"] == 0


def test_http_chaos_fallback_and_status_endpoint():
    a = ScriptedProvider("mock-a", [ok_resp("a")], model=ModelInfo("ma", "mock-a", 0, 0))
    b = ScriptedProvider("mock-b", [ok_resp("b")], model=ModelInfo("mb", "mock-b", 0, 0))
    client, app = http_client(providers=[a, b])
    key = client.post("/api/eval/team", json={}).json()["api_key"]
    r = client.post("/v1/chat/completions",
                    json={"model": "auto", "messages": [{"role": "user", "content": "hi"}]},
                    headers={"Authorization": f"Bearer {key}",
                             "X-Tomato-Chaos": "fail-provider=mock-a"})
    assert r.status_code == 200, r.text
    assert r.headers["x-tomato-provider"] == "mock-b"
    # chaos attempt must not have counted against mock-a's breaker
    assert app.state.router.breakers.get("mock-a").snapshot()["window_requests"] == 0
    st = client.get("/api/status")
    assert st.status_code == 200 and "mock-b" in st.json()["providers"]
