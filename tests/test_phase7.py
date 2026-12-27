"""Phase 7: Redis-Streams trace pipeline, breaker publishing, Render blueprint."""
import asyncio
import time

import pytest

from tomato.streamtraces import (
    RedisStreamTracePipeline,
    publish_breakers,
    read_shared_breakers,
)
from tomato.traces import MemoryTraceStore, TraceRecord

try:
    import fakeredis.aioredis as fake_aioredis
    HAVE_FAKE_REDIS = True
except Exception:  # noqa: BLE001
    HAVE_FAKE_REDIS = False


def _rec(i):
    return TraceRecord(request_id=f"req_p7_{i}", team_id="team_p7", provider="mock",
                       model="mock-1", status=200, total_tokens=15,
                       cost_micro_inr=0, latency_ms=5)


@pytest.mark.skipif(not HAVE_FAKE_REDIS, reason="fakeredis not installed")
def test_stream_pipeline_delivers_traces():
    async def run():
        store = MemoryTraceStore()
        client = fake_aioredis.FakeRedis(decode_responses=True)
        pipe = RedisStreamTracePipeline(store, client=client)
        await pipe.start()
        try:
            for i in range(3):
                assert pipe.enqueue(_rec(i)) is True
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline and pipe.written < 3:
                await asyncio.sleep(0.05)
            assert pipe.written == 3
            assert await store.count() == 3
            recs = await store.query(limit=5)
            assert {r["request_id"] for r in recs} == {"req_p7_0", "req_p7_1", "req_p7_2"}
            stats = pipe.stats()
            assert stats["transport"] == "redis-stream"
            assert stats["enqueued"] == 3 and stats["dropped"] == 0
        finally:
            await pipe.stop()
            await client.aclose()

    asyncio.run(run())


@pytest.mark.skipif(not HAVE_FAKE_REDIS, reason="fakeredis not installed")
def test_stream_pipeline_flush_and_breaker_publish():
    async def run():
        store = MemoryTraceStore()
        client = fake_aioredis.FakeRedis(decode_responses=True)
        pipe = RedisStreamTracePipeline(store, client=client)
        await pipe.start()
        try:
            pipe.enqueue(_rec(99))
            await pipe.flush()
            assert await store.count() == 1
        finally:
            await pipe.stop()

        ok = await publish_breakers(client, {"groq": {"state": "open", "trips": 2}})
        assert ok is True
        shared = await read_shared_breakers(client)
        assert shared["groq"]["state"] == "open"
        assert await read_shared_breakers(client, key="tomato:missing") == {}
        await client.aclose()

    asyncio.run(run())


def test_render_blueprint_and_dockerfile():
    import pathlib
    root = pathlib.Path(__file__).resolve().parent.parent
    y = (root / "render.yaml").read_text(encoding="utf-8")
    for needle in ("tomato-gateway", "runtime: docker", "healthCheckPath: /health",
                   "DATABASE_URL", "REDIS_URL", "ADMIN_TOKEN", "generateValue: true",
                   "ENABLE_EVAL_HOOKS"):
        assert needle in y, needle
    docker = (root / "Dockerfile").read_text(encoding="utf-8")
    assert "--loop uvloop" in docker and "--http httptools" in docker
    assert "${PORT:-8080}" in docker
    req = (root / "requirements.txt").read_text(encoding="utf-8")
    assert "uvloop" in req and "httptools" in req


def test_auto_routing_mock_is_last_resort():
    """Regression: mock (price/TTFT ~0) must not win auto routing when real
    providers exist, or general QnA never reaches a real model."""
    from tomato.providers.base import ModelInfo, Provider
    from tomato.providers.mock import MockProvider
    from tomato.router import Router

    class FakeReal(Provider):
        name = "groq"
        models = [ModelInfo(id="llama-3.1-8b-instant", provider="groq",
                            price_rank=2, quality_rank=6,
                            price_in=0.05, price_out=0.08, prior_ttft_ms=300)]

    providers = [MockProvider(), FakeReal()]
    r = Router()
    for policy in ("cheapest", "fastest", "best_quality"):
        cands = r.candidates("auto", providers, policy=policy)
        assert cands[0][0].name == "groq", policy
        assert cands[-1][0].name == "mock", policy
    # explicit mock request still heads the list
    cands = r.candidates("mock-1", providers, policy="cheapest")
    assert cands[0][0].name == "mock"
    # unknown model -> real providers first (policy order), mock last
    cands = r.candidates("gpt-unknown", providers, policy="cheapest")
    assert cands[0][0].name == "groq" and cands[-1][0].name == "mock"
    # mock-only deployment unchanged
    cands = r.candidates("auto", [MockProvider()], policy="cheapest")
    assert [c[1].id for c in cands] == ["mock-1"]
    # slash model ids: "openai/gpt-oss-20b" is a GROQ model, exact match wins
    # over the "openai" provider-head interpretation
    class FakeGroqSlash(Provider):
        name = "groq"
        models = [ModelInfo(id="openai/gpt-oss-20b", provider="groq",
                            price_rank=1, quality_rank=3,
                            price_in=0.075, price_out=0.30, prior_ttft_ms=300)]

    class FakeOpenAI(Provider):
        name = "openai"
        models = [ModelInfo(id="gpt-4o-mini", provider="openai",
                            price_rank=2, quality_rank=4,
                            price_in=0.15, price_out=0.60, prior_ttft_ms=600)]

    cands = r.candidates("openai/gpt-oss-20b", [FakeGroqSlash(), FakeOpenAI()],
                         policy="cheapest")
    assert cands[0][0].name == "groq" and cands[0][1].id == "openai/gpt-oss-20b"


def test_provider_upstream_error_and_executor_generic_failure():
    """Regression (live Render 500s): non-200 upstream responses must raise a
    ProviderError (not NameError from the retry-after helper), and a provider
    raising an unexpected exception must fail over instead of producing a 500."""
    import httpx

    import tomato.providers.openai_compat as oc
    from tomato.config import Settings
    from tomato.executor import Executor
    from tomato.providers.base import ModelInfo, Provider, ProviderError
    from tomato.providers.mock import MockProvider
    from tomato.router import Router

    def handler(request):
        return httpx.Response(404, json={"error": {"message": "model_not_found"}})

    orig = httpx.AsyncClient
    oc.httpx.AsyncClient = lambda *a, **kw: orig(
        *a, transport=httpx.MockTransport(handler), **kw)
    try:
        prov = oc.OpenAICompatProvider(
            "groq", "https://api.groq.com/openai/v1", "test-key",
            [ModelInfo("openai/gpt-oss-20b", "groq", 1, 3, 0.075, 0.30, 300)])
        with pytest.raises(ProviderError) as ei:
            asyncio.run(prov.complete("openai/gpt-oss-20b",
                                      {"messages": [{"role": "user", "content": "hi"}]}))
        assert ei.value.status == 404
    finally:
        oc.httpx.AsyncClient = orig

    class BoomProvider(Provider):
        name = "boom"
        models = [ModelInfo(id="boom-1", provider="boom", price_rank=1,
                            quality_rank=3, price_in=0.01, price_out=0.01)]

        async def complete(self, model, payload):
            raise RuntimeError("kaboom")

    async def run():
        router = Router()
        providers = [BoomProvider(), MockProvider()]
        cands = router.candidates("auto", providers, policy="cheapest")
        ex = Executor(router, Settings())
        resp, report = await ex.complete(
            cands, {"model": "auto", "messages": [{"role": "user", "content": "hi"}]}, set())
        assert report.served_provider.name == "mock"
        assert report.attempts[0].outcome == "failed" and "kaboom" in report.attempts[0].error

    asyncio.run(run())
