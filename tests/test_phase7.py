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
