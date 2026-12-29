"""Redis-Streams trace pipeline (Phase 7, adopted from the pujari gateway's
durability design).

When REDIS_URL is configured, traces are XADD'ed to a Redis Stream
(MAXLEN ~100k) instead of an in-process queue. A consumer-group worker
XREADGROUPs batches and writes them to the trace store, acking only after
a successful write — unacked entries redeliver after a crash, so traces
survive process restarts (the in-process queue loses its backlog).

Same contract as traces.TracePipeline: enqueue() never blocks the hot
path (it schedules the XADD); failures increment `dropped`. Without
REDIS_URL the gateway keeps the in-process queue (dev/tests unchanged).
"""
import asyncio
import dataclasses
import json
import logging
import socket
import time

from .traces import TraceRecord

log = logging.getLogger("tomato.streamtraces")

BREAKERS_KEY = "tomato:breakers"


class RedisStreamTracePipeline:
    """TraceRecord -> Redis Stream -> consumer group -> trace store."""

    def __init__(self, store, redis_url: str | None = None, client=None,
                 stream: str = "tomato:traces", group: str = "tomato-trace-writers",
                 maxlen: int = 100_000, batch: int = 100, block_ms: int = 1500):
        self.store = store
        self._url = redis_url
        self._client = client
        self._client_owned = False
        self.stream = stream
        self.group = group
        self._consumer = f"{socket.gethostname()}-{id(self) % 100_000}"
        self._maxlen = maxlen
        self._batch = batch
        self._block_ms = block_ms
        self.enqueued = 0
        self.dropped = 0
        self.written = 0
        self._pending: set = set()
        self._task: asyncio.Task | None = None
        self._stopping = False

    def _redis(self):
        if self._client is None:
            import redis.asyncio as aioredis
            self._client = aioredis.from_url(self._url, decode_responses=True)
            self._client_owned = True
        return self._client

    def enqueue(self, record: TraceRecord) -> bool:
        try:
            payload = json.dumps(dataclasses.asdict(record), ensure_ascii=False)
        except Exception as e:  # noqa: BLE001 — serialization must never break a request
            self.dropped += 1
            log.warning("trace serialization failed: %s", e)
            return False

        async def _add():
            try:
                await self._redis().xadd(self.stream, {"r": payload},
                                         maxlen=self._maxlen, approximate=True)
                self.enqueued += 1
            except Exception as e:  # noqa: BLE001
                self.dropped += 1
                log.warning("trace stream XADD failed: %s", e)

        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            self.dropped += 1
            return False
        task = loop.create_task(_add())
        self._pending.add(task)
        task.add_done_callback(self._pending.discard)
        return True

    async def enqueue_awaited(self, record: TraceRecord) -> None:
        """Durable-before-return variant of enqueue() (Phase 9.1 ledger
        intent): XADDs and awaits the Redis ack, so the pending ledger row
        is on the stream BEFORE the provider call it reserves budget for.
        Raises on failure — callers fall back to fire-and-forget enqueue().
        A timeout-cancelled XADD may still land server-side; duplicates are
        harmless (pending rows upsert by request_id in the store)."""
        payload = json.dumps(dataclasses.asdict(record), ensure_ascii=False)
        await self._redis().xadd(self.stream, {"r": payload},
                                 maxlen=self._maxlen, approximate=True)
        self.enqueued += 1

    async def start(self) -> None:
        if self._task is not None:
            return
        r = self._redis()
        try:
            await r.xgroup_create(self.stream, self.group, id="0", mkstream=True)
        except Exception as e:  # noqa: BLE001 — BUSYGROUP when group already exists
            if "BUSYGROUP" not in str(e):
                log.warning("trace stream group create: %s", e)
        self._task = asyncio.create_task(self._consume())

    async def stop(self) -> None:
        # Ask the consumer loop to exit at its next poll boundary first:
        # cancelling a task blocked in XREADGROUP does NOT reliably
        # interrupt it (redis-py/fakeredis may keep the blocked read alive
        # indefinitely — observed hang in stop() with modern fakeredis).
        # Grace-wait, then cancel as a fallback, and never hang shutdown.
        self._stopping = True
        if self._task is not None:
            task = self._task
            try:
                await asyncio.wait_for(asyncio.shield(task), timeout=3.0)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                task.cancel()
                try:
                    await asyncio.wait_for(asyncio.shield(task), timeout=2.0)
                except Exception:  # noqa: BLE001 — shutdown must not hang
                    pass
            self._task = None
        if self._pending:
            await asyncio.gather(*list(self._pending), return_exceptions=True)
        if self._client_owned and self._client is not None:
            try:
                await self._client.aclose()
            except Exception:  # noqa: BLE001
                pass
            self._client = None

    async def flush(self) -> None:
        """Wait until scheduled XADDs landed and the consumer caught up."""
        if self._pending:
            await asyncio.gather(*list(self._pending), return_exceptions=True)
        deadline = time.monotonic() + 5.0
        while self.written < self.enqueued and time.monotonic() < deadline:
            await asyncio.sleep(0.05)

    def stats(self) -> dict:
        return {"queue_depth": len(self._pending), "enqueued": self.enqueued,
                "dropped": self.dropped, "written": self.written,
                "store": type(self.store).__name__, "transport": "redis-stream"}

    async def _consume(self) -> None:
        r = self._redis()
        while not self._stopping:
            try:
                res = await r.xreadgroup(self.group, self._consumer,
                                         {self.stream: ">"},
                                         count=self._batch, block=self._block_ms)
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001 — transient Redis hiccup: retry
                log.warning("trace stream read failed: %s", e)
                await asyncio.sleep(0.5)
                continue
            if not res:
                continue
            for _stream, entries in res:
                recs, ids = [], []
                for eid, fields in entries:
                    ids.append(eid)
                    try:
                        recs.append(TraceRecord(**json.loads(fields["r"])))
                    except Exception as e:  # noqa: BLE001 — poison entry: ack below
                        log.warning("bad trace stream entry %s: %s", eid, e)
                if recs:
                    try:
                        await self.store.write_batch(recs)
                        self.written += len(recs)
                    except Exception as e:  # noqa: BLE001 — no ack: redelivers
                        log.warning("trace batch write failed (will redeliver): %s", e)
                        await asyncio.sleep(0.5)
                        continue
                try:
                    await r.xack(self.stream, self.group, *ids)
                except Exception as e:  # noqa: BLE001
                    log.warning("trace stream XACK failed: %s", e)


async def publish_breakers(client, snapshots: dict, key: str = BREAKERS_KEY) -> bool:
    """Publish this instance's breaker snapshots for cluster visibility
    (30s TTL; refreshed every 10s by the gateway lifespan)."""
    try:
        await client.set(key, json.dumps(
            {"ts": time.time(), "breakers": snapshots}, ensure_ascii=False), ex=30)
        return True
    except Exception:  # noqa: BLE001
        return False


async def read_shared_breakers(client, key: str = BREAKERS_KEY) -> dict:
    """Latest breaker snapshots published by any instance ({} if none)."""
    try:
        raw = await client.get(key)
        if not raw:
            return {}
        d = json.loads(raw)
        return d.get("breakers", {}) if isinstance(d, dict) else {}
    except Exception:  # noqa: BLE001
        return {}


# --------------------------------------------------------------------------
# Phase 9: Redis-authoritative breaker probe claims
# --------------------------------------------------------------------------
_RELEASE_PROBE_LUA = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
"""


class RedisProbeBackend:
    """Cluster-wide half-open probe lease over sync Redis (Phase 9).

    Exactly one replica may probe a half-open provider at a time: the
    claim is `SET tomato:probe:{provider} <token> NX EX <ttl>` (atomic),
    released by the probing replica when it records a verdict (or by
    release() on non-health failures), and auto-expires if the prober
    crashes. Sync client: called only on half-open transitions (rare),
    never on the closed hot path; short socket timeouts keep a Redis
    hiccup from stalling admission.
    """

    def __init__(self, redis_url: str | None = None, client=None,
                 ttl_s: int = 70):
        self._url = redis_url
        self._client = client
        self._client_owned = False
        self._ttl_s = int(ttl_s)

    def _redis(self):
        if self._client is None:
            import redis as sync_redis
            self._client = sync_redis.Redis.from_url(
                self._url, decode_responses=True,
                socket_connect_timeout=0.5, socket_timeout=0.5)
            self._client_owned = True
        return self._client

    def claim_probe(self, name: str, token: str) -> bool:
        return bool(self._redis().set(f"tomato:probe:{name}", token,
                                      nx=True, ex=self._ttl_s))

    def release_probe(self, name: str, token: str) -> None:
        try:
            self._redis().eval(_RELEASE_PROBE_LUA, 1,
                               f"tomato:probe:{name}", token)
        except Exception:  # noqa: BLE001 — lease TTL is the backstop
            pass
