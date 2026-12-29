"""Phase 9: pgvector cache persistence, Redis-authoritative breaker,
ledger-before-call budget rebuild.

Ideas adapted from competitor gateways (shared breaker state + probe
coordination, durable spend ledger) and rewritten against this codebase;
no competitor code copied.
"""
import os
import asyncio
import time
import uuid

import pytest
from fastapi.testclient import TestClient

from tomato.breaker import Breaker
from tomato.cache import HashEmbedder, SemanticCache
from tomato.config import Settings
from tomato.ledger import rebuild_budgets_from_ledger
from tomato.limiter import MemoryLimiter
from tomato.main import create_app
from tomato.traces import MemoryTraceStore, TraceRecord

ADMIN = {"Authorization": "Bearer test-admin"}
VIEWER = {"Authorization": "Bearer judge-ro"}


class FakeClock:
    def __init__(self, t=1000.0):
        self.t = t

    def __call__(self):
        return self.t

    def advance(self, s):
        self.t += s


def run(coro):
    return asyncio.run(coro)


def make_client(trace_store=None, **kw):
    settings = Settings(eval_hooks_enabled=True, mock_enabled=True,
                        embedder="hash", admin_token="test-admin",
                        viewer_token="judge-ro", **kw)
    app = create_app(settings=settings, trace_store=trace_store)
    return app, TestClient(app)


def make_team(client, **payload) -> str:
    r = client.post("/api/eval/team", json=payload)
    assert r.status_code == 200, r.text
    return r.json()["api_key"]


def chat(client, key, content, **extra):
    body = {"model": "auto", "messages": [{"role": "user", "content": content}], **extra}
    return client.post("/v1/chat/completions", json=body,
                       headers={"Authorization": f"Bearer {key}"})


def _wait_traces(tstore, n, deadline_s=5.0):
    end = time.time() + deadline_s
    while time.time() < end:
        if run(tstore.count()) >= n:
            return
        time.sleep(0.05)
    raise AssertionError(f"expected >= {n} traces, got {run(tstore.count())}")


def _wait_settled(tstore, request_id, deadline_s=5.0):
    end = time.time() + deadline_s
    while time.time() < end:
        recs = run(tstore.query(limit=5, request_id=request_id))
        if recs and recs[0].get("ledger_status") == "settled":
            return recs[0]
        time.sleep(0.05)
    raise AssertionError(f"trace {request_id} never settled")


# ------------------------------------------------------- ledger-before-call
def test_chat_leaves_single_settled_trace_not_pending():
    tstore = MemoryTraceStore()
    _app, client = make_client(trace_store=tstore)
    with client:
        key = make_team(client)
        r = chat(client, key, "ledger check unique prompt 9a1")
        assert r.status_code == 200, r.text
        rid = r.headers["x-tomato-request-id"]
        rec = _wait_settled(tstore, rid)
        assert rec["status"] == 200
        assert rec["reserved_cost_micro_inr"] == 0      # settled overwrote pending
        assert rec["cache_status"] == "miss"
        # exactly one row for the request (pending upserted, not duplicated)
        assert run(tstore.count()) == 1
        summary = run(tstore.ledger_summary())
        team_agg = summary["teams"][rec["team_id"]]
        assert team_agg["pending_count"] == 0
        assert team_agg["settled_count"] == 1
        assert summary["pending"] == []


def test_ledger_summary_counts_pending_reservations_and_upsert():
    store = MemoryTraceStore()
    settled = TraceRecord(request_id="r-settled", team_id="t1", status=200,
                          cost_micro_inr=1000, total_tokens=50)
    pending = TraceRecord(request_id="r-pend", team_id="t1", status=0,
                          ledger_status="pending", reserved_cost_micro_inr=700,
                          prompt_tokens=40)
    run(store.write_batch([settled, pending]))
    s = run(store.ledger_summary(team_id="t1"))
    agg = s["teams"]["t1"]
    assert agg["settled_micro_inr"] == 1000
    assert agg["pending_micro_inr"] == 700
    assert agg["effective_micro_inr"] == 1700
    assert agg["settled_tokens"] == 50
    assert [p["request_id"] for p in s["pending"]] == ["r-pend"]

    # settled final record replaces the pending row (same id)
    final = TraceRecord(request_id="r-pend", team_id="t1", status=200,
                        cost_micro_inr=650, total_tokens=60)
    run(store.write_batch([final]))
    assert run(store.count()) == 2
    s = run(store.ledger_summary(team_id="t1"))
    agg = s["teams"]["t1"]
    assert agg["pending_count"] == 0 and agg["pending_micro_inr"] == 0
    assert agg["settled_micro_inr"] == 1650 and agg["settled_tokens"] == 110

    # pending + settled in ONE batch: last wins, single row
    run(store.write_batch([
        TraceRecord(request_id="r-batch", team_id="t1", status=0,
                    ledger_status="pending", reserved_cost_micro_inr=300),
        TraceRecord(request_id="r-batch", team_id="t1", status=200,
                    cost_micro_inr=280, total_tokens=10)]))
    assert run(store.count(team_id="t1")) == 3
    recs = run(store.query(limit=5, request_id="r-batch"))
    assert len(recs) == 1 and recs[0]["ledger_status"] == "settled"


def test_ledger_rebuild_seeds_limiter_and_never_overwrites_live_spend():
    store = MemoryTraceStore()
    run(store.write_batch([
        TraceRecord(request_id="s1", team_id="t9", status=200,
                    cost_micro_inr=2000, total_tokens=100),
        TraceRecord(request_id="p1", team_id="t9", status=0,
                    ledger_status="pending", reserved_cost_micro_inr=500),
        TraceRecord(request_id="s2", team_id="t8", status=200,
                    cost_micro_inr=0, total_tokens=0)]))
    lim = MemoryLimiter()
    report = run(rebuild_budgets_from_ledger(store, lim))
    # t9: settled 2000 + pending reservation 500 = 2500 effective spend
    assert report["seeded"] == {"t9": 2500}
    usage = run(lim.usage("t9"))
    assert usage["spent_micro_inr"] == 2500 and usage["tokens_used"] == 100
    # second rebuild is a no-op — live counters are never overwritten
    report2 = run(rebuild_budgets_from_ledger(store, lim))
    assert report2["seeded"] == {} and report2["skipped"] == ["t9"]
    assert run(lim.usage("t9"))["spent_micro_inr"] == 2500


def test_redis_limiter_seed_spent_only_when_absent():
    fakeredis = pytest.importorskip("fakeredis.aioredis")
    from tomato.limiter import RedisLimiter
    client = fakeredis.FakeRedis(decode_responses=True)
    lim = RedisLimiter(client)
    assert run(lim.seed_spent("t5", 4000, 120)) is True
    assert run(lim.seed_spent("t5", 9999, 999)) is False   # never overwrite
    usage = run(lim.usage("t5"))
    assert usage["spent_micro_inr"] == 4000 and usage["tokens_used"] == 120


def test_admin_ledger_endpoints_and_viewer_guard():
    tstore = MemoryTraceStore()
    _app, client = make_client(trace_store=tstore)
    with client:
        key = make_team(client)
        r = chat(client, key, "admin ledger endpoint prompt 9b2")
        assert r.status_code == 200, r.text
        _wait_settled(tstore, r.headers["x-tomato-request-id"])
        r = client.get("/admin/ledger", headers=ADMIN)
        assert r.status_code == 200, r.text
        teams = r.json()["ledger"]["teams"]
        assert len(teams) == 1
        assert next(iter(teams.values()))["settled_count"] == 1
        # viewer may read the ledger but not trigger a rebuild
        assert client.get("/admin/ledger", headers=VIEWER).status_code == 200
        r = client.post("/admin/ledger/rebuild", headers=VIEWER)
        assert r.status_code == 403 and r.json()["error"]["code"] == "read_only_token"
        r = client.post("/admin/ledger/rebuild", headers=ADMIN)
        assert r.status_code == 200 and "rebuild" in r.json()
        # health advertises the wiring
        h = client.get("/health").json()
        assert h["ledger_before_call"] is True
        assert h["breaker_authority"] == "local"       # no REDIS_URL in tests
        assert h["cache_persistence"] is False          # no DATABASE_URL in tests


# ------------------------------------------------- Redis-authoritative breaker
class FakeProbeBackend:
    def __init__(self, claim_result=True):
        self.claim_result = claim_result
        self.claims = []
        self.released = []

    def claim_probe(self, name, token):
        self.claims.append((name, token))
        return self.claim_result

    def release_probe(self, name, token):
        self.released.append((name, token))


def _tripped(clock, backend=None, name="p"):
    b = Breaker(name, clock=clock, backend=backend)
    for _ in range(5):
        b.record(False)
    assert b.snapshot()["state"] == "open"
    return b


def test_breaker_snapshot_carries_wall_clock_authority_fields():
    clock = FakeClock()
    b = _tripped(clock)
    snap = b.snapshot()
    assert snap["opened_at_wall_s"] is not None
    assert abs(snap["opened_at_wall_s"] - time.time()) < 5
    b.record_hard_failure()
    snap = b.snapshot()
    assert snap["hard_until_wall_s"] is not None
    assert snap["hard_until_wall_s"] > time.time()
    closed = Breaker("q", clock=FakeClock())
    assert closed.snapshot()["opened_at_wall_s"] is None
    assert closed.snapshot()["hard_until_wall_s"] is None


def test_breaker_import_shared_opens_local_replica():
    a = _tripped(FakeClock(), name="prov")
    snap = a.snapshot()
    b_clock = FakeClock()
    b = Breaker("prov", clock=b_clock)
    assert b.allow()                                  # closed locally
    assert b.import_shared(snap) is True              # peer's trip propagates
    assert b.snapshot()["state"] == "open"
    assert not b.allow()


def test_breaker_import_shared_never_closes_or_regresses():
    b = _tripped(FakeClock(), name="prov")            # trips=1, opened now
    # a stale CLOSED snapshot must not close a locally-open breaker
    assert b.import_shared({"state": "closed", "trips": 0}) is False
    assert b.snapshot()["state"] == "open"
    # an older-opened snapshot must not move our opened_at backwards
    stale = {"state": "open", "trips": 1, "cooldown_s": 30,
             "opened_at_wall_s": time.time() - 100}
    assert b.import_shared(stale) is False
    assert b.snapshot()["state"] == "open"
    # a peer that tripped AGAIN after us (newer + more trips) is adopted
    newer = {"state": "open", "trips": 7, "cooldown_s": 45,
             "opened_at_wall_s": time.time() + 1}
    assert b.import_shared(newer) is True
    snap = b.snapshot()
    assert snap["trips"] == 7 and snap["cooldown_s"] == 45


def test_breaker_import_shared_propagates_hard_disable():
    a_clock = FakeClock()
    a = _tripped(a_clock, name="prov")
    a.record_hard_failure()
    snap = a.snapshot()
    assert snap["state"] == "disabled"
    b = Breaker("prov", clock=FakeClock())
    assert b.import_shared(snap) is True
    assert b.hard_disabled


def test_breaker_probe_claim_is_cluster_wide_single():
    backend = FakeProbeBackend(claim_result=False)
    clock = FakeClock()
    b = _tripped(clock, backend=backend)
    clock.advance(31)                                 # cooldown elapsed -> half-open
    assert b.allow() is False                         # another replica holds the probe
    assert backend.claims and backend.claims[0][0] == "p"
    backend.claim_result = True
    assert b.allow() is True                          # we won the probe lease
    assert b.allow() is False                         # local single-probe still enforced
    token = backend.claims[-1][1]
    b.record(True)                                    # verdict: release shared lease
    assert ("p", token) in backend.released
    assert b.snapshot()["state"] == "closed"


def test_breaker_probe_release_on_release_and_failure():
    backend = FakeProbeBackend(claim_result=True)
    clock = FakeClock()
    b = _tripped(clock, backend=backend)
    clock.advance(31)
    assert b.allow() is True
    t1 = backend.claims[-1][1]
    b.release()                                       # caller cancelled: lease freed
    assert ("p", t1) in backend.released
    assert b.allow() is True                          # can probe again (re-claims)
    t2 = backend.claims[-1][1]
    b.record(False)                                   # probe failed: lease freed too
    assert ("p", t2) in backend.released
    assert b.snapshot()["state"] == "open"


def test_breaker_without_backend_unchanged_local_semantics():
    clock = FakeClock()
    b = _tripped(clock)
    clock.advance(31)
    assert b.allow() is True
    assert b.allow() is False
    b.record(True)
    assert b.snapshot()["state"] == "closed"


# ------------------------------------------------------- cache persistence
class FakePersistence:
    def __init__(self):
        self.saved = []

    def save(self, rec):
        self.saved.append(dict(rec))

    def load_all(self):
        return list(self.saved)

    def delete(self, team_id, route_key, exact_key):
        self.saved = [r for r in self.saved
                      if not (r["team_id"] == team_id and r["route_key"] == route_key
                              and r["exact_key"] == exact_key)]


BODY = {"temperature": 0}
RESP = {"choices": [{"message": {"role": "assistant", "content": "Order 101 ships friday"}}]}


def test_cache_persistence_roundtrip_survives_restart():
    async def go():
        fake = FakePersistence()
        c1 = SemanticCache(HashEmbedder(), persistence=fake)
        await c1.store("t1", "auto", "what is the status of order 10111", BODY,
                       dict(RESP), ttl_s=3600)
        assert len(fake.saved) == 1
        rec = fake.saved[0]
        assert rec["team_id"] == "t1" and rec["vector"] and rec["response"] == RESP
        # "restart": fresh in-memory cache hydrated from the durable store
        c2 = SemanticCache(HashEmbedder(), persistence=fake)
        assert c2.size() == 0
        loaded = await c2.load_persisted()
        assert loaded == 1 and c2.size() == 1
        status, resp = await c2.lookup("t1", "auto", "what is the status of order 10111", BODY)
        assert status == "hit_exact" and resp == RESP
    run(go())


def test_cache_persistence_failure_never_breaks_store_or_lookup():
    class Exploding:
        def save(self, rec):
            raise RuntimeError("pg down")

        def load_all(self):
            raise RuntimeError("pg down")

        def delete(self, *a):
            raise RuntimeError("pg down")

    async def go():
        c = SemanticCache(HashEmbedder(), persistence=Exploding())
        await c.store("t1", "auto", "persist fail prompt 777", BODY, dict(RESP), ttl_s=3600)
        status, _ = await c.lookup("t1", "auto", "persist fail prompt 777", BODY)
        assert status == "hit_exact"                  # in-memory serving unaffected
    run(go())


def test_cache_persistence_skips_expired_on_hydrate():
    async def go():
        fake = FakePersistence()
        now = time.time()
        fake.saved.append({
            "team_id": "t1", "route_key": "auto", "exact_key": "k-old",
            "fingerprint": "old", "vector": [0.1, 0.2],
            "response": dict(RESP), "created_at": now - 7200, "ttl_s": 3600})
        fake.saved.append({
            "team_id": "t1", "route_key": "auto", "exact_key": "k-new",
            "fingerprint": "new", "vector": [0.1, 0.2],
            "response": dict(RESP), "created_at": now - 10, "ttl_s": 3600})
        c = SemanticCache(HashEmbedder(), persistence=fake)
        loaded = await c.load_persisted()
        assert loaded == 1                            # expired pruned, live kept
    run(go())


def test_cache_without_persistence_load_is_noop():
    async def go():
        c = SemanticCache(HashEmbedder())
        assert await c.load_persisted() == 0
    run(go())


# ------------------------------------------------------------------- Postgres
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
def test_postgres_ledger_upsert_and_summary():
    from tomato.pgstore import PostgresTraceStore
    ts = PostgresTraceStore(PG_DSN)
    ts.ensure_schema()
    tag = uuid.uuid4().hex[:8]
    rid = f"phase9-{tag}-ledger"
    try:
        run(ts.write_batch([TraceRecord(
            request_id=rid, team_id=f"team-{tag}", status=0,
            ledger_status="pending", reserved_cost_micro_inr=900)]))
        s = run(ts.ledger_summary(team_id=f"team-{tag}"))
        assert s["teams"][f"team-{tag}"]["pending_micro_inr"] == 900
        # settled overwrites pending; a late pending redelivery cannot regress it
        run(ts.write_batch([TraceRecord(
            request_id=rid, team_id=f"team-{tag}", status=200,
            cost_micro_inr=750, total_tokens=42)]))
        run(ts.write_batch([TraceRecord(
            request_id=rid, team_id=f"team-{tag}", status=0,
            ledger_status="pending", reserved_cost_micro_inr=900)]))
        s = run(ts.ledger_summary(team_id=f"team-{tag}"))
        agg = s["teams"][f"team-{tag}"]
        assert agg["pending_count"] == 0
        assert agg["settled_micro_inr"] == 750 and agg["settled_tokens"] == 42
        assert agg["effective_micro_inr"] == 750
    finally:
        import psycopg
        with psycopg.connect(PG_DSN) as c:
            c.execute("DELETE FROM traces WHERE request_id=%s", (rid,))
            c.commit()


@pytest.mark.skipif(not _pg_available(), reason="local Postgres not running")
def test_postgres_cache_persistence_roundtrip():
    from tomato.pgstore import PostgresCachePersistence
    cp = PostgresCachePersistence(PG_DSN)
    cp.ensure_schema()
    team = f"team-{uuid.uuid4().hex[:8]}"
    vec = [0.01 * (i % 7 + 1) for i in range(384)]
    rec = {"team_id": team, "route_key": "auto", "exact_key": "exact-9",
           "fingerprint": "fp9", "vector": vec, "response": dict(RESP),
           "created_at": time.time(), "ttl_s": 3600}
    try:
        cp.save(rec)
        loaded = [r for r in cp.load_all() if r["team_id"] == team]
        assert len(loaded) == 1
        assert loaded[0]["exact_key"] == "exact-9"
        assert loaded[0]["response"] == RESP
        assert loaded[0]["vector"] is not None and len(loaded[0]["vector"]) == 384
        cp.delete(team, "auto", "exact-9")
        assert [r for r in cp.load_all() if r["team_id"] == team] == []
    finally:
        cp.delete(team, "auto", "exact-9")


# ------------------------------------------------------------- Phase 9.1 extras
def test_ledger_sweep_settles_stale_pending_at_estimate():
    store = MemoryTraceStore()
    run(store.write_batch([
        TraceRecord(request_id="orphan", team_id="t1", ts=time.time() - 3600,
                    status=0, ledger_status="pending",
                    reserved_cost_micro_inr=900, prompt_tokens=40),
        TraceRecord(request_id="young", team_id="t1", status=0,
                    ledger_status="pending", reserved_cost_micro_inr=300)]))
    assert run(store.sweep_orphans(120.0)) == 1
    agg = run(store.ledger_summary(team_id="t1"))["teams"]["t1"]
    assert agg["pending_micro_inr"] == 300 and agg["pending_count"] == 1
    assert agg["settled_micro_inr"] == 900          # orphan settled at estimate
    recs = run(store.query(limit=5, request_id="orphan"))
    assert recs[0]["ledger_status"] == "settled"
    assert recs[0]["cost_micro_inr"] == 900
    assert run(store.sweep_orphans(120.0)) == 0     # idempotent


def test_admin_rebuild_sweeps_orphans_then_seeds():
    tstore = MemoryTraceStore()
    run(tstore.write_batch([TraceRecord(
        request_id="orphan-admin", team_id="team-orphan", ts=time.time() - 3600,
        status=0, ledger_status="pending", reserved_cost_micro_inr=1234)]))
    _app, client = make_client(trace_store=tstore)
    r = client.post("/admin/ledger/rebuild", headers=ADMIN)
    assert r.status_code == 200, r.text
    rep = r.json()["rebuild"]
    assert rep["orphaned_swept"] == 1
    assert rep["seeded"] == {"team-orphan": 1234}


def test_enqueue_awaited_writes_stream_immediately():
    fake_aioredis = pytest.importorskip("fakeredis.aioredis")
    from tomato.streamtraces import RedisStreamTracePipeline

    async def go():
        client = fake_aioredis.FakeRedis(decode_responses=True)
        pipe = RedisStreamTracePipeline(MemoryTraceStore(), client=client)
        # durable BEFORE return — no worker start needed, entry already on stream
        await pipe.enqueue_awaited(TraceRecord(
            request_id="intent-1", team_id="t1", status=0,
            ledger_status="pending", reserved_cost_micro_inr=500))
        assert await client.xlen("tomato:traces") == 1
    run(go())


def test_breaker_probe_backend_exclusive_across_backends():
    fakeredis = pytest.importorskip("fakeredis")
    from tomato.streamtraces import RedisProbeBackend
    server = fakeredis.FakeServer()
    a = RedisProbeBackend(client=fakeredis.FakeRedis(server=server, decode_responses=True))
    b = RedisProbeBackend(client=fakeredis.FakeRedis(server=server, decode_responses=True))
    assert a.claim_probe("prov", "token-a") is True
    assert b.claim_probe("prov", "token-b") is False   # cluster-wide single probe
    a.release_probe("prov", "token-a")
    assert b.claim_probe("prov", "token-b") is True    # lease freed -> B may probe


def test_breaker_cluster_single_probe_two_instances():
    """Spec acceptance test: two BreakerSets on one (fake) Redis — a trip on
    one is visible on the other, and only one half-open probe goes out."""
    fake_aioredis = pytest.importorskip("fakeredis.aioredis")
    fakeredis = pytest.importorskip("fakeredis")
    from tomato.breaker import BreakerSet
    from tomato.streamtraces import (RedisProbeBackend, publish_breakers,
                                    read_shared_breakers)

    async def go():
        server = fakeredis.FakeServer()
        client_a = fake_aioredis.FakeRedis(server=server, decode_responses=True)
        backend_a = RedisProbeBackend(
            client=fakeredis.FakeRedis(server=server, decode_responses=True))
        backend_b = RedisProbeBackend(
            client=fakeredis.FakeRedis(server=server, decode_responses=True))
        clock_a, clock_b = FakeClock(), FakeClock()
        set_a = BreakerSet(clock=clock_a, backend=backend_a)
        set_b = BreakerSet(clock=clock_b, backend=backend_b)
        br_a = set_a.get("prov")
        for _ in range(5):
            br_a.record(False)
        assert br_a.snapshot()["state"] == "open"
        assert await publish_breakers(client_a, set_a.snapshots())
        assert set_b.apply_shared(await read_shared_breakers(client_a)) >= 1
        br_b = set_b.get("prov")
        assert br_b.snapshot()["state"] == "open"      # trip visible cluster-wide
        clock_a.advance(31)
        clock_b.advance(31)                            # both half-open eligible
        assert br_a.allow() is True                    # A wins the ONE probe lease
        assert br_b.allow() is False                   # B must not probe concurrently
        br_a.record(True)                              # probe verdict frees the lease
        assert br_b.allow() is True                    # now B may probe
    run(go())


def test_cache_hydrate_embedder_mismatch_exact_only():
    async def go():
        fake = FakePersistence()
        c1 = SemanticCache(HashEmbedder(), persistence=fake)
        await c1.store("t1", "auto", "mismatch probe prompt 9090", BODY,
                       dict(RESP), ttl_s=3600)
        assert fake.saved[0].get("embedder")           # recorded at store time
        fake.saved[0]["embedder"] = "some-other-embedder"   # foreign vectors
        c2 = SemanticCache(HashEmbedder(), persistence=fake)
        assert await c2.load_persisted() == 1
        # exact hit still works (embedder-independent)…
        status, _ = await c2.lookup("t1", "auto", "mismatch probe prompt 9090", BODY)
        assert status == "hit_exact"
        # …but the foreign vector never enters the semantic index
        assert not c2._vectors.get(("t1", "auto"))
        status, _ = await c2.lookup("t1", "auto", "mismatch probe prompt 9091", BODY)
        assert status == "miss"
    run(go())


def test_cache_persist_off_flag_disables_persistence():
    _app, client = make_client(
        cache_persist="off",
        database_url="host=/nonexistent-dir-xyz port=5439 user=x dbname=y")
    assert client.get("/health").json()["cache_persistence"] is False


@pytest.mark.skipif(not _pg_available(), reason="local Postgres not running")
def test_postgres_sweep_orphans_settles_at_reserved():
    from tomato.pgstore import PostgresTraceStore
    ts = PostgresTraceStore(PG_DSN)
    ts.ensure_schema()
    tag = uuid.uuid4().hex[:8]
    team = f"team-{tag}"
    old_id, young_id = f"phase9-{tag}-orphan", f"phase9-{tag}-young"
    try:
        run(ts.write_batch([
            TraceRecord(request_id=old_id, team_id=team, ts=time.time() - 3600,
                        status=0, ledger_status="pending",
                        reserved_cost_micro_inr=900),
            TraceRecord(request_id=young_id, team_id=team, status=0,
                        ledger_status="pending", reserved_cost_micro_inr=300)]))
        assert run(ts.sweep_orphans(120.0)) >= 1
        agg = run(ts.ledger_summary(team_id=team))["teams"][team]
        assert agg["pending_micro_inr"] == 300 and agg["pending_count"] == 1
        assert agg["settled_micro_inr"] == 900
    finally:
        import psycopg
        with psycopg.connect(PG_DSN) as c:
            c.execute("DELETE FROM traces WHERE request_id IN (%s,%s)", (old_id, young_id))
            c.commit()
