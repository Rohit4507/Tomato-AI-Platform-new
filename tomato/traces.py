"""Async trace pipeline (M7 foundation): gateway -> queue -> store.

The hot path only does queue.put_nowait() — if the queue is full the trace
is dropped (counter incremented, logged) rather than ever blocking or
failing a request. A background worker drains batches into the trace
store (memory by default, Postgres when DATABASE_URL is set).

Trace records never contain raw PII: the prompt preview is stored in its
redacted form, and the redaction mapping never leaves the request.
"""
import asyncio
import logging
import time
from collections import deque
from dataclasses import asdict, dataclass, field, replace

log = logging.getLogger("tomato.traces")


@dataclass
class TraceRecord:
    request_id: str
    ts: float = field(default_factory=time.time)
    team_id: str = ""
    route: str = ""                 # team policy used for ordering
    requested_model: str = ""
    provider: str | None = None
    model: str | None = None
    attempts: list = field(default_factory=list)   # [{provider, model, outcome, status, ms, error}]
    prompt_tokens: int = 0
    completion_tokens: int = 0
    total_tokens: int = 0
    cost_micro_inr: int = 0
    latency_ms: int = 0             # total request wall time
    overhead_ms: int = 0            # gateway time before provider call
    cache_status: str = "bypass"    # hit_exact|hit_semantic|miss|bypass
    ab_bucket: str | None = None    # "A"|"B" when the team runs an A/B experiment
    fallback: bool = False
    status: int = 0                 # HTTP status returned to client
    error_code: str | None = None
    prompt_preview: str = ""        # redacted, truncated
    prompt_id: str | None = None    # Phase 4: prompt registry
    prompt_version: int | None = None
    # Ledger-before-call (Phase 9): a "pending" row is written BEFORE the
    # provider call with the reserved (worst-case) estimate, then upserted
    # to "settled" with actuals after the call. A crash in between leaves a
    # pending row whose reserved cost is known spend — never unknown spend.
    ledger_status: str = "settled"          # pending | settled
    reserved_cost_micro_inr: int = 0        # estimate held before the call

    def to_dict(self) -> dict:
        return asdict(self)


class MemoryTraceStore:
    """Default store: bounded in-memory ring (dev/tests/single-process)."""

    def __init__(self, capacity: int = 10_000):
        self._records: deque[TraceRecord] = deque(maxlen=capacity)

    async def write_batch(self, records: list[TraceRecord]) -> None:
        # Upsert by request_id: a settled final record replaces its pending
        # ledger row (same id), and stream redelivery stays idempotent.
        # Within one batch the LAST record per id wins (pending then settled
        # can arrive together when the pipeline batches writes).
        seen: set[str] = set()
        deduped = []
        for r in reversed(records):
            if r.request_id not in seen:
                seen.add(r.request_id)
                deduped.append(r)
        records = list(reversed(deduped))
        ids = {r.request_id for r in records}
        if ids and any(r.request_id in ids for r in self._records):
            kept = [r for r in self._records if r.request_id not in ids]
            self._records = deque(kept, maxlen=self._records.maxlen)
        self._records.extend(records)

    async def count(self, team_id: str | None = None) -> int:
        if team_id is None:
            return len(self._records)
        return sum(1 for r in self._records if r.team_id == team_id)

    async def recent(self, limit: int = 50, team_id: str | None = None) -> list[dict]:
        out = []
        for r in reversed(self._records):
            if team_id is None or r.team_id == team_id:
                out.append(r.to_dict())
                if len(out) >= limit:
                    break
        return out

    async def query(self, limit: int = 50, team_id: str | None = None,
                    status: int | None = None, provider: str | None = None,
                    request_id: str | None = None) -> list[dict]:
        out = []
        for r in reversed(self._records):
            if team_id is not None and r.team_id != team_id:
                continue
            if status is not None and r.status != status:
                continue
            if provider is not None and r.provider != provider:
                continue
            if request_id is not None and r.request_id != request_id:
                continue
            out.append(r.to_dict())
            if len(out) >= limit:
                break
        return out

    async def aggregate(self, since_ts: float | None = None) -> dict:
        recs = [r for r in self._records
                if since_ts is None or r.ts >= since_ts]
        return summarize_records([r.to_dict() for r in recs])

    async def sweep_orphans(self, older_than_s: float = 120.0,
                             now: float | None = None) -> int:
        """Settle stale pending rows at their reserved estimate (Phase 9.1).

        A request whose process died between the ledger intent and the
        settle leaves a pending row; after `older_than_s` it is settled at
        the reserved (worst-case) estimate — conservative: assumed spent,
        never free. A late real settle still overwrites via write_batch
        upsert, so sweeping a genuinely slow request is corrected, not
        double-counted. Returns rows swept."""
        cutoff = (time.time() if now is None else now) - older_than_s
        swept = [replace(r, ledger_status="settled",
                         cost_micro_inr=int(r.reserved_cost_micro_inr or 0))
                 for r in self._records
                 if r.ledger_status == "pending" and r.ts < cutoff]
        if swept:
            await self.write_batch(swept)
        return len(swept)

    async def ledger_summary(self, team_id: str | None = None,
                             pending_limit: int = 50) -> dict:
        """Ledger-before-call totals (Phase 9): settled actuals plus pending
        reservations per team, and the pending rows themselves. Effective
        spend = settled_micro_inr + pending_micro_inr."""
        teams: dict[str, dict] = {}
        pending: list[dict] = []
        for r in reversed(self._records):
            if team_id is not None and r.team_id != team_id:
                continue
            g = teams.setdefault(r.team_id, {
                "settled_micro_inr": 0, "pending_micro_inr": 0,
                "settled_count": 0, "pending_count": 0, "settled_tokens": 0})
            if r.ledger_status == "pending":
                g["pending_micro_inr"] += int(r.reserved_cost_micro_inr or 0)
                g["pending_count"] += 1
                if len(pending) < pending_limit:
                    pending.append(r.to_dict())
            else:
                g["settled_micro_inr"] += int(r.cost_micro_inr or 0)
                g["settled_count"] += 1
                g["settled_tokens"] += int(r.total_tokens or 0)
        for g in teams.values():
            g["effective_micro_inr"] = g["settled_micro_inr"] + g["pending_micro_inr"]
        return {"teams": teams, "pending": pending}


def percentile(sorted_vals: list, q: float):
    if not sorted_vals:
        return None
    idx = min(len(sorted_vals) - 1, int(q * len(sorted_vals)))
    return sorted_vals[idx]


def summarize_records(recs: list[dict]) -> dict:
    """Shared aggregation shape for memory + Postgres stores (M7 dashboard)."""
    total = len(recs)
    errors = sum(1 for r in recs if int(r.get("status") or 0) >= 400)
    lat = sorted(int(r.get("latency_ms") or 0) for r in recs)
    ovl = sorted(int(r.get("overhead_ms") or 0) for r in recs)

    def group(keyfn, key_name):
        groups: dict = {}
        for r in recs:
            k = keyfn(r)
            g = groups.setdefault(k, {key_name: k, "requests": 0, "errors": 0,
                                      "total_cost_micro_inr": 0, "total_tokens": 0,
                                      "_lat": []})
            g["requests"] += 1
            if int(r.get("status") or 0) >= 400:
                g["errors"] += 1
            g["total_cost_micro_inr"] += int(r.get("cost_micro_inr") or 0)
            g["total_tokens"] += int(r.get("total_tokens") or 0)
            g["_lat"].append(int(r.get("latency_ms") or 0))
        out = []
        for g in groups.values():
            gl = sorted(g.pop("_lat"))
            out.append({**g, "error_rate": round(g["errors"] / g["requests"], 4)
                        if g["requests"] else 0.0,
                        "avg_latency_ms": round(sum(gl) / len(gl), 1) if gl else 0,
                        "p95_latency_ms": percentile(gl, 0.95)})
        return out

    by_team = group(lambda r: r.get("team_id") or "", "team_id")
    by_team.sort(key=lambda g: -g["total_cost_micro_inr"])
    cache_counts = {"hit_exact": 0, "hit_semantic": 0, "miss": 0, "bypass": 0}
    for r in recs:
        cs = r.get("cache_status") or "bypass"
        cache_counts[cs] = cache_counts.get(cs, 0) + 1
    served = cache_counts.get("hit_exact", 0) + cache_counts.get("hit_semantic", 0)
    decided = served + cache_counts.get("miss", 0)
    ab_groups: dict = {}
    for r in recs:
        if not r.get("ab_bucket"):
            continue
        k = (r.get("team_id") or "", r.get("ab_bucket"), r.get("model") or "")
        g = ab_groups.setdefault(k, {"team_id": k[0], "ab_bucket": k[1],
                                     "model": k[2], "requests": 0, "errors": 0,
                                     "total_cost_micro_inr": 0, "_lat": []})
        g["requests"] += 1
        if int(r.get("status") or 0) >= 400:
            g["errors"] += 1
        g["total_cost_micro_inr"] += int(r.get("cost_micro_inr") or 0)
        g["_lat"].append(int(r.get("latency_ms") or 0))
    ab = []
    for g in ab_groups.values():
        gl = sorted(g.pop("_lat"))
        ab.append({**g, "error_rate": round(g["errors"] / g["requests"], 4)
                   if g["requests"] else 0.0,
                   "avg_latency_ms": round(sum(gl) / len(gl), 1) if gl else 0})
    return {
        "requests": total,
        "errors": errors,
        "error_rate": round(errors / total, 4) if total else 0.0,
        "latency_ms": {"p50": percentile(lat, 0.50), "p95": percentile(lat, 0.95),
                       "p99": percentile(lat, 0.99),
                       "avg": round(sum(lat) / len(lat), 1) if lat else 0},
        "overhead_ms": {"p50": percentile(ovl, 0.50), "p95": percentile(ovl, 0.95),
                        "avg": round(sum(ovl) / len(ovl), 1) if ovl else 0},
        "total_cost_micro_inr": sum(int(r.get("cost_micro_inr") or 0) for r in recs),
        "total_tokens": sum(int(r.get("total_tokens") or 0) for r in recs),
        "fallbacks": sum(1 for r in recs if r.get("fallback")),
        "cache": {**cache_counts,
                  "hit_rate": round(served / decided, 4) if decided else 0.0},
        "by_team": by_team,
        "by_provider": group(lambda r: r.get("provider") or "none", "provider"),
        "ab": ab,
    }


class TracePipeline:
    """Bounded queue + batching worker. enqueue() never blocks."""

    def __init__(self, store, maxsize: int = 10_000, batch: int = 100,
                 flush_interval_s: float = 0.5):
        self.store = store
        self._queue: asyncio.Queue[TraceRecord] = asyncio.Queue(maxsize=maxsize)
        self._batch = batch
        self._flush_interval_s = flush_interval_s
        self._task: asyncio.Task | None = None
        self.enqueued = 0
        self.dropped = 0
        self.written = 0

    def enqueue(self, record: TraceRecord) -> bool:
        try:
            self._queue.put_nowait(record)
            self.enqueued += 1
            return True
        except asyncio.QueueFull:
            self.dropped += 1
            log.warning("trace queue full — dropping trace for %s", record.request_id)
            return False

    async def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._worker())

    async def stop(self) -> None:
        if self._task is not None:
            await self.flush()
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    async def flush(self) -> None:
        """Wait until every queued trace has been handed to the store."""
        await self._queue.join()

    async def _worker(self) -> None:
        while True:
            first = await self._queue.get()
            batch = [first]
            try:
                # brief coalescing window so bursts become one write
                try:
                    nxt = await asyncio.wait_for(self._queue.get(),
                                                 timeout=self._flush_interval_s)
                    batch.append(nxt)
                except asyncio.TimeoutError:
                    pass
                while len(batch) < self._batch:
                    try:
                        batch.append(self._queue.get_nowait())
                    except asyncio.QueueEmpty:
                        break
                try:
                    await self.store.write_batch(batch)
                    self.written += len(batch)
                except Exception as e:  # noqa: BLE001 — traces must not kill gateway
                    log.error("trace store write failed (%d dropped): %s", len(batch), e)
            finally:
                for _ in batch:
                    self._queue.task_done()

    def stats(self) -> dict:
        return {"queue_depth": self._queue.qsize(), "enqueued": self.enqueued,
                "dropped": self.dropped, "written": self.written,
                "store": type(self.store).__name__}
