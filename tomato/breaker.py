"""Per-provider circuit breaker (Pr1nce algorithm, rewritten in Python).

Closed -> Open (5 consecutive health failures, or >=50% failures with >=10 calls
in a 30s rolling window of 1s buckets) -> HalfOpen (exactly one probe; a probe
lease can be released without a verdict if the caller goes away) -> Closed on
probe success, or Open again with doubled cooldown (30s -> 120s cap).

401/402/403-style failures hard-disable the provider for HARD_DISABLE_S; a
background re-probe (see main.py) re-admits it only after a real success.

Phase 2 runs one breaker per replica in memory. Phase 9 adds a Redis-
authoritative overlay (idea adopted from competitor gateways, rewritten):
the *decisions that must be shared* — a provider is OPEN, a provider is
hard-disabled, and exactly one half-open probe may run cluster-wide — live
in Redis, while per-replica window counters stay local (they only decide
when a breaker trips; trips propagate to peers in <=0.5s via the sync loop
in main.py). With no backend configured (no REDIS_URL) behaviour is
exactly the original per-process breaker.
"""
import threading
import time
import uuid
from dataclasses import dataclass

HARD_DISABLE_S = 300.0


@dataclass
class Config:
    window_s: int = 30
    min_requests: int = 10
    failure_rate: float = 0.5
    consecutive_failures: int = 5
    cooldown_s: float = 30.0
    max_cooldown_s: float = 120.0


class Breaker:
    def __init__(self, name: str, cfg: Config | None = None, clock=time.monotonic,
                 backend=None):
        # backend (optional): shared-authority probe claims, duck-typed
        # claim_probe(name, token) -> bool / release_probe(name, token).
        # Sync calls happen ONLY on the half-open path (rare), never on the
        # hot closed path; backend errors degrade to local probe semantics.
        self._backend = backend
        self._probe_token = uuid.uuid4().hex
        self._probe_claimed_shared = False
        self.name = name
        self.cfg = cfg or Config()
        self._clock = clock
        self._lock = threading.Lock()
        n = max(1, self.cfg.window_s)
        self._buckets: list[list] = [[-1, 0, 0] for _ in range(n)]  # [sec, ok, fail]
        self._state = "closed"
        self._consecutive = 0
        self._opened_at = 0.0
        self._cooldown = self.cfg.cooldown_s
        self._probing = False
        self._hard_until = 0.0
        self.trips = 0

    # -- admission ---------------------------------------------------------
    def allow(self) -> bool:
        with self._lock:
            now = self._clock()
            if now < self._hard_until:
                return False
            if self._state == "open":
                if now - self._opened_at < self._cooldown:
                    return False
                self._state = "half_open"
            if self._state == "half_open":
                if self._probing:
                    return False
                if self._backend is not None and not self._probe_claimed_shared:
                    try:
                        if not self._backend.claim_probe(self.name, self._probe_token):
                            return False   # another replica is probing right now
                        self._probe_claimed_shared = True
                    except Exception:  # noqa: BLE001 — Redis down: local probe
                        pass
                self._probing = True
            return True

    def _release_shared_probe_locked(self) -> None:
        if self._probe_claimed_shared and self._backend is not None:
            try:
                self._backend.release_probe(self.name, self._probe_token)
            except Exception:  # noqa: BLE001 — lease expires on its own (TTL)
                pass
        self._probe_claimed_shared = False

    def release(self) -> None:
        """Free a half-open probe slot without a verdict (caller cancelled,
        client error, or a non-health failure must never wedge the breaker)."""
        with self._lock:
            self._probing = False
            self._release_shared_probe_locked()

    # -- outcomes ----------------------------------------------------------
    def record(self, success: bool) -> None:
        with self._lock:
            now = self._clock()
            bk = self._bucket(now)
            if success:
                bk[1] += 1
                self._consecutive = 0
            else:
                bk[2] += 1
                self._consecutive += 1
            if self._state == "half_open":
                self._probing = False
                self._release_shared_probe_locked()
                if success:
                    self._reset()
                    self._state = "closed"
                else:
                    self._cooldown = min(self._cooldown * 2, self.cfg.max_cooldown_s)
                    self._trip(now)
                return
            if self._state == "closed" and not success and self._should_trip(now):
                self._trip(now)

    def record_hard_failure(self) -> None:
        """Credentials/billing failure: disable until the re-probe succeeds."""
        with self._lock:
            self._hard_until = self._clock() + HARD_DISABLE_S
            self._probing = False

    def clear_hard_disable(self) -> None:
        with self._lock:
            self._hard_until = 0.0

    @property
    def hard_disabled(self) -> bool:
        return self._clock() < self._hard_until

    # -- internals ---------------------------------------------------------
    def _bucket(self, now: float) -> list:
        sec = int(now)
        bk = self._buckets[sec % len(self._buckets)]
        if bk[0] != sec:
            bk[0], bk[1], bk[2] = sec, 0, 0
        return bk

    def _totals(self, now: float):
        oldest = int(now) - len(self._buckets) + 1
        ok = fail = 0
        for sec, o, f in self._buckets:
            if sec >= oldest:
                ok += o
                fail += f
        return ok, fail

    def _should_trip(self, now: float) -> bool:
        if self._consecutive >= self.cfg.consecutive_failures:
            return True
        ok, fail = self._totals(now)
        total = ok + fail
        return total >= self.cfg.min_requests and (fail / total) >= self.cfg.failure_rate

    def _trip(self, now: float) -> None:
        self._state = "open"
        self._opened_at = now
        self.trips += 1

    def _reset(self) -> None:
        for bk in self._buckets:
            bk[0], bk[1], bk[2] = -1, 0, 0
        self._consecutive = 0
        self._cooldown = self.cfg.cooldown_s

    def snapshot(self) -> dict:
        with self._lock:
            now = self._clock()
            ok, fail = self._totals(now)
            total = ok + fail
            state = self._state
            if now < self._hard_until:
                state = "disabled"
            elif state == "open" and now - self._opened_at >= self._cooldown:
                state = "half_open"
            wall = time.time()
            return {
                "state": state,
                "window_requests": total,
                "failure_rate": round(fail / total, 3) if total else 0.0,
                "consecutive_failures": self._consecutive,
                "trips": self.trips,
                "retry_in_ms": int(max(0.0, (self._cooldown - (now - self._opened_at)) * 1000))
                if self._state == "open" else 0,
                # Phase 9 shared-authority fields (wall-clock epochs survive
                # cross-process monotonic-clock differences):
                "cooldown_s": self._cooldown,
                "opened_at_wall_s": (wall - max(0.0, now - self._opened_at))
                if self._state in ("open", "half_open") else None,
                "hard_until_wall_s": (wall + (self._hard_until - now))
                if now < self._hard_until else None,
            }

    def import_shared(self, snap: dict) -> bool:
        """Adopt a peer replica's OPEN / hard-disabled state (Phase 9).

        Open state is authoritative cluster-wide: if the snapshot shows an
        open breaker at least as recent as ours, we open too (and never
        close locally-open breakers from stale snapshots). Returns True if
        local state changed. Window counters stay local by design."""
        with self._lock:
            now = self._clock()
            wall = time.time()
            applied = False
            hard_wall = snap.get("hard_until_wall_s")
            if hard_wall and float(hard_wall) > wall:
                hu = now + (float(hard_wall) - wall)
                if hu > self._hard_until:
                    self._hard_until = hu
                    applied = True
            opened_wall = snap.get("opened_at_wall_s")
            if snap.get("state") in ("open", "half_open") and opened_wall:
                opened_wall = float(opened_wall)
                my_wall = (wall - max(0.0, now - self._opened_at)) \
                    if self._state == "open" else 0.0
                if opened_wall >= my_wall - 1e-9 and \
                        (int(snap.get("trips", 0)) >= self.trips or self._state != "open"):
                    self._state = "open"
                    self._opened_at = now - max(0.0, wall - opened_wall)
                    if snap.get("cooldown_s"):
                        self._cooldown = float(snap["cooldown_s"])
                    self.trips = max(self.trips, int(snap.get("trips", 0)))
                    self._probing = False
                    applied = True
            return applied


class BreakerSet:
    def __init__(self, cfg: Config | None = None, clock=time.monotonic, backend=None):
        self._cfg = cfg
        self._clock = clock
        self._backend = backend
        self._map: dict[str, Breaker] = {}

    def get(self, provider: str) -> Breaker:
        br = self._map.get(provider)
        if br is None:
            br = self._map[provider] = Breaker(provider, self._cfg, clock=self._clock,
                                               backend=self._backend)
        return br

    def apply_shared(self, snapshots: dict) -> int:
        """Import peer breaker snapshots (Phase 9 sync loop). Returns how
        many local breakers changed state."""
        changed = 0
        for name, snap in (snapshots or {}).items():
            if isinstance(snap, dict) and self.get(name).import_shared(snap):
                changed += 1
        return changed

    def snapshots(self) -> dict[str, dict]:
        return {name: br.snapshot() for name, br in self._map.items()}
