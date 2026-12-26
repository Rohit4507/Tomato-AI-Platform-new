"""Per-provider circuit breaker (Pr1nce algorithm, rewritten in Python).

Closed -> Open (5 consecutive health failures, or >=50% failures with >=10 calls
in a 30s rolling window of 1s buckets) -> HalfOpen (exactly one probe; a probe
lease can be released without a verdict if the caller goes away) -> Closed on
probe success, or Open again with doubled cooldown (30s -> 120s cap).

401/402/403-style failures hard-disable the provider for HARD_DISABLE_S; a
background re-probe (see main.py) re-admits it only after a real success.

Phase 2 runs one breaker per replica in memory. The API (allow/record/release/
snapshot) is deliberately the same shape the Redis-shared breaker (Phase 3)
will implement, so swapping the backend does not touch the executor.
"""
import threading
import time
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
    def __init__(self, name: str, cfg: Config | None = None, clock=time.monotonic):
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
                self._probing = True
            return True

    def release(self) -> None:
        """Free a half-open probe slot without a verdict (caller cancelled,
        client error, or a non-health failure must never wedge the breaker)."""
        with self._lock:
            self._probing = False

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
            return {
                "state": state,
                "window_requests": total,
                "failure_rate": round(fail / total, 3) if total else 0.0,
                "consecutive_failures": self._consecutive,
                "trips": self.trips,
                "retry_in_ms": int(max(0.0, (self._cooldown - (now - self._opened_at)) * 1000))
                if self._state == "open" else 0,
            }


class BreakerSet:
    def __init__(self, cfg: Config | None = None, clock=time.monotonic):
        self._cfg = cfg
        self._clock = clock
        self._map: dict[str, Breaker] = {}

    def get(self, provider: str) -> Breaker:
        br = self._map.get(provider)
        if br is None:
            br = self._map[provider] = Breaker(provider, self._cfg, clock=self._clock)
        return br

    def snapshots(self) -> dict[str, dict]:
        return {name: br.snapshot() for name, br in self._map.items()}
