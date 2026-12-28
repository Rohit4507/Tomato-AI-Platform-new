"""Per-key RPM (sliding 60s log) + per-team token/₹ budgets, reserve -> settle.

One atomic admission step: sliding-window RPM check, sweep expired reservations,
check spent+reserved+estimate <= budget (₹ and tokens), then reserve.
Settlement replaces the reservation with the provider-reported actuals and is
idempotent by request_id (a duplicate/late settle never double-counts).

Backends share this exact interface:
- MemoryLimiter: single replica (dev/tests), injectable clock.
- RedisLimiter: one Lua script per op, Redis TIME, hash-tagged keys {team}
  so any number of gateway replicas share limits (cluster-ready).

Redis-down policy is the caller's: main.py fails open (logs it) so a limiter
outage never becomes a platform outage.
"""
import asyncio
import math
import time
from collections import deque
from dataclasses import dataclass

RES_TTL_S = 300.0
RPM_WINDOW_MS = 60_000


@dataclass
class Admission:
    ok: bool
    reason: str = ""
    retry_after_s: float | None = None
    remaining_rpm: int | None = None
    remaining_micro_inr: int | None = None


# --------------------------------------------------------------------------
# In-memory backend
# --------------------------------------------------------------------------
class MemoryLimiter:
    def __init__(self, clock=time.monotonic):
        self._clock = clock
        self.lock = asyncio.Lock()
        self._rpm_log: dict[str, deque] = {}
        self._spent: dict[str, int] = {}
        self._tokens_used: dict[str, int] = {}
        self._res: dict[str, tuple[str, int, int, float]] = {}   # req -> (team, micro, tokens, exp)
        self._settled: dict[str, float] = {}                      # req -> expiry

    def _reserved(self, team_id: str) -> tuple[int, int]:
        micro = toks = 0
        for t, m, k, _exp in self._res.values():
            if t == team_id:
                micro += m
                toks += k
        return micro, toks

    def _sweep(self, now: float) -> None:
        for rid in [r for r, v in self._res.items() if v[3] < now]:
            del self._res[rid]
        for rid in [r for r, exp in self._settled.items() if exp < now]:
            del self._settled[rid]

    async def admit(self, key_id: str, rpm: int, team_id: str,
                    budget_micro: int | None, token_budget: int | None,
                    est_micro: int, est_tokens: int, req_id: str,
                    res_ttl_s: float = RES_TTL_S) -> Admission:
        async with self.lock:
            now = self._clock()
            self._sweep(now)
            log = self._rpm_log.setdefault(key_id, deque())
            while log and log[0] <= now - 60:
                log.popleft()
            if rpm and rpm > 0 and len(log) >= rpm:
                wait = int(math.ceil(log[0] + 60 - now)) if log else 1
                return Admission(False, "rate_limit_exceeded", retry_after_s=max(1, wait),
                                 remaining_rpm=0)
            r_micro, r_tok = self._reserved(team_id)
            spent = self._spent.get(team_id, 0)
            if budget_micro is not None and spent + r_micro + est_micro > budget_micro:
                return Admission(False, "budget_exceeded",
                                 remaining_micro_inr=max(0, budget_micro - spent - r_micro))
            if token_budget is not None and \
                    self._tokens_used.get(team_id, 0) + r_tok + est_tokens > token_budget:
                return Admission(False, "token_budget_exceeded")
            log.append(now)
            self._res[req_id] = (team_id, est_micro, est_tokens, now + res_ttl_s)
            return Admission(True, remaining_rpm=(rpm - len(log)) if rpm else None,
                             remaining_micro_inr=(budget_micro - spent - r_micro - est_micro)
                             if budget_micro is not None else None)

    async def settle(self, req_id: str, team_id: str, micro: int, tokens: int) -> None:
        async with self.lock:
            now = self._clock()
            if req_id in self._settled:
                return  # idempotent: duplicate settle is a no-op
            self._sweep(now)
            self._res.pop(req_id, None)
            self._settled[req_id] = now + 600
            self._spent[team_id] = self._spent.get(team_id, 0) + micro
            self._tokens_used[team_id] = self._tokens_used.get(team_id, 0) + tokens

    async def usage(self, team_id: str) -> dict:
        r_micro, r_tok = self._reserved(team_id)
        return {"spent_micro_inr": self._spent.get(team_id, 0),
                "reserved_micro_inr": r_micro,
                "tokens_used": self._tokens_used.get(team_id, 0),
                "reserved_tokens": r_tok}

    async def seed_spent(self, team_id: str, micro_inr: int, tokens: int) -> bool:
        """Ledger rebuild (Phase 9): initialise spent counters ONLY when the
        team has none yet (e.g. Redis flushed). Never overwrites live spend."""
        async with self.lock:
            if self._spent.get(team_id, 0) > 0 or self._tokens_used.get(team_id, 0) > 0:
                return False
            self._spent[team_id] = int(micro_inr)
            self._tokens_used[team_id] = int(tokens)
            return True


# --------------------------------------------------------------------------
# Redis backend (Lua)
# --------------------------------------------------------------------------
ADMIT_LUA = """
-- KEYS[1]=rpm zset  KEYS[2]=budget hash  KEYS[3]=reservations zset
-- ARGV: now_ms rpm budget token_budget est_micro est_tokens req_id res_ttl_s settled_ttl_s
local now = tonumber(ARGV[1]); local rpm = tonumber(ARGV[2])
local budget = tonumber(ARGV[3]); local token_budget = tonumber(ARGV[4])
local est = tonumber(ARGV[5]); local estk = tonumber(ARGV[6]); local req = ARGV[7]
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - 60000)
local n = redis.call('ZCARD', KEYS[1])
if rpm > 0 and n >= rpm then
  local oldest = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
  local wait = 1
  if oldest[2] then wait = math.ceil((tonumber(oldest[2]) + 60000 - now) / 1000) end
  return {0, 'rate_limit_exceeded', wait, 0}
end
-- sweep expired reservations + settled markers (bounded per call)
local expired = redis.call('ZRANGEBYSCORE', KEYS[3], '-inf', now, 'LIMIT', 0, 20)
for _, member in ipairs(expired) do
  if string.sub(member, 1, 2) == 's:' then
    redis.call('ZREM', KEYS[3], member)
  else
    local m = redis.call('HGET', KEYS[2], 'r:' .. member)
    if m then
      local mm, kk = string.match(m, '(%d+):(%d+)')
      redis.call('HINCRBY', KEYS[2], 'reserved', -tonumber(mm))
      redis.call('HINCRBY', KEYS[2], 'reserved_tokens', -tonumber(kk))
      redis.call('HDEL', KEYS[2], 'r:' .. member)
    end
    redis.call('ZREM', KEYS[3], member)
  end
end
local h = redis.call('HMGET', KEYS[2], 'spent', 'reserved', 'tokens_used', 'reserved_tokens')
local spent = tonumber(h[1]) or 0; local reserved = tonumber(h[2]) or 0
local tused = tonumber(h[3]) or 0; local rtok = tonumber(h[4]) or 0
if budget >= 0 and spent + reserved + est > budget then
  return {0, 'budget_exceeded', 0, math.max(0, budget - spent - reserved)}
end
if token_budget >= 0 and tused + rtok + estk > token_budget then
  return {0, 'token_budget_exceeded', 0, 0}
end
redis.call('ZADD', KEYS[1], now, req)
redis.call('PEXPIRE', KEYS[1], 61000)
if budget >= 0 or token_budget >= 0 then
  redis.call('HINCRBY', KEYS[2], 'reserved', est)
  redis.call('HINCRBY', KEYS[2], 'reserved_tokens', estk)
  redis.call('HSET', KEYS[2], 'r:' .. req, est .. ':' .. estk)
  redis.call('ZADD', KEYS[3], now + tonumber(ARGV[8]) * 1000, req)
  redis.call('EXPIRE', KEYS[2], 2592000)
  redis.call('EXPIRE', KEYS[3], 2592000)
end
local remaining = (budget >= 0) and (budget - spent - reserved - est) or -1
return {1, 'ok', (rpm > 0) and (rpm - n - 1) or -1, remaining}
"""

SEED_LUA = """
-- KEYS[1]=budget hash  ARGV: micro tokens
if redis.call('HEXISTS', KEYS[1], 'spent') == 1 then return 0 end
redis.call('HSET', KEYS[1], 'spent', tonumber(ARGV[1]), 'tokens_used', tonumber(ARGV[2]))
redis.call('EXPIRE', KEYS[1], 2592000)
return 1
"""

SETTLE_LUA = """
-- KEYS[1]=budget hash  KEYS[2]=reservations zset
-- ARGV: now_ms req_id micro tokens settled_ttl_s
local now = tonumber(ARGV[1]); local req = ARGV[2]
if redis.call('ZSCORE', KEYS[2], 's:' .. req) then return 1 end  -- duplicate settle: no-op
local m = redis.call('HGET', KEYS[1], 'r:' .. req)
if m then
  local mm, kk = string.match(m, '(%d+):(%d+)')
  redis.call('HINCRBY', KEYS[1], 'reserved', -tonumber(mm))
  redis.call('HINCRBY', KEYS[1], 'reserved_tokens', -tonumber(kk))
  redis.call('HDEL', KEYS[1], 'r:' .. req)
  redis.call('ZREM', KEYS[2], req)
end
redis.call('ZADD', KEYS[2], now + tonumber(ARGV[5]) * 1000, 's:' .. req)
redis.call('HINCRBY', KEYS[1], 'spent', tonumber(ARGV[3]))
redis.call('HINCRBY', KEYS[1], 'tokens_used', tonumber(ARGV[4]))
return 1
"""


class RedisLimiter:
    def __init__(self, client):
        self.r = client
        self._admit = client.register_script(ADMIT_LUA)
        self._settle = client.register_script(SETTLE_LUA)
        self._seed = client.register_script(SEED_LUA)

    @classmethod
    def from_url(cls, url: str) -> "RedisLimiter":
        import redis.asyncio as aioredis
        return cls(aioredis.from_url(url, decode_responses=True))

    def _keys(self, key_id: str, team_id: str):
        return [f"rl:{{{team_id}}}:{key_id}", f"bud:{{{team_id}}}", f"res:{{{team_id}}}"]

    async def admit(self, key_id: str, rpm: int, team_id: str,
                    budget_micro: int | None, token_budget: int | None,
                    est_micro: int, est_tokens: int, req_id: str,
                    res_ttl_s: float = RES_TTL_S) -> Admission:
        ok, reason, a, b = await self._admit(
            keys=self._keys(key_id, team_id),
            args=[int(time.time() * 1000), rpm or 0,
                  budget_micro if budget_micro is not None else -1,
                  token_budget if token_budget is not None else -1,
                  est_micro, est_tokens, req_id, res_ttl_s, 600])
        remaining_rpm = int(a) if int(a) >= 0 else None
        remaining_micro = int(b) if int(b) >= 0 else None
        if int(ok) == 1:
            return Admission(True, remaining_rpm=remaining_rpm,
                             remaining_micro_inr=remaining_micro)
        return Admission(False, str(reason),
                         retry_after_s=float(a) if reason == "rate_limit_exceeded" else None,
                         remaining_rpm=remaining_rpm, remaining_micro_inr=remaining_micro)

    async def settle(self, req_id: str, team_id: str, micro: int, tokens: int) -> None:
        _k = self._keys("unused", team_id)
        await self._settle(keys=[_k[1], _k[2]],
                           args=[int(time.time() * 1000), req_id, int(micro), int(tokens), 600])

    async def usage(self, team_id: str) -> dict:
        h = await self.r.hgetall(f"bud:{{{team_id}}}")
        return {"spent_micro_inr": int(h.get("spent", 0)),
                "reserved_micro_inr": int(h.get("reserved", 0)),
                "tokens_used": int(h.get("tokens_used", 0)),
                "reserved_tokens": int(h.get("reserved_tokens", 0))}

    async def seed_spent(self, team_id: str, micro_inr: int, tokens: int) -> bool:
        """Ledger rebuild (Phase 9): set spent only if the hash has none."""
        res = await self._seed(keys=[f"bud:{{{team_id}}}"],
                               args=[int(micro_inr), int(tokens)])
        return int(res) == 1

    async def aclose(self) -> None:
        await self.r.aclose()


def make_limiter(settings):
    if getattr(settings, "redis_url", None) and getattr(settings, "limiter_backend", "redis") == "redis":
        return RedisLimiter.from_url(settings.redis_url)
    return MemoryLimiter()
