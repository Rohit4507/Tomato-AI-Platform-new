"""Postgres-backed team store + trace store (Phase 3 persistence).

Activated when DATABASE_URL is set; otherwise the gateway stays fully
in-memory. Design:
- Teams live in Postgres; the gateway keeps an in-memory cache of them and
  refreshes every `config_poll_s` seconds (default 1s) — control-plane
  changes (new team, new budget, revoke) land without a deploy.
- authenticate() reads only the cache (no DB hit on the hot path).
- Traces are written by the trace worker in batches.
- Vectors: semantically-cached responses persist to the `cache_entries`
  table (PostgresCachePersistence, Phase 9) — a pgvector `vector(384)`
  column (+ HNSW cosine index) when the pgvector extension is available,
  with a JSONB embedding fallback for other dimensions/servers. The
  gateway still serves lookups from its in-memory index, hydrated from
  Postgres at startup — see cache.py.
All DB calls are synchronous psycopg, always invoked via asyncio.to_thread
or from the trace worker's threadpool, never on the event loop.
"""
import asyncio
import json
import logging
import time

from .store import Team, make_eval_team
from .traces import TraceRecord, summarize_records

log = logging.getLogger("tomato.pgstore")


def _jdumps(v) -> str:
    """json.dumps that keeps real UTF-8 characters (₹ etc.) instead of
    unicode escapes — SQL_ASCII servers reject the escapes, UTF8 ones
    accept both; literal characters work everywhere."""
    return json.dumps(v, ensure_ascii=False)

_TEAMS_DDL = """
CREATE TABLE IF NOT EXISTS teams (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    api_key_hash TEXT NOT NULL UNIQUE,
    api_key_prefix TEXT NOT NULL,
    rpm INTEGER NOT NULL DEFAULT 60,
    budget_inr DOUBLE PRECISION,
    budget_micro_inr BIGINT,
    token_budget BIGINT,
    blocked_topics JSONB NOT NULL DEFAULT '[]',
    policy TEXT NOT NULL DEFAULT 'cheapest',
    cache_enabled BOOLEAN NOT NULL DEFAULT TRUE,
    cache_threshold DOUBLE PRECISION,
    cache_ttl_s DOUBLE PRECISION,
    shadow_model TEXT,
    ab_model TEXT,
    ab_percent INTEGER NOT NULL DEFAULT 0,
    created_at DOUBLE PRECISION NOT NULL
)"""

# Migrations for databases created before Phase 6 (idempotent).
_TEAMS_MIGRATIONS = [
    "ALTER TABLE teams ADD COLUMN IF NOT EXISTS shadow_model TEXT",
    "ALTER TABLE teams ADD COLUMN IF NOT EXISTS ab_model TEXT",
    "ALTER TABLE teams ADD COLUMN IF NOT EXISTS ab_percent INTEGER NOT NULL DEFAULT 0",
]
_TRACES_MIGRATIONS = [
    "ALTER TABLE traces ADD COLUMN IF NOT EXISTS ab_bucket TEXT",
    # Ledger-before-call (Phase 9)
    "ALTER TABLE traces ADD COLUMN IF NOT EXISTS ledger_status TEXT NOT NULL DEFAULT 'settled'",
    "ALTER TABLE traces ADD COLUMN IF NOT EXISTS reserved_cost_micro_inr BIGINT NOT NULL DEFAULT 0",
]

_TRACES_DDL = """
CREATE TABLE IF NOT EXISTS traces (
    request_id TEXT PRIMARY KEY,
    ts DOUBLE PRECISION NOT NULL,
    team_id TEXT NOT NULL,
    route TEXT DEFAULT '',
    requested_model TEXT DEFAULT '',
    provider TEXT,
    model TEXT,
    attempts JSONB NOT NULL DEFAULT '[]',
    prompt_tokens INTEGER NOT NULL DEFAULT 0,
    completion_tokens INTEGER NOT NULL DEFAULT 0,
    total_tokens INTEGER NOT NULL DEFAULT 0,
    cost_micro_inr BIGINT NOT NULL DEFAULT 0,
    latency_ms INTEGER NOT NULL DEFAULT 0,
    overhead_ms INTEGER NOT NULL DEFAULT 0,
    cache_status TEXT NOT NULL DEFAULT 'bypass',
    ab_bucket TEXT,
    fallback BOOLEAN NOT NULL DEFAULT FALSE,
    status INTEGER NOT NULL DEFAULT 0,
    error_code TEXT,
    prompt_preview TEXT DEFAULT '',
    prompt_id TEXT,
    prompt_version INTEGER,
    ledger_status TEXT NOT NULL DEFAULT 'settled',
    reserved_cost_micro_inr BIGINT NOT NULL DEFAULT 0
)"""
_TRACES_IDX = "CREATE INDEX IF NOT EXISTS traces_team_ts_idx ON traces (team_id, ts)"

_TEAM_COLS = ("id, name, api_key_hash, api_key_prefix, rpm, budget_inr, "
              "budget_micro_inr, token_budget, blocked_topics, policy, "
              "cache_enabled, cache_threshold, cache_ttl_s, shadow_model, "
              "ab_model, ab_percent, created_at")


def _s(v):
    """psycopg returns bytes for TEXT when the DB encoding is SQL_ASCII
    (default postgres docker image is UTF8/str — handle both)."""
    return v.decode() if isinstance(v, (bytes, bytearray)) else v


def _row_to_team(row) -> Team:
    (tid, name, key_hash, prefix, rpm, budget_inr, budget_micro, token_budget,
     blocked, policy, cache_enabled, cache_threshold, cache_ttl_s,
     shadow_model, ab_model, ab_percent, created) = row
    return Team(id=_s(tid), name=_s(name), api_key_hash=_s(key_hash),
                api_key_prefix=_s(prefix),
                rpm=rpm, budget_inr=budget_inr, budget_micro_inr=budget_micro,
                token_budget=token_budget,
                blocked_topics=[_s(b) for b in (blocked or [])],
                policy=_s(policy), cache_enabled=bool(cache_enabled),
                cache_threshold=cache_threshold, cache_ttl_s=cache_ttl_s,
                shadow_model=_s(shadow_model) if shadow_model else None,
                ab_model=_s(ab_model) if ab_model else None,
                ab_percent=ab_percent or 0,
                created_at=created)


def _connect(dsn: str):
    import psycopg
    return psycopg.connect(dsn, connect_timeout=5)


class PostgresTeamStore:
    """Same interface as store.Store, backed by Postgres + 1s poll cache."""

    def __init__(self, dsn: str):
        self._dsn = dsn
        self._teams: dict[str, Team] = {}
        self._by_hash: dict[str, Team] = {}
        self._poll_task: asyncio.Task | None = None

    def list_teams(self) -> list[Team]:
        """Cache-backed list (poller refreshes _teams every second)."""
        return list(self._teams.values())

    # -- schema / refresh (sync; call via to_thread) ---------------------------
    def ensure_schema(self) -> None:
        with _connect(self._dsn) as conn:
            conn.execute(_TEAMS_DDL)
            for stmt in _TEAMS_MIGRATIONS:
                conn.execute(stmt)
            conn.commit()

    def refresh(self) -> int:
        with _connect(self._dsn) as conn:
            rows = conn.execute(f"SELECT {_TEAM_COLS} FROM teams").fetchall()
        teams = [_row_to_team(r) for r in rows]
        self._teams = {t.id: t for t in teams}
        self._by_hash = {t.api_key_hash: t for t in teams}
        return len(teams)

    async def refresh_async(self) -> int:
        return await asyncio.to_thread(self.refresh)

    async def start_polling(self, interval_s: float = 1.0) -> None:
        await self.refresh_async()
        if self._poll_task is None:
            self._poll_task = asyncio.create_task(self._poll_loop(interval_s))

    async def stop_polling(self) -> None:
        if self._poll_task is not None:
            self._poll_task.cancel()
            self._poll_task = None

    async def _poll_loop(self, interval_s: float) -> None:
        while True:
            await asyncio.sleep(interval_s)
            try:
                await self.refresh_async()
            except Exception as e:  # noqa: BLE001 — keep serving stale cache
                log.warning("team config refresh failed (serving cache): %s", e)

    # -- Store interface ---------------------------------------------------------
    def create_eval_team(self, payload: dict) -> tuple[Team, str]:
        team, raw_key = make_eval_team(payload)   # shared validation/build

        def _insert():
            with _connect(self._dsn) as conn:
                conn.execute(
                    f"INSERT INTO teams ({_TEAM_COLS}) VALUES "
                    "(%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s,%s,%s,%s,%s,%s,%s,%s)",
                    (team.id, team.name, team.api_key_hash, team.api_key_prefix,
                     team.rpm, team.budget_inr, team.budget_micro_inr,
                     team.token_budget, _jdumps(team.blocked_topics),
                     team.policy, team.cache_enabled, team.cache_threshold,
                     team.cache_ttl_s, team.shadow_model, team.ab_model,
                     team.ab_percent, team.created_at))
                conn.commit()
        # write-through: synchronous insert so the returned key works at once;
        # create_eval_team is a cold path (not per-request hot path).
        _insert()
        self._teams[team.id] = team
        self._by_hash[team.api_key_hash] = team
        return team, raw_key

    def authenticate(self, authorization: str | None) -> Team | None:
        from .store import _hash_key
        if not authorization or not authorization.lower().startswith("bearer "):
            return None
        token = authorization[7:].strip()
        return self._by_hash.get(_hash_key(token))

    def get_team(self, team_id: str) -> Team | None:
        return self._teams.get(team_id)

    def team_count(self) -> int:
        return len(self._teams)

    def rotate_key(self, team_id: str) -> str | None:
        import secrets as _secrets
        from .store import _hash_key as _hk
        team = self._teams.get(team_id)
        if team is None:
            # may exist in DB but not yet in cache — check there too
            self.refresh()
            team = self._teams.get(team_id)
            if team is None:
                return None
        raw_key = "tmt_" + _secrets.token_urlsafe(24)
        new_hash, prefix = _hk(raw_key), raw_key[:12]
        with _connect(self._dsn) as conn:
            conn.execute("UPDATE teams SET api_key_hash=%s, api_key_prefix=%s "
                         "WHERE id=%s", (new_hash, prefix, team_id))
            conn.commit()
        self._by_hash.pop(team.api_key_hash, None)
        team.api_key_hash, team.api_key_prefix = new_hash, prefix
        self._by_hash[new_hash] = team
        return raw_key

    def revoke_key(self, team_id: str) -> bool:
        import secrets as _secrets
        from .store import _hash_key as _hk
        team = self._teams.get(team_id)
        if team is None:
            self.refresh()
            team = self._teams.get(team_id)
            if team is None:
                return False
        dead_hash = _hk(_secrets.token_urlsafe(32))
        with _connect(self._dsn) as conn:
            conn.execute("UPDATE teams SET api_key_hash=%s, api_key_prefix=%s "
                         "WHERE id=%s", (dead_hash, "revoked", team_id))
            conn.commit()
        self._by_hash.pop(team.api_key_hash, None)
        team.api_key_hash, team.api_key_prefix = dead_hash, "revoked"
        return True

    def update_team(self, team_id: str, **fields) -> Team | None:
        """Control-plane writes (Phase 4 admin API uses this)."""
        allowed = {"name", "rpm", "budget_inr", "budget_micro_inr", "token_budget",
                   "blocked_topics", "policy", "cache_enabled", "cache_threshold",
                   "cache_ttl_s", "shadow_model", "ab_model", "ab_percent"}
        sets = {k: v for k, v in fields.items() if k in allowed}
        if not sets:
            return self.get_team(team_id)

        def _update():
            clauses, params = [], []
            for k, v in sets.items():
                if k == "blocked_topics":
                    clauses.append("blocked_topics = %s::jsonb")
                    params.append(_jdumps([str(x).lower() for x in v]))
                else:
                    clauses.append(f"{k} = %s")
                    params.append(v)
            params.append(team_id)
            with _connect(self._dsn) as conn:
                conn.execute(f"UPDATE teams SET {', '.join(clauses)} WHERE id = %s",
                             params)
                conn.commit()
        _update()
        # refresh just this row into the cache
        with _connect(self._dsn) as conn:
            row = conn.execute(f"SELECT {_TEAM_COLS} FROM teams WHERE id = %s",
                               (team_id,)).fetchone()
        if row:
            team = _row_to_team(row)
            self._teams[team.id] = team
            self._by_hash[team.api_key_hash] = team
            return team
        return None


class PostgresTraceStore:
    """Batched INSERTs from the trace worker."""

    def __init__(self, dsn: str):
        self._dsn = dsn

    def ensure_schema(self) -> None:
        with _connect(self._dsn) as conn:
            conn.execute(_TRACES_DDL)
            for stmt in _TRACES_MIGRATIONS:
                conn.execute(stmt)
            conn.execute(_TRACES_IDX)
            conn.commit()

    _UPSERT_COLS = ("ts, team_id, route, requested_model, provider, model, attempts, "
                    "prompt_tokens, completion_tokens, total_tokens, cost_micro_inr, "
                    "latency_ms, overhead_ms, cache_status, ab_bucket, fallback, status, "
                    "error_code, prompt_preview, prompt_id, prompt_version, "
                    "ledger_status, reserved_cost_micro_inr")

    def _write_sync(self, records: list[TraceRecord]) -> None:
        # Ledger upsert (Phase 9): the pending row written before the provider
        # call is replaced by the settled final record (same request_id).
        # The WHERE guard ensures a settled row can never regress to pending
        # (late redelivery), while redelivered settled rows overwrite idempotently.
        sql = ("INSERT INTO traces (request_id, ts, team_id, route, requested_model, "
               "provider, model, attempts, prompt_tokens, completion_tokens, "
               "total_tokens, cost_micro_inr, latency_ms, overhead_ms, cache_status, "
               "ab_bucket, fallback, status, error_code, prompt_preview, prompt_id, "
               "prompt_version, ledger_status, reserved_cost_micro_inr) "
               "VALUES (%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s,%s,%s,%s,"
               "%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) "
               "ON CONFLICT (request_id) DO UPDATE SET "
               + ", ".join(f"{c}=EXCLUDED.{c}" for c in self._UPSERT_COLS.split(", "))
               + " WHERE traces.ledger_status = 'pending' "
                 "OR EXCLUDED.ledger_status = 'settled'")
        rows = [(r.request_id, r.ts, r.team_id, r.route, r.requested_model,
                 r.provider, r.model, _jdumps(r.attempts), r.prompt_tokens,
                 r.completion_tokens, r.total_tokens, r.cost_micro_inr,
                 r.latency_ms, r.overhead_ms, r.cache_status, r.ab_bucket, r.fallback,
                 r.status, r.error_code, r.prompt_preview, r.prompt_id,
                 r.prompt_version, r.ledger_status,
                 int(r.reserved_cost_micro_inr or 0)) for r in records]
        with _connect(self._dsn) as conn:
            with conn.cursor() as cur:
                cur.executemany(sql, rows)
            conn.commit()

    async def write_batch(self, records: list[TraceRecord]) -> None:
        if records:
            await asyncio.to_thread(self._write_sync, records)

    def _count_sync(self, team_id: str | None) -> int:
        with _connect(self._dsn) as conn:
            if team_id:
                row = conn.execute("SELECT count(*) FROM traces WHERE team_id=%s",
                                   (team_id,)).fetchone()
            else:
                row = conn.execute("SELECT count(*) FROM traces").fetchone()
        return int(row[0])

    async def count(self, team_id: str | None = None) -> int:
        return await asyncio.to_thread(self._count_sync, team_id)

    def _recent_sync(self, limit: int, team_id: str | None) -> list[dict]:
        sql = ("SELECT request_id, ts, team_id, route, requested_model, provider, "
               "model, attempts, prompt_tokens, completion_tokens, total_tokens, "
               "cost_micro_inr, latency_ms, overhead_ms, cache_status, ab_bucket, fallback, "
               "status, error_code, prompt_preview, prompt_id, prompt_version, "
               "ledger_status, reserved_cost_micro_inr "
               "FROM traces")
        params: list = []
        if team_id:
            sql += " WHERE team_id=%s"
            params.append(team_id)
        sql += " ORDER BY ts DESC LIMIT %s"
        params.append(limit)
        with _connect(self._dsn) as conn:
            rows = conn.execute(sql, params).fetchall()
        cols = ["request_id", "ts", "team_id", "route", "requested_model",
                "provider", "model", "attempts", "prompt_tokens",
                "completion_tokens", "total_tokens", "cost_micro_inr",
                "latency_ms", "overhead_ms", "cache_status", "ab_bucket", "fallback",
                "status", "error_code", "prompt_preview", "prompt_id",
                "prompt_version", "ledger_status", "reserved_cost_micro_inr"]
        return [{k: _s(v) for k, v in zip(cols, r)} for r in rows]

    async def recent(self, limit: int = 50, team_id: str | None = None) -> list[dict]:
        return await asyncio.to_thread(self._recent_sync, limit, team_id)

    def _query_sync(self, limit, team_id, status, provider, request_id):
        sql = ("SELECT request_id, ts, team_id, route, requested_model, provider, "
               "model, attempts, prompt_tokens, completion_tokens, total_tokens, "
               "cost_micro_inr, latency_ms, overhead_ms, cache_status, ab_bucket, "
               "fallback, status, error_code, prompt_preview, prompt_id, "
               "prompt_version, ledger_status, reserved_cost_micro_inr FROM traces")
        clauses, params = [], []
        if team_id:
            clauses.append("team_id=%s"); params.append(team_id)
        if status is not None:
            clauses.append("status=%s"); params.append(status)
        if provider:
            clauses.append("provider=%s"); params.append(provider)
        if request_id:
            clauses.append("request_id=%s"); params.append(request_id)
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY ts DESC LIMIT %s"
        params.append(limit)
        with _connect(self._dsn) as conn:
            rows = conn.execute(sql, params).fetchall()
        cols = ["request_id", "ts", "team_id", "route", "requested_model",
                "provider", "model", "attempts", "prompt_tokens",
                "completion_tokens", "total_tokens", "cost_micro_inr",
                "latency_ms", "overhead_ms", "cache_status", "ab_bucket",
                "fallback", "status", "error_code", "prompt_preview",
                "prompt_id", "prompt_version", "ledger_status", "reserved_cost_micro_inr"]
        return [{k: _s(v) for k, v in zip(cols, r)} for r in rows]

    async def query(self, limit: int = 50, team_id: str | None = None,
                    status: int | None = None, provider: str | None = None,
                    request_id: str | None = None) -> list[dict]:
        return await asyncio.to_thread(self._query_sync, limit, team_id,
                                       status, provider, request_id)

    def _ledger_sync(self, team_id, pending_limit) -> dict:
        teams: dict[str, dict] = {}
        where, params = ("WHERE team_id=%s", [team_id]) if team_id else ("", [])
        agg_sql = ("SELECT team_id, "
                   "COALESCE(SUM(CASE WHEN COALESCE(ledger_status,'settled')='settled' "
                   "THEN cost_micro_inr ELSE 0 END),0), "
                   "COALESCE(SUM(CASE WHEN ledger_status='pending' "
                   "THEN reserved_cost_micro_inr ELSE 0 END),0), "
                   "SUM(CASE WHEN COALESCE(ledger_status,'settled')='settled' THEN 1 ELSE 0 END), "
                   "SUM(CASE WHEN ledger_status='pending' THEN 1 ELSE 0 END), "
                   "COALESCE(SUM(CASE WHEN COALESCE(ledger_status,'settled')='settled' "
                   "THEN total_tokens ELSE 0 END),0) "
                   "FROM traces " + where + " GROUP BY team_id")
        pend_sql = ("SELECT request_id, ts, team_id, route, requested_model, provider, "
                    "model, attempts, prompt_tokens, completion_tokens, total_tokens, "
                    "cost_micro_inr, latency_ms, overhead_ms, cache_status, ab_bucket, "
                    "fallback, status, error_code, prompt_preview, prompt_id, "
                    "prompt_version, ledger_status, reserved_cost_micro_inr FROM traces "
                    "WHERE ledger_status='pending'")
        pend_params = list(params)
        if team_id:
            pend_sql += " AND team_id=%s"
        pend_sql += " ORDER BY ts DESC LIMIT %s"
        pend_params.append(pending_limit)
        cols = ["request_id", "ts", "team_id", "route", "requested_model", "provider",
                "model", "attempts", "prompt_tokens", "completion_tokens", "total_tokens",
                "cost_micro_inr", "latency_ms", "overhead_ms", "cache_status", "ab_bucket",
                "fallback", "status", "error_code", "prompt_preview", "prompt_id",
                "prompt_version", "ledger_status", "reserved_cost_micro_inr"]
        with _connect(self._dsn) as conn:
            for tid, settled, pend, scount, pcount, stoks in conn.execute(agg_sql, params).fetchall():
                g = {"settled_micro_inr": int(settled or 0),
                     "pending_micro_inr": int(pend or 0),
                     "settled_count": int(scount or 0),
                     "pending_count": int(pcount or 0),
                     "settled_tokens": int(stoks or 0)}
                g["effective_micro_inr"] = g["settled_micro_inr"] + g["pending_micro_inr"]
                teams[_s(tid)] = g
            pending = [{k: _s(v) for k, v in zip(cols, r)}
                       for r in conn.execute(pend_sql, pend_params).fetchall()]
        return {"teams": teams, "pending": pending}

    def _sweep_sync(self, older_than_s, now) -> int:
        cutoff = now - older_than_s
        with _connect(self._dsn) as conn:
            cur = conn.execute(
                "UPDATE traces SET ledger_status='settled', "
                "cost_micro_inr=reserved_cost_micro_inr "
                "WHERE ledger_status='pending' AND ts < %s", (cutoff,))
            n = cur.rowcount
            conn.commit()
        return int(n or 0)

    async def sweep_orphans(self, older_than_s: float = 120.0,
                            now: float | None = None) -> int:
        """Settle stale pending rows at their reserved estimate
        (Phase 9.1 orphan sweep; see tomato/ledger.py)."""
        return await asyncio.to_thread(
            self._sweep_sync, older_than_s,
            time.time() if now is None else now)

    async def ledger_summary(self, team_id: str | None = None,
                             pending_limit: int = 50) -> dict:
        return await asyncio.to_thread(self._ledger_sync, team_id, pending_limit)

    def _aggregate_sync(self, since_ts):
        sql = ("SELECT team_id, provider, model, status, latency_ms, "
               "overhead_ms, cost_micro_inr, total_tokens, cache_status, "
               "ab_bucket, fallback FROM traces")
        params: list = []
        if since_ts is not None:
            sql += " WHERE ts >= %s"
            params.append(since_ts)
        with _connect(self._dsn) as conn:
            rows = conn.execute(sql, params).fetchall()
        cols = ["team_id", "provider", "model", "status", "latency_ms",
                "overhead_ms", "cost_micro_inr", "total_tokens",
                "cache_status", "ab_bucket", "fallback"]
        recs = [{k: _s(v) for k, v in zip(cols, r)} for r in rows]
        return summarize_records(recs)

    async def aggregate(self, since_ts: float | None = None) -> dict:
        return await asyncio.to_thread(self._aggregate_sync, since_ts)


# --------------------------------------------------------------------------
# Phase 4: prompt registry + eval store on Postgres
# --------------------------------------------------------------------------
_PROMPTS_DDL = """
CREATE TABLE IF NOT EXISTS prompts (
    id TEXT NOT NULL,
    version INTEGER NOT NULL,
    template TEXT NOT NULL,
    variables JSONB NOT NULL DEFAULT '[]',
    description TEXT NOT NULL DEFAULT '',
    created_at DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (id, version)
)"""
_LABELS_DDL = """
CREATE TABLE IF NOT EXISTS prompt_labels (
    id TEXT PRIMARY KEY,
    version INTEGER NOT NULL
)"""
_DATASETS_DDL = """
CREATE TABLE IF NOT EXISTS eval_datasets (
    name TEXT PRIMARY KEY,
    cases JSONB NOT NULL,
    created_at DOUBLE PRECISION NOT NULL
)"""
_RUNS_DDL = """
CREATE TABLE IF NOT EXISTS eval_runs (
    id TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    dataset TEXT NOT NULL,
    config JSONB NOT NULL,
    results JSONB,
    summary JSONB,
    error TEXT,
    created_at DOUBLE PRECISION NOT NULL,
    finished_at DOUBLE PRECISION
)"""


class PostgresPromptRegistry:
    """Same interface as MemoryPromptRegistry; cache + 1s poll for reads."""

    def __init__(self, dsn: str):
        self._dsn = dsn
        self._prompts: dict[tuple[str, int], object] = {}
        self._labels: dict[str, int] = {}
        self._poll_task: asyncio.Task | None = None

    def ensure_schema(self) -> None:
        with _connect(self._dsn) as conn:
            conn.execute(_PROMPTS_DDL)
            conn.execute(_LABELS_DDL)
            conn.commit()

    def refresh(self) -> int:
        from .prompts import PromptVersion
        with _connect(self._dsn) as conn:
            rows = conn.execute(
                "SELECT id, version, template, variables, description, created_at "
                "FROM prompts").fetchall()
            labels = conn.execute("SELECT id, version FROM prompt_labels").fetchall()
        self._prompts = {}
        for pid, ver, tmpl, variables, desc, created in rows:
            pv = PromptVersion(id=_s(pid), version=ver, template=_s(tmpl),
                               variables=[_s(v) for v in (variables or [])],
                               description=_s(desc), created_at=created)
            self._prompts[(pv.id, pv.version)] = pv
        self._labels = {_s(i): v for i, v in labels}
        return len(self._prompts)

    async def refresh_async(self) -> int:
        return await asyncio.to_thread(self.refresh)

    async def start_polling(self, interval_s: float = 1.0) -> None:
        await self.refresh_async()
        if self._poll_task is None:
            self._poll_task = asyncio.create_task(self._poll_loop(interval_s))

    async def stop_polling(self) -> None:
        if self._poll_task is not None:
            self._poll_task.cancel()
            self._poll_task = None

    async def _poll_loop(self, interval_s: float) -> None:
        while True:
            await asyncio.sleep(interval_s)
            try:
                await self.refresh_async()
            except Exception as e:  # noqa: BLE001
                log.warning("prompt registry refresh failed (serving cache): %s", e)

    # -- interface ------------------------------------------------------------
    def create(self, prompt_id, template, variables=None, description="",
               version=None):
        from .prompts import PromptVersion, extract_variables, valid_prompt_id
        if not valid_prompt_id(prompt_id):
            raise ValueError("prompt id must be a slug like 'refund-triage'")
        if not isinstance(template, str) or not template.strip():
            raise ValueError("template must be a non-empty string")
        if version is None:
            existing = [v for (i, v) in self._prompts if i == prompt_id]
            version = (max(existing) + 1) if existing else 1
        if not isinstance(version, int) or version < 1:
            raise ValueError("version must be a positive integer")
        if (prompt_id, version) in self._prompts:
            raise ValueError(f"prompt {prompt_id}@{version} already exists (immutable)")
        pv = PromptVersion(id=prompt_id, version=version, template=template,
                           variables=list(variables) if variables else extract_variables(template),
                           description=description or "", created_at=time.time())

        def _insert():
            with _connect(self._dsn) as conn:
                conn.execute(
                    "INSERT INTO prompts (id, version, template, variables, "
                    "description, created_at) VALUES (%s,%s,%s,%s::jsonb,%s,%s)",
                    (pv.id, pv.version, pv.template, _jdumps(pv.variables),
                     pv.description, pv.created_at))
                conn.commit()
        _insert()
        self._prompts[(pv.id, pv.version)] = pv
        return pv

    def get(self, prompt_id, version=None):
        if version is not None:
            return self._prompts.get((prompt_id, int(version)))
        prod = self._labels.get(prompt_id)
        if prod is not None:
            pv = self._prompts.get((prompt_id, prod))
            if pv is not None:
                return pv
        existing = [v for (i, v) in self._prompts if i == prompt_id]
        if not existing:
            return None
        return self._prompts[(prompt_id, max(existing))]

    def promote(self, prompt_id, version):
        pv = self.get(prompt_id, version)
        if pv is None:
            raise KeyError(f"prompt {prompt_id}@{version} not found")

        def _upsert():
            with _connect(self._dsn) as conn:
                conn.execute(
                    "INSERT INTO prompt_labels (id, version) VALUES (%s,%s) "
                    "ON CONFLICT (id) DO UPDATE SET version=EXCLUDED.version",
                    (pv.id, pv.version))
                conn.commit()
        _upsert()
        self._labels[pv.id] = pv.version
        return pv

    def production(self, prompt_id):
        return self._labels.get(prompt_id)

    def list_prompts(self) -> dict:
        out: dict[str, dict] = {}
        for (pid, ver), pv in sorted(self._prompts.items()):
            entry = out.setdefault(pid, {"id": pid, "versions": [], "production": None})
            entry["versions"].append(pv.to_dict(include_template=False))
        for pid, entry in out.items():
            entry["production"] = self._labels.get(pid)
        return out

    def list_versions(self, prompt_id):
        return [pv for (i, _v), pv in sorted(self._prompts.items()) if i == prompt_id]


class PostgresEvalStore:
    """Datasets + runs on Postgres; same dict shapes as MemoryEvalStore."""

    def __init__(self, dsn: str):
        self._dsn = dsn

    def ensure_schema(self) -> None:
        with _connect(self._dsn) as conn:
            conn.execute(_DATASETS_DDL)
            conn.execute(_RUNS_DDL)
            conn.commit()

    def create_dataset(self, name: str, cases: list) -> dict:
        created = time.time()
        with _connect(self._dsn) as conn:
            conn.execute(
                "INSERT INTO eval_datasets (name, cases, created_at) "
                "VALUES (%s,%s::jsonb,%s) ON CONFLICT (name) DO UPDATE "
                "SET cases=EXCLUDED.cases, created_at=EXCLUDED.created_at",
                (name, _jdumps(cases), created))
            conn.commit()
        return {"name": name, "cases": cases, "created_at": created}

    def get_dataset(self, name: str) -> dict | None:
        with _connect(self._dsn) as conn:
            row = conn.execute(
                "SELECT name, cases, created_at FROM eval_datasets WHERE name=%s",
                (name,)).fetchone()
        if not row:
            return None
        return {"name": _s(row[0]), "cases": row[1], "created_at": row[2]}

    def list_datasets(self) -> list[dict]:
        with _connect(self._dsn) as conn:
            rows = conn.execute(
                "SELECT name, created_at, jsonb_array_length(cases) "
                "FROM eval_datasets ORDER BY created_at").fetchall()
        return [{"name": _s(n), "created_at": c, "cases": int(k)} for n, c, k in rows]

    @staticmethod
    def _run_from_row(row) -> dict:
        rid, status, dataset, config, results, summary, error, created, finished = row
        config = config or {}
        return {"id": _s(rid), "status": _s(status), "dataset": _s(dataset),
                "prompts": config.get("prompts", []), "models": config.get("models", []),
                "prompts_resolved": config.get("prompts_resolved"),
                "results": results, "summary": summary,
                "error": _s(error) if error else None,
                "created_at": created, "finished_at": finished}

    def save_run(self, record: dict) -> None:
        config = {"prompts": record.get("prompts", []),
                  "models": record.get("models", []),
                  "prompts_resolved": record.get("prompts_resolved")}
        with _connect(self._dsn) as conn:
            conn.execute(
                "INSERT INTO eval_runs (id, status, dataset, config, results, "
                "summary, error, created_at, finished_at) VALUES "
                "(%s,%s,%s,%s::jsonb,%s::jsonb,%s::jsonb,%s,%s,%s) "
                "ON CONFLICT (id) DO UPDATE SET status=EXCLUDED.status, "
                "config=EXCLUDED.config, results=EXCLUDED.results, "
                "summary=EXCLUDED.summary, error=EXCLUDED.error, "
                "finished_at=EXCLUDED.finished_at",
                (record["id"], record["status"], record["dataset"],
                 _jdumps(config),
                 _jdumps(record.get("results")) if record.get("results") is not None else None,
                 _jdumps(record.get("summary")) if record.get("summary") is not None else None,
                 record.get("error"), record["created_at"], record.get("finished_at")))
            conn.commit()

    def get_run(self, run_id: str) -> dict | None:
        with _connect(self._dsn) as conn:
            row = conn.execute(
                "SELECT id, status, dataset, config, results, summary, error, "
                "created_at, finished_at FROM eval_runs WHERE id=%s",
                (run_id,)).fetchone()
        return self._run_from_row(row) if row else None

    def list_runs(self) -> list[dict]:
        with _connect(self._dsn) as conn:
            rows = conn.execute(
                "SELECT id, status, dataset, config, results, summary, error, "
                "created_at, finished_at FROM eval_runs ORDER BY created_at DESC").fetchall()
        out = []
        for r in rows:
            full = self._run_from_row(r)
            out.append({k: full.get(k) for k in
                        ("id", "status", "dataset", "prompts", "models",
                         "created_at", "finished_at", "error")})
        return out


# --------------------------------------------------------------------------
# Phase 6: shadow comparisons on Postgres
# --------------------------------------------------------------------------
_SHADOW_DDL = """
CREATE TABLE IF NOT EXISTS shadow_comparisons (
    id BIGSERIAL PRIMARY KEY,
    request_id TEXT NOT NULL,
    team_id TEXT NOT NULL,
    primary_model TEXT NOT NULL,
    shadow_model TEXT NOT NULL,
    ts DOUBLE PRECISION NOT NULL,
    agreement BOOLEAN NOT NULL DEFAULT FALSE,
    similarity DOUBLE PRECISION NOT NULL DEFAULT 0,
    primary_ms INTEGER NOT NULL DEFAULT 0,
    shadow_ms INTEGER NOT NULL DEFAULT 0,
    shadow_cost_micro_inr BIGINT NOT NULL DEFAULT 0,
    error TEXT
)"""


class PostgresShadowStore:
    def __init__(self, dsn: str):
        self._dsn = dsn

    def ensure_schema(self) -> None:
        with _connect(self._dsn) as conn:
            conn.execute(_SHADOW_DDL)
            conn.commit()

    def _record_sync(self, rec) -> None:
        with _connect(self._dsn) as conn:
            conn.execute(
                "INSERT INTO shadow_comparisons (request_id, team_id, "
                "primary_model, shadow_model, ts, agreement, similarity, "
                "primary_ms, shadow_ms, shadow_cost_micro_inr, error) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                (rec.request_id, rec.team_id, rec.primary_model, rec.shadow_model,
                 rec.ts, rec.agreement, rec.similarity, rec.primary_ms,
                 rec.shadow_ms, rec.shadow_cost_micro_inr, rec.error))
            conn.commit()

    async def record(self, rec) -> None:
        await asyncio.to_thread(self._record_sync, rec)

    _COLS = ["request_id", "team_id", "primary_model", "shadow_model", "ts",
             "agreement", "similarity", "primary_ms", "shadow_ms",
             "shadow_cost_micro_inr", "error"]

    def _all_sync(self) -> list:
        from .shadow import ShadowRecord
        with _connect(self._dsn) as conn:
            rows = conn.execute(
                "SELECT request_id, team_id, primary_model, shadow_model, ts, "
                "agreement, similarity, primary_ms, shadow_ms, "
                "shadow_cost_micro_inr, error FROM shadow_comparisons "
                "ORDER BY ts DESC").fetchall()
        out = []
        for r in rows:
            kw = {k: (_s(v) if isinstance(v, (bytes, bytearray)) else v)
                  for k, v in zip(self._COLS, r)}
            out.append(ShadowRecord(**kw))
        return out

    async def recent(self, limit: int = 50) -> list[dict]:
        recs = await asyncio.to_thread(self._all_sync)
        return [r.to_dict() for r in recs[:limit]]

    async def summary(self) -> dict:
        from .shadow import summarize_shadow
        recs = await asyncio.to_thread(self._all_sync)
        return summarize_shadow(recs)

    async def count(self) -> int:
        recs = await asyncio.to_thread(self._all_sync)
        return len(recs)


# --------------------------------------------------------------------------
# Phase 9: pgvector-persisted semantic cache
# --------------------------------------------------------------------------
_CACHE_DDL_VECTOR = """
CREATE TABLE IF NOT EXISTS cache_entries (
    team_id TEXT NOT NULL,
    route_key TEXT NOT NULL,
    exact_key TEXT NOT NULL,
    fingerprint TEXT NOT NULL DEFAULT '',
    embedder TEXT NOT NULL DEFAULT '',
    embedding vector(384),
    embedding_json JSONB,
    response JSONB NOT NULL,
    created_at DOUBLE PRECISION NOT NULL,
    ttl_s DOUBLE PRECISION NOT NULL DEFAULT 3600,
    PRIMARY KEY (team_id, route_key, exact_key)
)"""

_CACHE_DDL_PLAIN = """
CREATE TABLE IF NOT EXISTS cache_entries (
    team_id TEXT NOT NULL,
    route_key TEXT NOT NULL,
    exact_key TEXT NOT NULL,
    fingerprint TEXT NOT NULL DEFAULT '',
    embedder TEXT NOT NULL DEFAULT '',
    embedding_json JSONB,
    response JSONB NOT NULL,
    created_at DOUBLE PRECISION NOT NULL,
    ttl_s DOUBLE PRECISION NOT NULL DEFAULT 3600,
    PRIMARY KEY (team_id, route_key, exact_key)
)"""

_CACHE_VEC_IDX = ("CREATE INDEX IF NOT EXISTS cache_entries_vec_idx "
                  "ON cache_entries USING hnsw (embedding vector_cosine_ops)")


class PostgresCachePersistence:
    """Write-through persistence for SemanticCache (Phase 9).

    Entries are stored as exact-key + response JSON with the embedding in a
    pgvector `vector(384)` column (HNSW cosine index) when the extension is
    available; other dimensions (e.g. a 1536-dim API embedder) or servers
    without pgvector fall back to a JSONB embedding column. Either way the
    gateway hydrates its in-memory index from here at startup, so cached
    answers survive restarts. All methods are sync psycopg — callers use
    asyncio.to_thread (see tomato/cache.py).
    """

    def __init__(self, dsn: str):
        self._dsn = dsn
        self._has_vector = False

    def ensure_schema(self) -> None:
        with _connect(self._dsn) as conn:
            try:
                conn.execute("CREATE EXTENSION IF NOT EXISTS vector")
                conn.execute(_CACHE_DDL_VECTOR)
                conn.commit()
                self._has_vector = True
            except Exception as e:  # noqa: BLE001 — JSONB fallback keeps us working
                conn.rollback()
                log.warning("pgvector unavailable (%s) — cache embeddings as JSONB", e)
                conn.execute(_CACHE_DDL_PLAIN)
                conn.commit()
                self._has_vector = False
            try:  # Phase 9.1: embedder dim/name safety on existing tables
                conn.execute("ALTER TABLE cache_entries ADD COLUMN IF NOT EXISTS "
                             "embedder TEXT NOT NULL DEFAULT ''")
                conn.commit()
            except Exception as e:  # noqa: BLE001
                conn.rollback()
                log.warning("cache embedder column migration skipped: %s", e)
            if self._has_vector:
                try:
                    conn.execute(_CACHE_VEC_IDX)
                    conn.commit()
                except Exception as e:  # noqa: BLE001 — index is an optimisation
                    conn.rollback()
                    log.warning("cache HNSW index skipped: %s", e)

    def save(self, rec: dict) -> None:
        vec = rec.get("vector") or None
        vec_txt = None
        vec_json = None
        if vec is not None:
            if self._has_vector and len(vec) == 384:
                vec_txt = json.dumps([float(x) for x in vec])
            else:
                vec_json = _jdumps(vec)
        if self._has_vector:
            sql = ("INSERT INTO cache_entries (team_id, route_key, exact_key, "
                   "fingerprint, embedder, embedding, embedding_json, response, created_at, ttl_s) "
                   "VALUES (%s,%s,%s,%s,%s,%s::vector,%s::jsonb,%s::jsonb,%s,%s) "
                   "ON CONFLICT (team_id, route_key, exact_key) DO UPDATE SET "
                   "fingerprint=EXCLUDED.fingerprint, embedder=EXCLUDED.embedder, "
                   "embedding=EXCLUDED.embedding, "
                   "embedding_json=EXCLUDED.embedding_json, response=EXCLUDED.response, "
                   "created_at=EXCLUDED.created_at, ttl_s=EXCLUDED.ttl_s")
            params = (rec["team_id"], rec["route_key"], rec["exact_key"],
                      rec.get("fingerprint", ""), rec.get("embedder", ""), vec_txt, vec_json,
                      _jdumps(rec["response"]), float(rec["created_at"]),
                      float(rec.get("ttl_s") or 3600))
        else:
            sql = ("INSERT INTO cache_entries (team_id, route_key, exact_key, "
                   "fingerprint, embedder, embedding_json, response, created_at, ttl_s) "
                   "VALUES (%s,%s,%s,%s,%s,%s::jsonb,%s::jsonb,%s,%s) "
                   "ON CONFLICT (team_id, route_key, exact_key) DO UPDATE SET "
                   "fingerprint=EXCLUDED.fingerprint, embedder=EXCLUDED.embedder, "
                   "embedding_json=EXCLUDED.embedding_json, response=EXCLUDED.response, "
                   "created_at=EXCLUDED.created_at, ttl_s=EXCLUDED.ttl_s")
            params = (rec["team_id"], rec["route_key"], rec["exact_key"],
                      rec.get("fingerprint", ""), rec.get("embedder", ""), vec_json,
                      _jdumps(rec["response"]), float(rec["created_at"]),
                      float(rec.get("ttl_s") or 3600))
        with _connect(self._dsn) as conn:
            conn.execute(sql, params)
            conn.commit()

    def load_all(self) -> list[dict]:
        cols = ("team_id, route_key, exact_key, fingerprint, "
                "embedding_json, response, created_at, ttl_s, embedder")
        with _connect(self._dsn) as conn:
            try:  # prune expired rows opportunistically
                conn.execute(
                    "DELETE FROM cache_entries WHERE created_at + ttl_s < %s",
                    (time.time(),))
                conn.commit()
            except Exception:  # noqa: BLE001
                conn.rollback()
            if self._has_vector:
                rows = conn.execute(
                    f"SELECT {cols}, embedding::text FROM cache_entries "
                    "ORDER BY created_at").fetchall()
            else:
                rows = conn.execute(
                    f"SELECT {cols} FROM cache_entries ORDER BY created_at").fetchall()
        out = []
        for r in rows:
            team_id, route_key, exact_key, fp, emb_json, resp, created, ttl = r[:8]
            emb_name = r[8] if len(r) > 8 else ""
            vec = None
            if emb_json:
                vec = [float(x) for x in emb_json]
            elif len(r) > 9 and r[9]:
                txt = r[9].strip().lstrip("[").rstrip("]")
                vec = [float(x) for x in txt.split(",")] if txt else None
            out.append({"team_id": _s(team_id), "route_key": _s(route_key),
                        "exact_key": _s(exact_key), "fingerprint": _s(fp),
                        "embedder": _s(emb_name) if emb_name else "",
                        "vector": vec, "response": resp,
                        "created_at": float(created), "ttl_s": float(ttl)})
        return out

    def delete(self, team_id: str, route_key: str, exact_key: str) -> None:
        with _connect(self._dsn) as conn:
            conn.execute("DELETE FROM cache_entries WHERE team_id=%s "
                         "AND route_key=%s AND exact_key=%s",
                         (team_id, route_key, exact_key))
            conn.commit()
