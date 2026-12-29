"""Tomato AI Platform — Phase 3 app.

Pipeline: auth -> PII redact -> blocked-topic -> schema sanity -> route
-> admission (RPM + budget reserve) -> semantic cache (hit settles 0)
-> executor (chaos/breaker/retry/fallback on the REDACTED body)
-> JSON-schema validate + one repair retry -> cache store (redacted form)
-> placeholder restore -> settle actual usage -> trace (async queue).

Run: uvicorn tomato.main:app --host 0.0.0.0 --port 8080
Env: DATABASE_URL for Postgres teams/traces, REDIS_URL for Redis limiter.
"""
import asyncio
import copy
import hashlib
import hmac
import json
import logging
import pathlib
import re
import time
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse

from .agent import GatewayClient, RefundAgent
from .cache import SemanticCache, make_embedder, messages_to_text, skip_reason
from .config import Settings
from .evals import MemoryEvalStore, execute_run, new_run_id
from .executor import AllProvidersFailed, ClientError, Executor
from .ledger import rebuild_budgets_from_ledger, sweep_orphaned_pending
from .limiter import Admission, make_limiter
from .mcp import handle_rpc as mcp_handle_rpc
from .orders import OrderStore
from .pii import Redactor, redact_for_log
from .pricing import cost_micro_inr, estimate_micro_inr, estimate_tokens_in
from .prompts import MemoryPromptRegistry, render as render_prompt, seed_if_empty
from .providers import MockProvider, ModelInfo, OpenAICompatProvider, Provider
from .router import Router, parse_chaos
from .schemas import response_format_schema, schema_error, validate as schema_validate
from .shadow import MemoryShadowStore, ShadowRecord, jaccard
from .store import Store, Team
from .streamtraces import (RedisProbeBackend, RedisStreamTracePipeline,
                             publish_breakers, read_shared_breakers)
from .traces import MemoryTraceStore, TracePipeline, TraceRecord

log = logging.getLogger("tomato.gateway")


def default_providers(settings: Settings) -> list[Provider]:
    """Prices are USD per 1M tokens, list-price estimates (verify before billing)."""
    providers: list[Provider] = []
    # Model IDs track vendor deprecations (verified Dec 2026): Groq shut down
    # llama-3.1-8b-instant / llama-3.3-70b-versatile on 2026-08-16 (free/dev
    # keys) -> openai/gpt-oss-20b / openai/gpt-oss-120b. Gemini 2.5 Flash/Lite
    # return 404 for new projects -> gemini-3.5-flash-lite / gemini-3.8-flash.
    if settings.groq_api_key:
        providers.append(OpenAICompatProvider(
            "groq", "https://api.groq.com/openai/v1", settings.groq_api_key, [
                ModelInfo("openai/gpt-oss-20b", "groq", 1, 3, 0.075, 0.30, 300),
                ModelInfo("openai/gpt-oss-120b", "groq", 3, 6, 0.15, 0.60, 600),
            ]))
    if settings.gemini_api_key:
        providers.append(OpenAICompatProvider(
            "gemini", "https://generativelanguage.googleapis.com/v1beta/openai",
            settings.gemini_api_key, [
                ModelInfo("gemini-3.5-flash-lite", "gemini", 1, 3, 0.30, 2.50, 500),
                ModelInfo("gemini-3.8-flash", "gemini", 2, 6, 0.75, 3.75, 700),
            ]))
    if settings.openai_api_key:
        providers.append(OpenAICompatProvider(
            "openai", "https://api.openai.com/v1", settings.openai_api_key, [
                ModelInfo("gpt-4o-mini", "openai", 2, 4, 0.15, 0.60, 600),
            ]))
    # Anthropic native adapter: stretch (key intentionally unused until then).
    if settings.mock_enabled or not providers:
        providers.append(MockProvider())
    return providers


def error_response(status: int, code: str, message: str, err_type: str = "invalid_request_error",
                   headers: dict | None = None) -> JSONResponse:
    return JSONResponse(status_code=status, content={
        "error": {"message": message, "type": err_type, "code": code}}, headers=headers)


def _usage_from_stream(buf: bytes) -> dict | None:
    usage = None
    for line in buf.decode("utf-8", "ignore").splitlines():
        line = line.strip()
        if not line.startswith("data:") or "[DONE]" in line:
            continue
        try:
            obj = json.loads(line[5:])
        except ValueError:
            continue
        if isinstance(obj, dict) and obj.get("usage"):
            usage = obj["usage"]
    return usage


def _content_of(resp: dict) -> str:
    try:
        c = resp["choices"][0]["message"].get("content")
        return c if isinstance(c, str) else ""
    except Exception:  # noqa: BLE001
        return ""


def _sum_usage(*usages: dict) -> dict:
    out = {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}
    for u in usages:
        u = u or {}
        out["prompt_tokens"] += int(u.get("prompt_tokens") or 0)
        out["completion_tokens"] += int(u.get("completion_tokens") or 0)
        out["total_tokens"] += int(u.get("total_tokens") or
                                   (int(u.get("prompt_tokens") or 0) +
                                    int(u.get("completion_tokens") or 0)))
    return out


class _SseRestoreWriter:
    """Line-buffered SSE transformer: restores PII placeholders in delta
    content / tool-call arguments even when a placeholder is split across
    provider chunks. Engaged only when the request actually had PII."""

    def __init__(self, redactor: Redactor, model_id: str, request_id: str):
        self._redactor = redactor
        self._model_id = model_id
        self._request_id = request_id
        self._buf = b""
        self._restorers: dict[tuple, object] = {}

    def _restorer(self, key):
        if key not in self._restorers:
            self._restorers[key] = self._redactor.new_stream_restorer()
        return self._restorers[key]

    def feed(self, raw: bytes) -> list[bytes]:
        self._buf += raw
        out: list[bytes] = []
        while b"\n" in self._buf:
            line, self._buf = self._buf.split(b"\n", 1)
            out.extend(self._line(line + b"\n"))
        return out

    def flush(self) -> list[bytes]:
        out: list[bytes] = []
        if self._buf:
            out.extend(self._line(self._buf))
            self._buf = b""
        out.extend(self._flush_restored())
        return out

    def _flush_restored(self) -> list[bytes]:
        out: list[bytes] = []
        for (kind, idx), r in list(self._restorers.items()):
            rest = r.flush()
            self._restorers[(kind, idx)] = self._redactor.new_stream_restorer()
            if not rest:
                continue
            if kind == "content":
                delta = {"content": rest}
            else:
                delta = {"tool_calls": [{"index": idx,
                                         "function": {"arguments": rest}}]}
            chunk = {"id": self._request_id, "object": "chat.completion.chunk",
                     "created": int(time.time()), "model": self._model_id,
                     "choices": [{"index": 0, "delta": delta, "finish_reason": None}]}
            out.append(f"data: {json.dumps(chunk, ensure_ascii=False)}\n\n".encode())
        return out

    def _line(self, line: bytes) -> list[bytes]:
        s = line.decode("utf-8", "ignore")
        if not s.startswith("data:"):
            return [line]
        payload = s[5:].strip()
        if payload == "[DONE]":
            return self._flush_restored() + [line]
        try:
            obj = json.loads(payload)
        except ValueError:
            return [line]
        if not isinstance(obj, dict):
            return [line]
        changed = False
        for choice in obj.get("choices") or []:
            delta = (choice or {}).get("delta") or {}
            idx = choice.get("index", 0)
            content = delta.get("content")
            if isinstance(content, str) and content:
                new = self._restorer(("content", idx)).feed(content)
                if new != content:
                    changed = True
                delta["content"] = new
            for tc in delta.get("tool_calls") or []:
                fn = (tc or {}).get("function") or {}
                args = fn.get("arguments")
                if isinstance(args, str) and args:
                    new = self._restorer(("tool", tc.get("index", 0))).feed(args)
                    if new != args:
                        changed = True
                    fn["arguments"] = new
        if not changed:
            return [line]
        return [f"data: {json.dumps(obj, ensure_ascii=False)}\n\n".encode()]


def create_app(settings: Settings | None = None, store: Store | None = None,
               providers: list[Provider] | None = None, limiter=None,
               router: Router | None = None, executor: Executor | None = None,
               cache: SemanticCache | None = None, trace_store=None,
               trace_pipeline: TracePipeline | None = None,
               prompt_registry=None, eval_store=None) -> FastAPI:
    settings = settings or Settings.from_env()
    providers = providers if providers is not None else default_providers(settings)
    # Phase 9: Redis-authoritative breaker probe claims (one half-open probe
    # cluster-wide). Local breaker windows stay per-process; open state
    # propagates via the sync loop in lifespan. Skipped when the caller
    # injects its own router.
    probe_backend = None
    if router is None and settings.redis_url:
        try:
            probe_backend = RedisProbeBackend(settings.redis_url)
        except Exception as e:  # noqa: BLE001 — local semantics remain correct
            log.warning("breaker probe backend unavailable (%s) — local probes", e)
    router = router or Router(usd_inr=settings.usd_inr, breaker_backend=probe_backend)
    limiter = limiter if limiter is not None else make_limiter(settings)
    executor = executor if executor is not None else Executor(router, settings)
    # Phase 9: pgvector-persisted semantic cache (write-through on store,
    # hydrated at startup in lifespan). Falls back to in-memory only.
    cache_persistence = None
    if cache is None and settings.database_url and (settings.cache_persist or "pg") != "off":
        try:
            from .pgstore import PostgresCachePersistence
            cache_persistence = PostgresCachePersistence(settings.database_url)
            cache_persistence.ensure_schema()
            log.info("semantic cache persistence: Postgres (pgvector=%s)",
                     getattr(cache_persistence, "_has_vector", False))
        except Exception as e:  # noqa: BLE001 — boot must not depend on PG
            log.warning("cache persistence unavailable (%s) — in-memory cache", e)
            cache_persistence = None
    cache = cache or SemanticCache(
        make_embedder(settings),
        default_ttl_s=settings.cache_default_ttl_s,
        default_threshold=settings.cache_default_threshold,
        max_embed_inflight=settings.cache_max_embed_inflight,
        persistence=cache_persistence)

    # -- stores: Postgres when DATABASE_URL set, memory otherwise ----------
    pg_team_store = None
    if store is None and settings.database_url:
        try:
            from .pgstore import PostgresTeamStore, PostgresTraceStore
            pg_team_store = PostgresTeamStore(settings.database_url)
            pg_team_store.ensure_schema()
            pg_team_store.refresh()
            store = pg_team_store
            log.info("team store: Postgres (poll %ss)", settings.config_poll_s)
        except Exception as e:  # noqa: BLE001 — gateway must boot without PG
            log.error("Postgres team store unavailable (%s) — memory fallback", e)
            pg_team_store = None
            store = Store()
    store = store or Store()

    if trace_store is None:
        if settings.database_url:
            try:
                from .pgstore import PostgresTraceStore
                pg_traces = PostgresTraceStore(settings.database_url)
                pg_traces.ensure_schema()
                trace_store = pg_traces
            except Exception as e:  # noqa: BLE001
                log.error("Postgres trace store unavailable (%s) — memory", e)
                trace_store = MemoryTraceStore()
        else:
            trace_store = MemoryTraceStore()
    # Trace transport (Phase 7): Redis Streams when REDIS_URL is set
    # (durable, consumer-group worker), else the in-process bounded queue.
    if trace_pipeline is not None:
        pipeline = trace_pipeline
    elif settings.redis_url:
        try:
            pipeline = RedisStreamTracePipeline(trace_store, redis_url=settings.redis_url)
            log.info("trace pipeline: Redis Streams (%s)", pipeline.stream)
        except Exception as e:  # noqa: BLE001
            log.warning("Redis trace pipeline unavailable (%s) — in-process queue", e)
            pipeline = TracePipeline(trace_store, maxsize=settings.trace_queue_size)
    else:
        pipeline = TracePipeline(trace_store, maxsize=settings.trace_queue_size)

    # -- prompt registry + eval store: Postgres when DATABASE_URL set -------
    if prompt_registry is None:
        if settings.database_url:
            try:
                from .pgstore import PostgresPromptRegistry
                prompt_registry = PostgresPromptRegistry(settings.database_url)
                prompt_registry.ensure_schema()
                prompt_registry.refresh()
                log.info("prompt registry: Postgres (poll %ss)", settings.config_poll_s)
            except Exception as e:  # noqa: BLE001 — boot must not depend on PG
                log.error("Postgres prompt registry unavailable (%s) — memory", e)
                prompt_registry = MemoryPromptRegistry()
        else:
            prompt_registry = MemoryPromptRegistry()
    if eval_store is None:
        if settings.database_url:
            try:
                from .pgstore import PostgresEvalStore
                eval_store = PostgresEvalStore(settings.database_url)
                eval_store.ensure_schema()
            except Exception as e:  # noqa: BLE001
                log.error("Postgres eval store unavailable (%s) — memory", e)
                eval_store = MemoryEvalStore()
        else:
            eval_store = MemoryEvalStore()
    if settings.seed_defaults:
        try:
            if seed_if_empty(prompt_registry, eval_store):
                log.info("seeded refund-triage v1+v2 + refund-smoke dataset")
        except Exception as e:  # noqa: BLE001 — seeding must never break boot
            log.warning("prompt seeding skipped: %s", e)

    # -- shadow store (Phase 6 G3): Postgres when DATABASE_URL set ----------
    shadow_store = None
    if settings.database_url:
        try:
            from .pgstore import PostgresShadowStore
            shadow_store = PostgresShadowStore(settings.database_url)
            shadow_store.ensure_schema()
        except Exception as e:  # noqa: BLE001
            log.error("Postgres shadow store unavailable (%s) — memory", e)
            shadow_store = MemoryShadowStore()
    shadow_store = shadow_store or MemoryShadowStore()

    async def _reprobe_loop():
        """Re-admit hard-disabled providers only after a real 1-token success."""
        while True:
            await asyncio.sleep(300)
            for p in providers:
                if p.name == "mock":
                    continue
                br = router.breakers.get(p.name)
                if not br.hard_disabled:
                    continue
                try:
                    await p.complete(p.models[0].id, {
                        "model": p.models[0].id, "max_tokens": 1,
                        "messages": [{"role": "user", "content": "ping"}]})
                    br.clear_hard_disable()
                    log.info("provider %s re-admitted after successful re-probe", p.name)
                except Exception as e:  # noqa: BLE001 - keep probing next cycle
                    log.warning("re-probe of %s failed: %s", p.name, e)

    async def _warmup_embedder():
        # first embed loads the local model (~seconds); do it off the hot path
        try:
            await asyncio.to_thread(cache.embedder.embed, ["tomato gateway warmup"])
        except Exception:  # noqa: BLE001 - hash/api embedders may not need it
            pass

    async def _breaker_publisher():
        """Phase 7: publish breaker snapshots to Redis every 10s so other
        instances (and the console) can see cluster-wide breaker state."""
        import redis.asyncio as aioredis
        client = aioredis.from_url(settings.redis_url, decode_responses=True)
        try:
            while True:
                await publish_breakers(client, router.breakers.snapshots())
                await asyncio.sleep(10)
        except asyncio.CancelledError:
            raise
        finally:
            await client.aclose()

    async def _breaker_sync_loop():
        """Phase 9: import peer OPEN/hard-disable state every 0.5s and
        re-publish ours — trips propagate cluster-wide in <0.5s instead of
        the publisher's 10s. Probe claims (exactly-one) live in Redis via
        RedisProbeBackend; this loop only syncs breaker state."""
        import redis.asyncio as aioredis
        client = aioredis.from_url(settings.redis_url, decode_responses=True)
        try:
            while True:
                try:
                    shared = await read_shared_breakers(client)
                    if shared:
                        router.breakers.apply_shared(shared)
                    await publish_breakers(client, router.breakers.snapshots())
                except Exception as e:  # noqa: BLE001 — sync must never kill the app
                    log.debug("breaker sync failed: %s", e)
                await asyncio.sleep(0.5)
        except asyncio.CancelledError:
            raise
        finally:
            await client.aclose()

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        await pipeline.start()
        # Phase 9 boot sequence: hydrate the semantic cache from Postgres,
        # then rebuild any budget counters Redis lost from the ledger.
        if getattr(cache, "persistence", None) is not None:
            try:
                loaded = await cache.load_persisted()
                if loaded:
                    log.info("semantic cache: hydrated %s entries from Postgres", loaded)
            except Exception as e:  # noqa: BLE001 — cache must not block boot
                log.warning("cache hydration skipped: %s", e)
        _swept = await sweep_orphaned_pending(trace_store)
        if _swept:
            log.info("ledger sweep: settled %s orphaned pending rows at estimate", _swept)
        try:
            _rep = await rebuild_budgets_from_ledger(trace_store, limiter)
            if _rep.get("seeded"):
                log.info("ledger rebuild seeded budgets: %s", _rep["seeded"])
        except Exception as e:  # noqa: BLE001 — rebuild is best-effort at boot
            log.warning("ledger rebuild at boot skipped: %s", e)
        breaker_pub = asyncio.create_task(_breaker_publisher()) if settings.redis_url else None
        breaker_sync = asyncio.create_task(_breaker_sync_loop()) if settings.redis_url else None
        if pg_team_store is not None:
            await pg_team_store.start_polling(settings.config_poll_s)
        if hasattr(prompt_registry, "start_polling"):
            await prompt_registry.start_polling(settings.config_poll_s)
        warm = asyncio.create_task(_warmup_embedder())
        task = asyncio.create_task(_reprobe_loop()) if any(p.name != "mock" for p in providers) else None
        yield
        warm.cancel()
        if breaker_sync is not None:
            breaker_sync.cancel()
        if breaker_pub is not None:
            breaker_pub.cancel()
        if task:
            task.cancel()
        if pg_team_store is not None:
            await pg_team_store.stop_polling()
        if hasattr(prompt_registry, "stop_polling"):
            await prompt_registry.stop_polling()
        await pipeline.stop()

    app = FastAPI(title="Tomato AI Platform", version="0.7.0-phase7", lifespan=lifespan)
    app.state.settings = settings
    app.state.store = store
    app.state.providers = providers
    app.state.router = router
    app.state.limiter = limiter
    app.state.executor = executor
    app.state.cache = cache
    app.state.trace_pipeline = pipeline
    app.state.trace_store = trace_store
    app.state.prompt_registry = prompt_registry
    app.state.eval_store = eval_store
    app.state.eval_tasks = {}

    # -- Phase 5 reference refund agent -------------------------------------
    # Talks to the gateway only (in-process ASGI transport by default so the
    # demo needs no second server; TOMATO_GATEWAY_URL switches to real HTTP).
    order_store = OrderStore()
    if settings.agent_gateway_url:
        gateway_client = GatewayClient(base_url=settings.agent_gateway_url)
    else:
        gateway_client = GatewayClient(app=app)
    refund_agent = RefundAgent(gateway_client, order_store,
                               prompt_id="refund-triage",
                               max_turns=settings.agent_max_turns)
    agent_conversations: dict[str, dict] = {}
    app.state.order_store = order_store
    app.state.refund_agent = refund_agent
    app.state.agent_conversations = agent_conversations
    app.state.shadow_store = shadow_store
    app.state.shadow_tasks = set()

    async def safe_settle(req_id: str, team_id: str, micro: int, tokens: int) -> None:
        try:
            await limiter.settle(req_id, team_id, micro, tokens)
        except Exception as e:  # noqa: BLE001 - settlement must never fail the response
            log.warning("budget settle failed (fail-open): %s", e)

    def headers_for(request_id: str, team: Team, provider_name: str, model_id: str,
                    route: str, fallback: bool, attempts: int, cost_micro: int,
                    adm: Admission | None, overhead_ms: int, cache_status: str,
                    prompt_label: str | None = None,
                    ab_bucket: str | None = None) -> dict:
        h = {
            "x-tomato-request-id": request_id,
            "x-tomato-provider": provider_name,
            "x-tomato-model": model_id,
            "x-tomato-route": route,
            "x-tomato-fallback": "true" if fallback else "false",
            "x-tomato-attempts": str(attempts),
            "x-tomato-cache": cache_status,
            "x-tomato-cost-micro-inr": str(cost_micro),
            "x-tomato-overhead-ms": str(overhead_ms),
            "x-ratelimit-limit-requests": str(team.rpm),
        }
        if prompt_label:
            h["x-tomato-prompt"] = prompt_label
        if ab_bucket:
            h["x-tomato-ab"] = ab_bucket
        if adm is not None and adm.remaining_rpm is not None:
            h["x-ratelimit-remaining-requests"] = str(adm.remaining_rpm)
        return h

    def emit_trace(**kw) -> None:
        rec = TraceRecord(**kw)
        pipeline.enqueue(rec)

    async def emit_pending(**kw) -> None:
        """Ledger intent (Phase 9.1): on the Redis-Streams pipeline the
        pending row is XADD-awaited so it is durable BEFORE the provider
        call it reserves budget for; the in-process pipeline keeps the
        queue path (same-process crash loses both anyway). A timed-out
        XADD may still land server-side — the duplicate pending row
        upserts by request_id, harmless. Never raises into the request."""
        rec = TraceRecord(**kw)
        aw = getattr(pipeline, "enqueue_awaited", None)
        if aw is not None:
            try:
                await asyncio.wait_for(aw(rec), timeout=0.5)
                return
            except Exception as e:  # noqa: BLE001 — fall back to the queue
                log.debug("ledger intent awaited write failed (%s); queueing", e)
        pipeline.enqueue(rec)

    async def _run_shadow(request_id: str, team: Team, primary_model_id: str,
                          primary_content: str, primary_ms: int, body_snapshot: dict):
        """G3: background comparison run. Never raises into the hot path."""
        shadow_id = team.shadow_model
        target = None
        for p in providers:
            for mi in p.models:
                if mi.id == shadow_id:
                    target = (p, mi)
        if target is None:
            log.warning("shadow_model %s not configured for team %s", shadow_id, team.id)
            return
        _sp, smi = target
        rec = ShadowRecord(request_id=request_id, team_id=team.id,
                           primary_model=primary_model_id, shadow_model=shadow_id,
                           primary_ms=primary_ms)
        started = time.perf_counter()
        try:
            sresp, _rep = await asyncio.wait_for(
                executor.complete([target], body_snapshot, set()),
                timeout=settings.shadow_timeout_s)
            usage = sresp.get("usage") or {}
            rec.shadow_cost_micro_inr = int(cost_micro_inr(smi, usage, settings.usd_inr))
            scontent = _content_of(sresp)
            rec.similarity = jaccard(primary_content, scontent)
            rec.agreement = primary_content.strip().lower() == scontent.strip().lower()
        except Exception as e:  # noqa: BLE001 — shadow failure is data, not an error path
            rec.error = f"{type(e).__name__}: {e}"[:300]
        rec.shadow_ms = int((time.perf_counter() - started) * 1000)
        try:
            await shadow_store.record(rec)
        except Exception as e:  # noqa: BLE001
            log.warning("shadow record write failed: %s", e)

    # ---------------------------------------------------------------- health
    @app.get("/health")
    async def health():
        return {"status": "ok", "role": settings.service_role,
                "providers": [p.name for p in providers],
                "eval_hooks": settings.eval_hooks_enabled,
                "viewer_enabled": bool(settings.viewer_token),
                "cache_persistence": getattr(cache, "persistence", None) is not None,
                "breaker_authority": "redis" if settings.redis_url else "local",
                "ledger_before_call": True,
                "limiter": type(limiter).__name__,
                "store": type(store).__name__,
                "embedder": getattr(cache.embedder, "name", "unknown")}

    @app.get("/api/status")
    async def status():
        try:
            ledger = await trace_store.ledger_summary()
        except Exception:  # noqa: BLE001 — status must not 500 on ledger shape
            ledger = {}
        return {"providers": router.breakers.snapshots(), "ledger": ledger,
                "teams": store.team_count(),
                "store": type(store).__name__,
                "prompts": len(prompt_registry.list_prompts()),
                "cache": {**cache.stats(), "embedder": getattr(cache.embedder, "name", "?"),
                          "entries": cache.size()},
                "traces": pipeline.stats()}

    @app.get("/")
    async def root(request: Request):
        # Browsers (Accept: text/html) get the dashboard directly at "/",
        # so opening the preview/root URL shows the UI without typing a path.
        # API clients (curl, health checks) still get the JSON identity.
        if "text/html" in request.headers.get("accept", "") and _ui_html:
            return HTMLResponse(_ui_html)
        return {"service": "tomato-ai-platform", "phase": 7,
                "dashboard": "/admin-ui",
                "docs": "/docs/IMPLEMENTATION_PLAN.md", "openapi": "/docs"}

    # ---------------------------------------------------------------- models
    @app.get("/v1/models")
    async def list_models():
        data = [{"id": "auto", "object": "model", "created": 0, "owned_by": "tomato"}]
        for p in providers:
            for m in p.models:
                data.append({"id": m.id, "object": "model", "created": 0, "owned_by": p.name})
        return {"object": "list", "data": data}

    @app.get("/v1/usage")
    async def usage(request: Request):
        team = store.authenticate(request.headers.get("authorization"))
        if team is None:
            return error_response(401, "invalid_api_key", "invalid or missing API key",
                                  "authentication_error")
        u = await limiter.usage(team.id)
        return {"team_id": team.id, "rpm": team.rpm,
                "budget_micro_inr": team.budget_micro_inr,
                "token_budget": team.token_budget,
                "cache": cache.stats(team.id), **u}

    # ------------------------------------------------------------- eval hooks
    @app.post("/api/eval/team")
    async def eval_team(request: Request):
        if not settings.eval_hooks_enabled:
            return error_response(404, "not_found", "eval hooks disabled (set ENABLE_EVAL_HOOKS=true)")
        raw = await request.body()
        payload = {}
        if raw.strip():
            try:
                payload = json.loads(raw)
            except json.JSONDecodeError:
                return error_response(400, "invalid_request", "body must be valid JSON")
        try:
            team, raw_key = store.create_eval_team(payload)
        except ValueError as e:
            return error_response(400, "invalid_request", str(e))
        return {"api_key": raw_key, "team_id": team.id}

    @app.get("/api/eval/providers")
    async def eval_providers():
        if not settings.eval_hooks_enabled:
            return error_response(404, "not_found", "eval hooks disabled (set ENABLE_EVAL_HOOKS=true)")
        return {"providers": [p.name for p in providers]}

    # ------------------------------------------------- control plane (admin API)
    def _admin_guard(request: Request):
        """Role-aware guard (judge/viewer tokens — idea adopted from
        competitor public demos, rewritten here): the admin token may do
        everything; an optional read-only viewer token (Settings.viewer_token,
        JUDGE_TOKEN env) may GET /admin/* and call the read-only MCP tools
        (POST /mcp) but every mutation returns 403 read_only_token.
        Disabled entirely unless a viewer token is configured."""
        auth = request.headers.get("authorization") or ""
        token = auth[7:].strip() if auth.lower().startswith("bearer ") else ""
        if settings.admin_token and hmac.compare_digest(token, settings.admin_token):
            request.state.role = "admin"
            return None
        viewer = settings.viewer_token
        if viewer and token and hmac.compare_digest(token, viewer):
            request.state.role = "viewer"
            if request.method in ("GET", "HEAD") or request.url.path == "/mcp":
                return None
            return error_response(403, "read_only_token",
                                  "judge/viewer token is read-only; mutations need the admin token",
                                  "authentication_error")
        return error_response(401, "invalid_admin_token",
                              "invalid or missing admin token", "authentication_error")

    def _team_public(t: Team) -> dict:
        return {"id": t.id, "name": t.name, "rpm": t.rpm,
                "budget_inr": t.budget_inr, "budget_micro_inr": t.budget_micro_inr,
                "token_budget": t.token_budget, "blocked_topics": list(t.blocked_topics),
                "policy": t.policy, "cache_enabled": t.cache_enabled,
                "cache_threshold": t.cache_threshold, "cache_ttl_s": t.cache_ttl_s,
                "shadow_model": t.shadow_model, "ab_model": t.ab_model,
                "ab_percent": t.ab_percent,
                "api_key_prefix": t.api_key_prefix, "created_at": t.created_at}

    async def _json_body(request: Request):
        try:
            data = await request.json()
        except Exception:
            return None, error_response(400, "invalid_request", "body must be valid JSON")
        if not isinstance(data, dict):
            return None, error_response(400, "invalid_request", "body must be a JSON object")
        return data, None

    @app.post("/admin/teams")
    async def admin_create_team(request: Request):
        guard = _admin_guard(request)
        if guard:
            return guard
        payload, err = await _json_body(request)
        if err:
            return err
        try:
            team, raw_key = await asyncio.to_thread(store.create_eval_team, payload)
        except ValueError as e:
            return error_response(400, "invalid_request", str(e))
        return {"team_id": team.id, "api_key": raw_key, "team": _team_public(team)}

    @app.get("/admin/teams")
    async def admin_list_teams(request: Request):
        guard = _admin_guard(request)
        if guard:
            return guard
        teams = await asyncio.to_thread(store.list_teams)
        return {"teams": [_team_public(t) for t in teams]}

    @app.get("/admin/teams/{team_id}")
    async def admin_get_team(team_id: str, request: Request):
        guard = _admin_guard(request)
        if guard:
            return guard
        team = await asyncio.to_thread(store.get_team, team_id)
        if team is None:
            return error_response(404, "team_not_found", f"team not found: {team_id}")
        return {"team": _team_public(team)}

    @app.patch("/admin/teams/{team_id}")
    async def admin_update_team(team_id: str, request: Request):
        guard = _admin_guard(request)
        if guard:
            return guard
        payload, err = await _json_body(request)
        if err:
            return err
        fields: dict = {}
        try:
            if "name" in payload:
                if not isinstance(payload["name"], str) or not payload["name"]:
                    raise ValueError("name must be a non-empty string")
                fields["name"] = payload["name"]
            if "rpm" in payload:
                v = payload["rpm"]
                if not isinstance(v, int) or isinstance(v, bool) or v <= 0:
                    raise ValueError("rpm must be a positive integer")
                fields["rpm"] = v
            if "budget_inr" in payload:
                v = payload["budget_inr"]
                if v is None:
                    fields["budget_inr"] = None
                    fields["budget_micro_inr"] = None
                elif isinstance(v, (int, float)) and not isinstance(v, bool) and v >= 0:
                    fields["budget_inr"] = float(v)
                    fields["budget_micro_inr"] = int(float(v) * 1_000_000)
                else:
                    raise ValueError("budget_inr must be a non-negative number or null")
            if "token_budget" in payload:
                v = payload["token_budget"]
                if v is not None and (not isinstance(v, int) or isinstance(v, bool) or v < 0):
                    raise ValueError("token_budget must be a non-negative integer or null")
                fields["token_budget"] = v
            if "blocked_topics" in payload:
                v = payload["blocked_topics"]
                if not isinstance(v, list) or not all(isinstance(x, str) for x in v):
                    raise ValueError("blocked_topics must be a list of strings")
                fields["blocked_topics"] = [x.lower() for x in v]
            if "policy" in payload:
                if payload["policy"] not in ("cheapest", "fastest", "best_quality"):
                    raise ValueError("policy must be cheapest|fastest|best_quality")
                fields["policy"] = payload["policy"]
            if "cache_enabled" in payload:
                if not isinstance(payload["cache_enabled"], bool):
                    raise ValueError("cache_enabled must be a boolean")
                fields["cache_enabled"] = payload["cache_enabled"]
            if "cache_threshold" in payload:
                v = payload["cache_threshold"]
                if v is not None and (not isinstance(v, (int, float)) or isinstance(v, bool)
                                      or not 0.5 <= float(v) <= 0.999):
                    raise ValueError("cache_threshold must be between 0.5 and 0.999 or null")
                fields["cache_threshold"] = float(v) if v is not None else None
            if "cache_ttl_s" in payload:
                v = payload["cache_ttl_s"]
                if v is not None and (not isinstance(v, (int, float)) or isinstance(v, bool)
                                      or float(v) <= 0):
                    raise ValueError("cache_ttl_s must be a positive number or null")
                fields["cache_ttl_s"] = float(v) if v is not None else None
            if "shadow_model" in payload:
                v = payload["shadow_model"]
                if v is not None and (not isinstance(v, str) or not v):
                    raise ValueError("shadow_model must be a non-empty string or null")
                fields["shadow_model"] = v
            if "ab_model" in payload:
                v = payload["ab_model"]
                if v is not None and (not isinstance(v, str) or not v):
                    raise ValueError("ab_model must be a non-empty string or null")
                fields["ab_model"] = v
            if "ab_percent" in payload:
                v = payload["ab_percent"]
                if not isinstance(v, int) or isinstance(v, bool) or not 0 <= v <= 100:
                    raise ValueError("ab_percent must be an integer between 0 and 100")
                fields["ab_percent"] = v
        except ValueError as e:
            return error_response(400, "invalid_request", str(e))
        team = await asyncio.to_thread(store.update_team, team_id, **fields)
        if team is None:
            return error_response(404, "team_not_found", f"team not found: {team_id}")
        return {"team": _team_public(team)}

    @app.post("/admin/teams/{team_id}/keys")
    async def admin_rotate_key(team_id: str, request: Request):
        guard = _admin_guard(request)
        if guard:
            return guard
        raw_key = await asyncio.to_thread(store.rotate_key, team_id)
        if raw_key is None:
            return error_response(404, "team_not_found", f"team not found: {team_id}")
        return {"team_id": team_id, "api_key": raw_key}

    @app.post("/admin/teams/{team_id}/revoke")
    async def admin_revoke_key(team_id: str, request: Request):
        guard = _admin_guard(request)
        if guard:
            return guard
        ok = await asyncio.to_thread(store.revoke_key, team_id)
        if not ok:
            return error_response(404, "team_not_found", f"team not found: {team_id}")
        return {"team_id": team_id, "revoked": True}

    # -- prompts ---------------------------------------------------------------
    @app.post("/admin/prompts")
    async def admin_create_prompt(request: Request):
        guard = _admin_guard(request)
        if guard:
            return guard
        payload, err = await _json_body(request)
        if err:
            return err

        def _create():
            return prompt_registry.create(
                payload.get("id"), payload.get("template"),
                variables=payload.get("variables"),
                description=payload.get("description", ""),
                version=payload.get("version"))
        try:
            pv = await asyncio.to_thread(_create)
        except ValueError as e:
            return error_response(400, "invalid_request", str(e))
        return {"prompt": pv.to_dict(include_template=True)}

    @app.get("/admin/prompts")
    async def admin_list_prompts(request: Request):
        guard = _admin_guard(request)
        if guard:
            return guard
        return {"prompts": await asyncio.to_thread(prompt_registry.list_prompts)}

    @app.get("/admin/prompts/{prompt_id}")
    async def admin_get_prompt(prompt_id: str, request: Request):
        guard = _admin_guard(request)
        if guard:
            return guard
        versions = await asyncio.to_thread(prompt_registry.list_versions, prompt_id)
        if not versions:
            return error_response(404, "prompt_not_found", f"prompt not found: {prompt_id}")
        return {"id": prompt_id,
                "production": await asyncio.to_thread(prompt_registry.production, prompt_id),
                "versions": [v.to_dict(include_template=True) for v in versions]}

    @app.get("/admin/prompts/{prompt_id}/versions/{version}")
    async def admin_get_prompt_version(prompt_id: str, version: int, request: Request):
        guard = _admin_guard(request)
        if guard:
            return guard
        pv = await asyncio.to_thread(prompt_registry.get, prompt_id, version)
        if pv is None:
            return error_response(404, "prompt_not_found",
                                  f"prompt not found: {prompt_id}@{version}")
        return {"prompt": pv.to_dict(include_template=True)}

    @app.post("/admin/prompts/{prompt_id}/promote")
    async def admin_promote_prompt(prompt_id: str, request: Request):
        guard = _admin_guard(request)
        if guard:
            return guard
        payload, err = await _json_body(request)
        if err:
            return err
        version = payload.get("version")
        if not isinstance(version, int) or isinstance(version, bool):
            return error_response(400, "invalid_request", "'version' must be an integer")
        try:
            pv = await asyncio.to_thread(prompt_registry.promote, prompt_id, version)
        except KeyError:
            return error_response(404, "prompt_not_found",
                                  f"prompt not found: {prompt_id}@{version}")
        return {"id": pv.id, "version": pv.version, "label": "production"}

    # -- eval datasets + runs ----------------------------------------------------
    @app.post("/admin/eval-datasets")
    async def admin_create_dataset(request: Request):
        guard = _admin_guard(request)
        if guard:
            return guard
        payload, err = await _json_body(request)
        if err:
            return err
        name = payload.get("name")
        cases = payload.get("cases")
        if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9_.\-]+", name or ""):
            return error_response(400, "invalid_request", "'name' must be a slug")
        if not isinstance(cases, list) or not cases or not all(isinstance(c, dict) for c in cases):
            return error_response(400, "invalid_request", "'cases' must be a non-empty list of objects")
        ds = await asyncio.to_thread(eval_store.create_dataset, name, cases)
        return {"name": ds["name"], "cases": len(ds["cases"]), "created_at": ds["created_at"]}

    @app.get("/admin/eval-datasets")
    async def admin_list_datasets(request: Request):
        guard = _admin_guard(request)
        if guard:
            return guard
        return {"datasets": await asyncio.to_thread(eval_store.list_datasets)}

    @app.get("/admin/eval-datasets/{name}")
    async def admin_get_dataset(name: str, request: Request):
        guard = _admin_guard(request)
        if guard:
            return guard
        ds = await asyncio.to_thread(eval_store.get_dataset, name)
        if ds is None:
            return error_response(404, "dataset_not_found", f"dataset not found: {name}")
        return {"dataset": ds}

    @app.post("/admin/eval-runs")
    async def admin_create_eval_run(request: Request):
        guard = _admin_guard(request)
        if guard:
            return guard
        payload, err = await _json_body(request)
        if err:
            return err
        dataset_name = payload.get("dataset")
        prompts = payload.get("prompts")
        models = payload.get("models")
        if not isinstance(dataset_name, str) or not dataset_name:
            return error_response(400, "invalid_request", "'dataset' (name) is required")
        if not isinstance(prompts, list) or not prompts:
            return error_response(400, "invalid_request", "'prompts' must be a non-empty list")
        if not isinstance(models, list) or not models or not all(isinstance(m, str) for m in models):
            return error_response(400, "invalid_request", "'models' must be a non-empty list of model ids")
        if await asyncio.to_thread(eval_store.get_dataset, dataset_name) is None:
            return error_response(404, "dataset_not_found", f"dataset not found: {dataset_name}")
        record = {"id": new_run_id(), "status": "running", "dataset": dataset_name,
                  "prompts": prompts, "models": models, "created_at": time.time(),
                  "finished_at": None, "results": None, "summary": None, "error": None}
        await asyncio.to_thread(eval_store.save_run, record)
        task = asyncio.create_task(execute_run(
            record["id"], registry=prompt_registry, eval_store=eval_store,
            executor=executor, providers=providers, router=router, settings=settings))
        app.state.eval_tasks[record["id"]] = task
        task.add_done_callback(
            lambda _t, rid=record["id"]: app.state.eval_tasks.pop(rid, None))
        if payload.get("sync"):
            await task
        saved = await asyncio.to_thread(eval_store.get_run, record["id"])
        return saved or record

    @app.get("/admin/eval-runs")
    async def admin_list_eval_runs(request: Request):
        guard = _admin_guard(request)
        if guard:
            return guard
        return {"runs": await asyncio.to_thread(eval_store.list_runs)}

    @app.get("/admin/eval-runs/{run_id}")
    async def admin_get_eval_run(run_id: str, request: Request):
        guard = _admin_guard(request)
        if guard:
            return guard
        run = await asyncio.to_thread(eval_store.get_run, run_id)
        if run is None:
            return error_response(404, "run_not_found", f"eval run not found: {run_id}")
        return {"run": run}

    # ------------------------------------------- Phase 6: metrics/traces/shadow/MCP/UI
    @app.get("/admin/console")
    async def admin_console(request: Request):
        """One-shot aggregate for the dashboard (auto-refresh friendly):
        teams + windowed metrics + recent traces + prompts + shadow +
        providers/models/breakers/cache in a single call."""
        guard = _admin_guard(request)
        if guard:
            return guard
        try:
            window_s = float(request.query_params.get("window_s", "86400"))
        except ValueError:
            window_s = 86400.0
        since = (time.time() - window_s) if window_s > 0 else None
        teams = [_team_public(t) for t in await asyncio.to_thread(store.list_teams)]
        metrics = await trace_store.aggregate(since)
        traces = await trace_store.query(limit=200)
        prompts = await asyncio.to_thread(prompt_registry.list_prompts)
        shadow = await shadow_store.summary()
        try:
            breakers = router.breakers.snapshots()
        except Exception:  # noqa: BLE001 — dashboard must not 500 on breaker shape
            breakers = {}
        shared_breakers = {}
        if settings.redis_url:
            try:
                if isinstance(pipeline, RedisStreamTracePipeline):
                    shared_breakers = await read_shared_breakers(pipeline._redis())
                else:
                    import redis.asyncio as aioredis
                    _rc = aioredis.from_url(settings.redis_url, decode_responses=True)
                    try:
                        shared_breakers = await read_shared_breakers(_rc)
                    finally:
                        await _rc.aclose()
            except Exception:  # noqa: BLE001
                shared_breakers = {}
        try:
            ledger = await trace_store.ledger_summary()
        except Exception:  # noqa: BLE001 — console must not 500 on ledger shape
            ledger = {}
        return {"generated_at": time.time(), "window_s": window_s,
                "teams": teams, "metrics": metrics, "traces": traces, "ledger": ledger,
                "prompts": prompts, "shadow": shadow,
                "providers": [p.name for p in providers],
                "models": [mi.id for p in providers for mi in p.models],
                "breakers": breakers, "breakers_shared": shared_breakers,
                "cache": {**cache.stats(),
                          "embedder": getattr(cache.embedder, "name", "?"),
                          "entries": cache.size()}}

    @app.get("/admin/metrics/overview")
    async def admin_metrics_overview(request: Request):
        guard = _admin_guard(request)
        if guard:
            return guard
        window_s = request.query_params.get("window_s", "86400")
        try:
            window_s = float(window_s)
        except ValueError:
            return error_response(400, "invalid_request", "window_s must be a number (seconds, 0 = all)")
        since = (time.time() - window_s) if window_s > 0 else None
        agg = await trace_store.aggregate(since)
        return {"window_s": window_s, "generated_at": time.time(), **agg}

    @app.get("/admin/traces")
    async def admin_list_traces(request: Request):
        guard = _admin_guard(request)
        if guard:
            return guard
        qp = request.query_params
        try:
            limit = min(int(qp.get("limit", "50")), 500)
        except ValueError:
            return error_response(400, "invalid_request", "limit must be an integer")
        status = None
        if qp.get("status"):
            try:
                status = int(qp["status"])
            except ValueError:
                return error_response(400, "invalid_request", "status must be an integer")
        traces = await trace_store.query(
            limit=max(1, limit), team_id=qp.get("team_id"), status=status,
            provider=qp.get("provider"), request_id=qp.get("request_id"))
        return {"traces": traces}

    @app.get("/admin/traces/{request_id}")
    async def admin_get_trace(request_id: str, request: Request):
        guard = _admin_guard(request)
        if guard:
            return guard
        traces = await trace_store.query(limit=1, request_id=request_id)
        if not traces:
            return error_response(404, "trace_not_found", f"trace not found: {request_id}")
        return {"trace": traces[0]}

    @app.get("/admin/ledger")
    async def admin_ledger(request: Request):
        guard = _admin_guard(request)
        if guard:
            return guard
        try:
            pending_limit = min(int(request.query_params.get("pending_limit", "50")), 500)
        except ValueError:
            return error_response(400, "invalid_request", "pending_limit must be an integer")
        summary = await trace_store.ledger_summary(
            team_id=request.query_params.get("team_id"),
            pending_limit=max(1, pending_limit))
        return {"ledger": summary}

    @app.post("/admin/ledger/rebuild")
    async def admin_ledger_rebuild(request: Request):
        guard = _admin_guard(request)
        if guard:
            return guard
        swept = await sweep_orphaned_pending(trace_store)
        report = await rebuild_budgets_from_ledger(trace_store, limiter)
        report["orphaned_swept"] = swept
        return {"rebuild": report}

    @app.get("/admin/shadow")
    async def admin_shadow_report(request: Request):
        guard = _admin_guard(request)
        if guard:
            return guard
        try:
            limit = min(int(request.query_params.get("limit", "50")), 500)
        except ValueError:
            limit = 50
        return {"summary": await shadow_store.summary(),
                "recent": await shadow_store.recent(limit=max(1, limit))}

    @app.post("/mcp")
    async def mcp_endpoint(request: Request):
        guard = _admin_guard(request)
        if guard:
            return guard
        payload, err = await _json_body(request)
        if err:
            return err
        result = await mcp_handle_rpc(payload, trace_store=trace_store,
                                      router=router, cache=cache)
        if result is None:      # notification: accepted, no response body
            return JSONResponse(status_code=202, content={})
        return result

    _ui_path = pathlib.Path(__file__).parent / "static" / "admin.html"
    try:
        _ui_html = _ui_path.read_text(encoding="utf-8")
    except OSError:
        _ui_html = None

    @app.get("/admin-ui", response_class=HTMLResponse)
    async def admin_ui():
        if _ui_html is None:
            return HTMLResponse("<h1>Tomato Admin</h1><p>UI file missing.</p>", status_code=404)
        return HTMLResponse(_ui_html)

    # ------------------------------------------------- Phase 5 refund agent (M8)
    def _team_guard(request: Request):
        team = store.authenticate(request.headers.get("authorization"))
        if team is None:
            return None, error_response(401, "invalid_api_key",
                                        "invalid or missing API key", "authentication_error")
        return team, None

    @app.post("/agent/conversations")
    async def agent_new_conversation(request: Request):
        team, err = _team_guard(request)
        if err:
            return err
        payload, perr = await _json_body(request)
        if perr:
            return perr
        message = payload.get("message")
        if not isinstance(message, str) or not message.strip():
            return error_response(400, "invalid_request", "'message' must be a non-empty string")
        chaos = payload.get("chaos")
        if chaos is not None and not isinstance(chaos, str):
            return error_response(400, "invalid_request", "'chaos' must be a string like 'fail-provider=mock'")
        raw_key = (request.headers.get("authorization") or "")[7:].strip()
        result = await refund_agent.run(message, raw_key, chaos=chaos)
        record = result.to_dict()
        agent_conversations[record["conversation_id"]] = record
        return record

    @app.get("/agent/conversations/{conversation_id}")
    async def agent_get_conversation(conversation_id: str, request: Request):
        _team, err = _team_guard(request)
        if err:
            return err
        record = agent_conversations.get(conversation_id)
        if record is None:
            return error_response(404, "conversation_not_found",
                                  f"conversation not found: {conversation_id}")
        return record

    @app.get("/agent/orders")
    async def agent_list_orders(request: Request):
        _team, err = _team_guard(request)
        if err:
            return err
        return {"orders": [o.to_dict() for o in order_store.list_orders()]}

    @app.get("/agent/orders/{order_id}")
    async def agent_get_order(order_id: str, request: Request):
        _team, err = _team_guard(request)
        if err:
            return err
        order = order_store.get(order_id)
        if order is None:
            return error_response(404, "order_not_found", f"order not found: {order_id}")
        return {"order": order.to_dict()}

    # ------------------------------------------------------------ chat gateway
    @app.post("/v1/chat/completions")
    async def chat_completions(request: Request):
        started = time.perf_counter()
        request_id = "req_" + uuid.uuid4().hex[:16]
        team = store.authenticate(request.headers.get("authorization"))
        if team is None:
            return error_response(401, "invalid_api_key", "invalid or missing API key",
                                  "authentication_error")
        try:
            body = await request.json()
        except Exception:
            return error_response(400, "invalid_request", "body must be valid JSON")
        if not isinstance(body, dict) or not isinstance(body.get("messages"), list) or not body["messages"]:
            return error_response(400, "invalid_request", "'messages' must be a non-empty list")

        # ---- prompt registry: resolve + render BEFORE redaction so any PII
        # arriving via variables is redacted like everything else.
        prompt_meta: tuple[str, int] | None = None
        prompt_label: str | None = None
        ab_bucket: str | None = None
        raw_messages = body["messages"]
        prompt_ref = body.get("prompt")
        if prompt_ref is not None:
            if not isinstance(prompt_ref, dict) or not isinstance(prompt_ref.get("id"), str):
                return error_response(400, "invalid_request",
                                      "'prompt' must be an object like {\"id\": \"refund-triage\", \"version\": 2, \"variables\": {...}}")
            pid = prompt_ref["id"]
            pver = prompt_ref.get("version")
            try:
                pv = prompt_registry.get(pid, int(pver) if pver is not None else None)
            except (TypeError, ValueError):
                pv = None
            if pv is None:
                return error_response(404, "prompt_not_found",
                                      f"prompt not found: {pid}" + (f"@{pver}" if pver is not None else ""))
            variables = prompt_ref.get("variables") or {}
            if not isinstance(variables, dict):
                return error_response(400, "invalid_request", "'prompt.variables' must be an object")
            try:
                rendered = render_prompt(pv.template, variables)
            except KeyError as ke:
                return error_response(400, "prompt_variables_missing",
                                      f"missing prompt variables: {ke.args[0]}")
            prompt_meta = (pv.id, pv.version)
            prompt_label = pv.ref
            msgs = copy.deepcopy(raw_messages)
            if msgs and isinstance(msgs[0], dict) and msgs[0].get("role") == "system" \
                    and isinstance(msgs[0].get("content"), str):
                msgs[0] = {**msgs[0], "content": rendered + "\n\n" + msgs[0]["content"]}
            else:
                msgs = [{"role": "system", "content": rendered}] + msgs
            raw_messages = msgs

        # ---- PII redaction: provider, traces and logs only see placeholders
        redactor = Redactor() if settings.pii_enabled else None
        provider_body = copy.deepcopy(body)
        provider_body.pop("prompt", None)
        provider_body["messages"] = redactor.redact_messages(raw_messages) \
            if redactor is not None else raw_messages
        had_pii = bool(redactor and redactor.found)
        prompt_text = messages_to_text(provider_body["messages"])
        prompt_preview = redact_for_log(prompt_text)[:300]

        def trace_base(**over):
            base = dict(request_id=request_id, team_id=team.id, route=team.policy,
                        requested_model=str(body.get("model") or "auto"),
                        latency_ms=int((time.perf_counter() - started) * 1000),
                        prompt_preview=prompt_preview,
                        ab_bucket=ab_bucket,
                        prompt_id=prompt_meta[0] if prompt_meta else None,
                        prompt_version=prompt_meta[1] if prompt_meta else None)
            base.update(over)
            return base

        # Blocked topics before anything spends money (on redacted text).
        # Match = substring OR all topic tokens present (order-free) — catches
        # "refund-policy!" / "policy refund" variants without the false-block
        # risk of an embedding-similarity blocklist.
        joined = prompt_text.lower()
        joined_tokens = set(re.findall(r"[a-z0-9]+", joined))
        for topic in team.blocked_topics:
            topic_tokens = set(re.findall(r"[a-z0-9]+", topic))
            if topic and (topic in joined or
                          (topic_tokens and topic_tokens <= joined_tokens)):
                emit_trace(**trace_base(status=400, error_code="blocked_topic"))
                return error_response(400, "blocked_topic",
                                      f"topic blocked by team policy: {topic}",
                                      "content_policy_error")

        # Schema sanity at the door: a malformed client schema is never
        # worth a provider call.
        client_schema = response_format_schema(body)
        if client_schema is not None:
            serr = schema_error(client_schema)
            if serr:
                emit_trace(**trace_base(status=400, error_code="invalid_request"))
                return error_response(400, "invalid_request", serr)

        requested_model = body.get("model") or "auto"
        tokens_in = estimate_tokens_in(provider_body)
        max_out = body.get("max_tokens") or body.get("max_completion_tokens")
        candidates = router.candidates(requested_model, providers, policy=team.policy,
                                       tokens_in=tokens_in, max_out=max_out)
        chaos = parse_chaos(request.headers.get("x-tomato-chaos"))
        if not candidates:
            emit_trace(**trace_base(provider=None, status=503,
                                    error_code="all_providers_failed", cache_status="bypass"))
            return error_response(503, "all_providers_failed", "no providers configured",
                                  "upstream_error")

        # A/B routing (bonus): deterministic bucket per request; bucket B
        # tries the experiment model first (normal fallbacks still apply).
        if team.ab_model and team.ab_percent > 0 and requested_model == "auto":
            bucket_val = int(hashlib.sha256(request_id.encode()).hexdigest()[:2], 16) % 100
            ab_bucket = "B" if bucket_val < team.ab_percent else "A"
            if ab_bucket == "B":
                for cand in candidates:
                    if cand[1].id == team.ab_model:
                        candidates = [cand] + [c for c in candidates if c[1].id != team.ab_model]
                        break

        # Chaos injection: named providers are attempted first (recorded as
        # chaos attempts) so failover is exercised even when policy routing
        # would not have picked them first (e.g. mock demoted for `auto`).
        candidates = router.chaos_first(candidates, chaos)

        # Admission: price the reservation at the most expensive candidate
        # failover could land on, so spend cannot overshoot the budget.
        est_micro = max(estimate_micro_inr(mi, tokens_in, max_out, settings.usd_inr)
                        for _p, mi in candidates)
        est_tokens = tokens_in + min(max_out or 512, 512)
        key_id = f"{team.id}:{team.api_key_prefix}"
        try:
            adm = await limiter.admit(key_id, team.rpm, team.id, team.budget_micro_inr,
                                      team.token_budget, est_micro, est_tokens, request_id)
        except Exception as e:  # Redis outage must not become a platform outage
            log.warning("limiter admit failed open: %s", e)
            adm = Admission(True)
        if not adm.ok:
            emit_trace(**trace_base(status=429, error_code=adm.reason or "budget_exceeded",
                                    cache_status="bypass"))
            hdrs = {}
            if adm.reason == "rate_limit_exceeded":
                ra = str(int(adm.retry_after_s or 1))
                hdrs = {"Retry-After": ra, "x-ratelimit-limit-requests": str(team.rpm),
                        "x-ratelimit-remaining-requests": "0"}
                return error_response(429, "rate_limit_exceeded",
                                      f"rate limit exceeded: {team.rpm} requests per minute",
                                      "rate_limit_error", headers=hdrs)
            if adm.reason == "token_budget_exceeded":
                return error_response(429, "token_budget_exceeded", "team token budget exhausted",
                                      "insufficient_quota")
            return error_response(429, "budget_exceeded",
                                  f"team budget exhausted: remaining micro-INR {adm.remaining_micro_inr}, "
                                  f"this request needs up to {est_micro}",
                                  "insufficient_quota")

        is_stream = bool(body.get("stream"))
        route_key = str(requested_model)
        if ab_bucket:   # never serve bucket A's cached answer to bucket B
            route_key = f"{route_key}|ab={ab_bucket}"
        skip = skip_reason(provider_body, had_pii, chaos)
        # Per-request cache opt-out (e.g. budget-exhaustion tests that repeat
        # one prompt): X-Tomato-Cache: off|no-cache|bypass|disabled.
        if skip is None and (request.headers.get("x-tomato-cache") or "").strip().lower() \
                in ("off", "no-cache", "bypass", "disabled"):
            skip = "header"
        cache_status = "bypass"

        # ---- semantic cache lookup (hit settles at 0) -----------------------
        if skip is not None:
            cache.note_bypass(team.id, skip)
        elif not team.cache_enabled:
            cache.note_bypass(team.id, "disabled")
        else:
            cache_status, cached = await cache.lookup(
                team.id, route_key, prompt_text, provider_body,
                threshold=team.cache_threshold,
                embed_timeout_s=settings.cache_embed_timeout_s)
            if cached is not None:
                meta = cached.pop("_tomato_meta", {}) or {}
                if redactor is not None:
                    redactor.restore_response(cached)
                await safe_settle(request_id, team.id, 0, 0)
                overhead = int((time.perf_counter() - started) * 1000)
                emit_trace(**trace_base(
                    provider=meta.get("provider"), model=meta.get("model") or cached.get("model"),
                    cache_status=cache_status, status=200, overhead_ms=overhead,
                    prompt_tokens=int((cached.get("usage") or {}).get("prompt_tokens") or 0),
                    completion_tokens=int((cached.get("usage") or {}).get("completion_tokens") or 0),
                    total_tokens=int((cached.get("usage") or {}).get("total_tokens") or 0)))
                hdrs = headers_for(request_id, team, meta.get("provider") or "cache",
                                   meta.get("model") or cached.get("model") or "cached",
                                   team.policy, False, 0, 0, adm, overhead, cache_status,
                                   prompt_label, ab_bucket)
                if is_stream:
                    return StreamingResponse(
                        _replay_as_stream(cached), media_type="text/event-stream", headers=hdrs)
                cached.setdefault("id", request_id)
                return JSONResponse(status_code=200, content=cached, headers=hdrs)

        overhead_of = lambda: int((time.perf_counter() - started) * 1000)  # noqa: E731

        # Ledger-before-call (Phase 9): persist a *pending* row carrying the
        # reserved worst-case estimate BEFORE any provider call, so spend is
        # never unknown even if this process dies mid-flight. The final
        # emit_trace upserts the same request_id to "settled" with actuals
        # (Memory upsert / Postgres ON CONFLICT). Skipped shapes never get
        # here: cache hits settle at 0 above; blocked/invalid/budget-denied
        # requests return before admission with settled rows only.
        await emit_pending(**trace_base(
            provider=None, model=None, cache_status=cache_status, status=0,
            error_code="pending", overhead_ms=overhead_of(),
            prompt_tokens=tokens_in, completion_tokens=0, total_tokens=tokens_in,
            ledger_status="pending", reserved_cost_micro_inr=int(est_micro)))

        # ---------------- streaming --------------------------------------
        if is_stream:
            pre_ms = overhead_of()
            try:
                first, agen, report = await executor.start_stream(
                    candidates, provider_body, chaos)
            except ClientError as ce:
                await safe_settle(request_id, team.id, 0, 0)
                emit_trace(**trace_base(status=ce.err.status or 400, error_code="upstream_error",
                                        cache_status=cache_status, overhead_ms=pre_ms,
                                        attempts=[{"provider": a.provider, "model": a.model,
                                                   "outcome": a.outcome, "status": a.status,
                                                   "ms": a.ms, "error": a.error}
                                                  for a in ce.report.attempts]))
                return error_response(ce.err.status or 400, "upstream_error", ce.err.message,
                                      "api_error")
            except AllProvidersFailed as af:
                await safe_settle(request_id, team.id, 0, 0)
                emit_trace(**trace_base(status=503, error_code="all_providers_failed",
                                        cache_status=cache_status, overhead_ms=pre_ms,
                                        attempts=[{"provider": a.provider, "model": a.model,
                                                   "outcome": a.outcome, "status": a.status,
                                                   "ms": a.ms, "error": a.error}
                                                  for a in af.report.attempts]))
                detail = "; ".join(f"{a.provider}:{a.outcome}" for a in af.report.attempts)
                return error_response(503, "all_providers_failed",
                                      f"all providers failed: {detail}", "upstream_error")
            hdrs = headers_for(request_id, team, report.served_provider.name,
                               report.served_model.id, team.policy, report.used_fallback,
                               report.attempt_count, 0, adm, pre_ms, cache_status,
                               prompt_label, ab_bucket)
            writer = _SseRestoreWriter(redactor, report.served_model.id, request_id) \
                if (redactor is not None and redactor.mapping) else None

            async def gen():
                buf = bytearray(first)
                status = 200
                try:
                    if writer is not None:
                        for out in writer.feed(bytes(first)):
                            yield out
                    else:
                        yield first
                    async for chunk in agen:
                        buf.extend(chunk)
                        if writer is not None:
                            for out in writer.feed(chunk):
                                yield out
                        else:
                            yield chunk
                except Exception as e:  # noqa: BLE001 - committed stream: terminal SSE error
                    status = 502
                    err = {"error": {"message": f"stream failed mid-flight: {e}",
                                     "type": "upstream_error", "code": "stream_failed"}}
                    yield f"data: {json.dumps(err)}\n\n".encode()
                    yield b"data: [DONE]\n\n"
                finally:
                    if writer is not None:
                        try:
                            for out in writer.flush():
                                yield out
                        except Exception:  # noqa: BLE001
                            pass
                    usage = _usage_from_stream(bytes(buf))
                    micro = cost_micro_inr(report.served_model, usage, settings.usd_inr)
                    toks = (usage or {}).get("total_tokens", 0) or \
                        ((usage or {}).get("prompt_tokens", 0) + (usage or {}).get("completion_tokens", 0))
                    try:
                        await limiter.settle(request_id, team.id, int(micro), int(toks))
                    except Exception as e:  # noqa: BLE001
                        log.warning("stream settle failed: %s", e)
                    emit_trace(**trace_base(
                        provider=report.served_provider.name, model=report.served_model.id,
                        fallback=report.used_fallback, cache_status=cache_status,
                        status=status, overhead_ms=pre_ms,
                        attempts=[{"provider": a.provider, "model": a.model,
                                   "outcome": a.outcome, "status": a.status,
                                   "ms": a.ms, "error": a.error} for a in report.attempts],
                        prompt_tokens=int((usage or {}).get("prompt_tokens") or 0),
                        completion_tokens=int((usage or {}).get("completion_tokens") or 0),
                        total_tokens=int(toks or 0), cost_micro_inr=int(micro)))

            return StreamingResponse(gen(), media_type="text/event-stream", headers=hdrs)

        # ---------------- non-streaming ----------------------------------
        pre_ms = overhead_of()
        try:
            resp, report = await executor.complete(candidates, provider_body, chaos)
        except ClientError as ce:
            await safe_settle(request_id, team.id, 0, 0)
            emit_trace(**trace_base(status=ce.err.status or 400, error_code="upstream_error",
                                    cache_status=cache_status, overhead_ms=pre_ms,
                                    attempts=[{"provider": a.provider, "model": a.model,
                                               "outcome": a.outcome, "status": a.status,
                                               "ms": a.ms, "error": a.error}
                                              for a in ce.report.attempts]))
            return error_response(ce.err.status or 400, "upstream_error", ce.err.message,
                                  "api_error")
        except AllProvidersFailed as af:
            await safe_settle(request_id, team.id, 0, 0)
            emit_trace(**trace_base(status=503, error_code="all_providers_failed",
                                    cache_status=cache_status, overhead_ms=pre_ms,
                                    attempts=[{"provider": a.provider, "model": a.model,
                                               "outcome": a.outcome, "status": a.status,
                                               "ms": a.ms, "error": a.error}
                                              for a in af.report.attempts]))
            detail = "; ".join(f"{a.provider}:{a.outcome}:{a.error or ''}" for a in af.report.attempts)
            return error_response(503, "all_providers_failed",
                                  f"all providers failed: {detail}", "upstream_error")

        all_attempts = list(report.attempts)
        served_provider, served_model = report.served_provider, report.served_model
        total_usage = _sum_usage(resp.get("usage") or {})
        finish_reason = None
        try:
            finish_reason = resp["choices"][0].get("finish_reason")
        except Exception:  # noqa: BLE001
            pass
        schema_ok = True

        # ---- JSON-schema validation + exactly one repair retry -------------
        if client_schema is not None:
            ok, verr = schema_validate(_content_of(resp), client_schema)
            if not ok:
                repair_body = copy.deepcopy(provider_body)
                repair_body["messages"] = list(provider_body["messages"]) + [
                    {"role": "assistant", "content": _content_of(resp)},
                    {"role": "user", "content":
                     "Your previous response did not match the required JSON schema.\n"
                     f"Validation error: {verr}\n"
                     f"Schema: {json.dumps(client_schema)}\n"
                     "Respond with ONLY valid JSON matching the schema — "
                     "no prose, no markdown fences."},
                ]
                try:
                    resp2, report2 = await executor.complete(candidates, repair_body, chaos)
                    all_attempts += list(report2.attempts)
                    served_provider, served_model = report2.served_provider, report2.served_model
                    total_usage = _sum_usage(resp.get("usage") or {}, resp2.get("usage") or {})
                    resp = resp2
                    try:
                        finish_reason = resp["choices"][0].get("finish_reason")
                    except Exception:  # noqa: BLE001
                        finish_reason = None
                    ok, verr = schema_validate(_content_of(resp), client_schema)
                except (AllProvidersFailed, ClientError) as e:
                    verr = f"repair attempt failed: {e}"
                    ok = False
            if not ok:
                schema_ok = False
                micro = cost_micro_inr(served_model, total_usage, settings.usd_inr)
                await safe_settle(request_id, team.id, int(micro), int(total_usage["total_tokens"]))
                emit_trace(**trace_base(
                    provider=served_provider.name, model=served_model.id,
                    fallback=report.used_fallback, cache_status=cache_status,
                    status=502, error_code="schema_validation_failed", overhead_ms=pre_ms,
                    attempts=[{"provider": a.provider, "model": a.model, "outcome": a.outcome,
                               "status": a.status, "ms": a.ms, "error": a.error}
                              for a in all_attempts],
                    prompt_tokens=total_usage["prompt_tokens"],
                    completion_tokens=total_usage["completion_tokens"],
                    total_tokens=total_usage["total_tokens"], cost_micro_inr=int(micro)))
                return error_response(502, "schema_validation_failed",
                                      f"response failed JSON schema validation after repair: {verr}",
                                      "api_error")

        micro = cost_micro_inr(served_model, total_usage, settings.usd_inr)

        # ---- cache store (redacted form; restore happens per-request) -----
        if skip is None and team.cache_enabled and finish_reason != "length" and schema_ok:
            to_store = copy.deepcopy(resp)
            to_store["_tomato_meta"] = {"provider": served_provider.name,
                                       "model": served_model.id}
            try:
                await cache.store(team.id, route_key, prompt_text, provider_body, to_store,
                                  ttl_s=team.cache_ttl_s,
                                  embed_timeout_s=settings.cache_embed_timeout_s)
            except Exception as e:  # noqa: BLE001 - cache must never fail a good response
                log.warning("cache store failed (non-fatal): %s", e)
        elif finish_reason == "length" and skip is None and team.cache_enabled:
            cache.note_bypass(team.id, "truncated")

        primary_content = _content_of(resp)   # pre-restore (placeholder) form
        if redactor is not None:
            redactor.restore_response(resp)

        # G3 shadow: fire-and-forget comparison on the candidate model.
        if team.shadow_model and not chaos and not provider_body.get("tools"):
            task = asyncio.create_task(_run_shadow(
                request_id, team, served_model.id, primary_content,
                int((time.perf_counter() - started) * 1000),
                copy.deepcopy(provider_body)))
            app.state.shadow_tasks.add(task)
            task.add_done_callback(app.state.shadow_tasks.discard)

        await safe_settle(request_id, team.id, int(micro), int(total_usage["total_tokens"]))
        emit_trace(**trace_base(
            provider=served_provider.name, model=served_model.id,
            fallback=report.used_fallback, cache_status=cache_status, status=200,
            overhead_ms=pre_ms,
            attempts=[{"provider": a.provider, "model": a.model, "outcome": a.outcome,
                       "status": a.status, "ms": a.ms, "error": a.error}
                      for a in all_attempts],
            prompt_tokens=total_usage["prompt_tokens"],
            completion_tokens=total_usage["completion_tokens"],
            total_tokens=total_usage["total_tokens"], cost_micro_inr=int(micro)))
        resp.setdefault("id", request_id)
        hdrs = headers_for(request_id, team, served_provider.name, served_model.id,
                           team.policy, report.used_fallback,
                           len(all_attempts), micro, adm, pre_ms, cache_status,
                           prompt_label, ab_bucket)
        return JSONResponse(status_code=200, content=resp, headers=hdrs)

    async def _replay_as_stream(cached: dict):
        """Synthesize an SSE stream from a cached non-stream response."""
        model = cached.get("model") or "cached"
        cid = cached.get("id") or "chatcmpl-cached"
        created = int(cached.get("created") or time.time())

        def chunk(delta, finish=None):
            obj = {"id": cid, "object": "chat.completion.chunk", "created": created,
                   "model": model,
                   "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}
            return f"data: {json.dumps(obj, ensure_ascii=False)}\n\n".encode()

        yield chunk({"role": "assistant", "content": ""})
        content = _content_of(cached)
        words = content.split(" ")
        piece = ""
        for w in words:
            piece = f"{piece} {w}".strip() if piece else w
            if len(piece) >= 24:
                yield chunk({"content": piece + " "})
                piece = ""
        if piece:
            yield chunk({"content": piece})
        yield chunk({}, finish="stop")
        if cached.get("usage"):
            obj = {"id": cid, "object": "chat.completion.chunk", "created": created,
                   "model": model, "choices": [], "usage": cached["usage"]}
            yield f"data: {json.dumps(obj, ensure_ascii=False)}\n\n".encode()
        yield b"data: [DONE]\n\n"

    return app


app = create_app()
