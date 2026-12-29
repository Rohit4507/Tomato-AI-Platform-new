"""Runtime settings from environment. In-memory friendly defaults:
with no env at all the gateway runs (mock provider, memory limiter,
memory traces). Set keys/URLs to light up real integrations."""
import os
from dataclasses import dataclass


def _bool(name: str, default: bool = False) -> bool:
    v = os.getenv(name)
    if v is None:
        return default
    return v.strip().lower() in ("1", "true", "yes", "on")


def _float(name: str, default: float) -> float:
    v = os.getenv(name)
    try:
        return float(v) if v is not None else default
    except ValueError:
        return default


@dataclass
class Settings:
    service_role: str = "all"
    eval_hooks_enabled: bool = False
    admin_token: str = "dev-admin-token"
    # Read-only "judge/viewer" token for public demos: GET /admin/* and the
    # read-only MCP tools accept it; every mutation still needs admin_token.
    # Disabled (None) unless JUDGE_TOKEN/VIEWER_TOKEN is set — never invent
    # a default credential for a real deployment.
    viewer_token: str | None = None
    mock_enabled: bool = True
    groq_api_key: str | None = None
    gemini_api_key: str | None = None
    openai_api_key: str | None = None
    anthropic_api_key: str | None = None
    usd_inr: float = 85.0
    redis_url: str | None = None
    limiter_backend: str = "redis"   # redis when redis_url set, else memory
    database_url: str | None = None  # Postgres for teams + traces (Phase 3)
    request_deadline_s: float = 60.0
    attempt_timeout_s: float = 60.0
    nonlast_attempt_timeout_s: float = 25.0  # cap when another candidate can still answer
    first_chunk_timeout_s: float = 20.0
    # guardrails + cache (Phase 3)
    pii_enabled: bool = True
    cache_default_ttl_s: float = 3600.0
    cache_default_threshold: float = 0.92
    cache_embed_timeout_s: float = 2.0
    # Burst guard (idea adopted from competitor gateways, rewritten here):
    # at most this many embedding lookups run at once; excess requests skip
    # the semantic lookup (exact cache still applies) instead of queueing
    # behind a serial embedder and blowing the overhead budget.
    cache_max_embed_inflight: int = 2
    # Semantic-cache PG persistence (Phase 9.1): "pg" (default, active when
    # DATABASE_URL is set) or "off" — memory-only cache, previous behaviour.
    cache_persist: str = "pg"
    embedder: str = "fastembed"      # fastembed | hash | api
    embedding_model: str = "sentence-transformers/all-MiniLM-L6-v2"
    # traces + config polling (Phase 3)
    trace_queue_size: int = 10_000
    config_poll_s: float = 1.0
    # control plane + evals (Phase 4)
    eval_concurrency: int = 5
    seed_defaults: bool = True     # seed refund prompt v1/v2 + smoke dataset when empty
    # reference refund agent (Phase 5)
    agent_gateway_url: str | None = None   # set to call gateway over real HTTP; default in-process ASGI
    agent_max_turns: int = 6
    # shadow traffic (Phase 6 G3)
    shadow_timeout_s: float = 10.0

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            service_role=os.getenv("SERVICE_ROLE", "all"),
            # Brief: hooks enabled by an env flag on the deployment. Accept both names.
            eval_hooks_enabled=_bool("ENABLE_EVAL_HOOKS", False) or _bool("TOMATO_EVAL_HOOKS", False),
            admin_token=os.getenv("ADMIN_TOKEN") or os.getenv("TOMATO_ADMIN_TOKEN", "dev-admin-token"),
            viewer_token=(os.getenv("JUDGE_TOKEN") or os.getenv("VIEWER_TOKEN")
                          or os.getenv("TOMATO_VIEWER_TOKEN") or None),
            mock_enabled=_bool("TOMATO_MOCK_PROVIDER", True) or _bool("TOMATO_MOCK_ONLY", False),
            groq_api_key=os.getenv("GROQ_API_KEY") or None,
            gemini_api_key=os.getenv("GEMINI_API_KEY") or None,
            openai_api_key=os.getenv("OPENAI_API_KEY") or None,
            anthropic_api_key=os.getenv("ANTHROPIC_API_KEY") or None,
            usd_inr=_float("TOMATO_USD_INR", 85.0),
            redis_url=os.getenv("REDIS_URL") or None,
            limiter_backend=os.getenv("TOMATO_LIMITER_BACKEND", "redis"),
            database_url=os.getenv("DATABASE_URL") or os.getenv("TOMATO_DATABASE_URL") or None,
            request_deadline_s=_float("TOMATO_REQUEST_DEADLINE_S", 60.0),
            attempt_timeout_s=_float("TOMATO_ATTEMPT_TIMEOUT_S", 60.0),
            nonlast_attempt_timeout_s=_float("TOMATO_NONLAST_ATTEMPT_TIMEOUT_S", 25.0),
            first_chunk_timeout_s=_float("TOMATO_FIRST_CHUNK_TIMEOUT_S", 20.0),
            pii_enabled=_bool("TOMATO_PII_ENABLED", True),
            cache_default_ttl_s=_float("TOMATO_CACHE_TTL_S", 3600.0),
            cache_default_threshold=_float("TOMATO_CACHE_THRESHOLD", 0.92),
            cache_embed_timeout_s=_float("TOMATO_CACHE_EMBED_TIMEOUT_S", 2.0),
            cache_max_embed_inflight=max(1, int(_float("TOMATO_CACHE_MAX_EMBED_INFLIGHT", 2))),
            cache_persist=(os.getenv("TOMATO_CACHE_PERSIST") or "pg").strip().lower(),
            embedder=os.getenv("TOMATO_EMBEDDER", "fastembed"),
            embedding_model=os.getenv("TOMATO_EMBEDDING_MODEL",
                                      "sentence-transformers/all-MiniLM-L6-v2"),
            trace_queue_size=int(_float("TOMATO_TRACE_QUEUE_SIZE", 10_000)),
            config_poll_s=_float("TOMATO_CONFIG_POLL_S", 1.0),
            eval_concurrency=int(_float("TOMATO_EVAL_CONCURRENCY", 5)),
            seed_defaults=_bool("TOMATO_SEED_DEFAULTS", True),
            agent_gateway_url=os.getenv("TOMATO_GATEWAY_URL") or None,
            agent_max_turns=int(_float("TOMATO_AGENT_MAX_TURNS", 6)),
            shadow_timeout_s=_float("TOMATO_SHADOW_TIMEOUT_S", 10.0),
        )
