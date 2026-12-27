# Tomato AI Platform — Architecture

Internal OpenAI-compatible LLM gateway for Tomato's product teams: one
`POST /v1/chat/completions` surface over Groq / Gemini / OpenAI (+ mock),
with policy routing, circuit breakers, atomic budgets, guardrails,
semantic cache, versioned prompts, evals, durable tracing, shadow/A-B
experimentation, an MCP server, and a reference refund agent that only
talks to LLMs through this gateway.

## System view

```mermaid
flowchart LR
    Client["Product teams / eval scripts"] -->|Bearer tmt_ key| GW["Gateway (FastAPI, uvloop)<br/>tomato/main.py"]
    GW --> Limiter["Redis Lua limiter<br/>RPM + ₹/token budgets"]
    GW --> PG[("Postgres<br/>teams · traces · prompts · evals · shadow")]
    GW --> Redis[("Redis<br/>limits · trace stream · breaker snapshots")]
    GW --> Providers["Groq · Gemini · OpenAI · Anthropic · Mock"]
    GW -->|"XADD tomato:traces"| Redis
    Redis -->|"XREADGROUP batch"| GW
    UI["Admin UI /admin-ui<br/>+ /agent + /mcp"] --> GW
```

One image runs everything (`SERVICE_ROLE=all`, Dockerfile, uvloop +
httptools). The same image deploys unchanged on Render via
`render.yaml` (Neon Postgres + Upstash Redis); `docs/DEPLOY_RENDER.md`
has the step-by-step.

## Request hot path (in order)

1. **Auth** — Bearer key hashed (SHA-256 digest stored); team resolved
   from the Postgres-backed store with 1 s config polling, so admin
   changes (rotate/revoke/policy/budgets) land without a restart.
2. **Prompt resolution** — optional `"prompt": {id, version, variables}`;
   missing variable → 400, unknown prompt → 404. Rendered template
   becomes the system message; trace records `id@version`.
3. **PII redaction** (`tomato/pii.py`) — Aadhaar (Verhoeff checksum),
   PAN, cards (Luhn), UPI, IFSC, Indian phones, email, Devanagari
   digits → typed placeholders (`[[PHONE_1]]`). Invalid-checksum
   numbers pass through untouched. Restored in responses, split-chunk
   safe for streams.
4. **Blocked topics** — checked on the redacted text (substring + token
   containment, deliberately *not* embedding similarity, to avoid
   false-blocking unrelated requests).
5. **Schema sanity + routing** — `response_format` extracted;
   candidate providers ordered by team policy (`cheapest` / `fastest`
   Peak-EWMA TTFT / `best_quality`).
6. **Admission** — one Redis Lua script atomically reserves RPM slot,
   ₹ budget and token budget; settle reconciles actual usage after the
   call. No overshoot under concurrency.
7. **Semantic cache** (`tomato/cache.py`) — exact SHA-256 first, then
   FastEmbed cosine **and** exact entity-fingerprint equality
   (amounts bound to currency+scale: ₹500 ≠ ₹5,000 ≠ $500; negation
   words; IDs; script). Never cached/served: tools, temperature > 0,
   PII-bearing, chaos, truncated or schema-failed responses. Embeddings
   run off-loop with a hard timeout — a slow embedder degrades to
   exact-only, never delays the hot path. Cache hits settle ₹0.
8. **Execute** (`tomato/executor.py`) — retry once on transient errors,
   fall back across providers; chaos-flagged providers are skipped and
   chaos attempts never trip breakers or populate cache. Breakers
   (`tomato/breaker.py`): open after 5 consecutive failures or ≥50%
   over ≥10 calls in 30 s; single half-open probe; cooldown doubles
   30 s → 120 s cap. (Breaker *state* is per-process; snapshots are
   published to Redis every 10 s for cluster visibility.)
9. **Schema validate + one repair** — fences/prose tolerated; failure
   feeds the error back for one repair retry, then 502.
10. **Cache store (redacted form) → PII restore → settle → trace.**
    Every outcome (200/400/429/502/503) enqueues a trace: route,
    provider, attempts, tokens, ₹ micro-INR cost, latency, gateway
    overhead (provider time excluded), cache status, fallback, A/B
    bucket, prompt@version.

## Durability: traces

With `REDIS_URL` set, traces are `XADD`ed to the `tomato:traces` Redis
Stream (MAXLEN ~100k) and a consumer-group worker (`tomato/streamtraces.py`)
`XREADGROUP`s batches into Postgres, `XACK`ing only after a successful
write — unacked entries redeliver after a crash. `enqueue()` never
blocks a request; failures drop+count. Without Redis, a bounded
in-process queue with the same contract is used (dev/tests).

## Module map

| File | Responsibility |
|---|---|
| `tomato/main.py` | Pipeline, admin/control APIs, `/admin/console`, agent endpoints, MCP route, dashboard serving |
| `tomato/config.py` | All env settings (`Settings.from_env`) |
| `tomato/store.py` / `tomato/pgstore.py` | Team store (memory / Postgres + 1 s poll cache); traces, prompts, evals, shadow stores |
| `tomato/router.py` + `breaker.py` + `pricing.py` | Policy ordering, Peak-EWMA, breaker rules, micro-INR pricing |
| `tomato/limiter.py` | Redis Lua admission/settle (memory fallback) |
| `tomato/executor.py` | Provider attempts, retry, fallback |
| `tomato/pii.py` / `schemas.py` | Redaction/restore; JSON-schema validation + repair |
| `tomato/cache.py` | Exact + semantic cache with entity guard |
| `tomato/prompts.py` / `evals.py` | Immutable prompt versions + `production` label; gateway-true eval runner (accuracy/latency/cost per prompt×model, fallback off) |
| `tomato/shadow.py` | Background candidate re-runs, agreement + token-Jaccard similarity |
| `tomato/streamtraces.py` | Redis Streams trace transport + breaker snapshot publishing |
| `tomato/mcp.py` | MCP JSON-RPC: `top_spending_team`, `team_spend`, `error_rate`, `provider_health`, `cache_stats`, `recent_traces` |
| `tomato/agent.py` + `orders.py` | Refund agent: gateway-only LLM calls, guardrailed tools on mock orders, deterministic policy (₹5,000 agent limit → escalate), per-turn trace linking |
| `tomato/static/admin.html` | Single-file console (sidebar UI, charts, 7 s auto-refresh) |

## Experimentation

- **A/B routing** (per team `ab_model` + `ab_percent`): deterministic
  bucket from request-id hash; bucket B tries the candidate first;
  buckets never share cached answers (bucket in cache route key);
  traces carry `x-tomato-ab` and metrics group by bucket.
- **Shadow traffic** (per team `shadow_model`): non-streaming responses
  re-run in the background, compared by exact agreement + Jaccard
  similarity, stored in `shadow_comparisons`; never blocks or alters
  the client response.
- **MCP**: `POST /mcp` (admin token) + `scripts/mcp_stdio.py` shim for
  stdio clients — "which team spent the most yesterday?" is one tool call.

## Scaling notes (what breaks first at 10×)

- Breaker/EWMA state is per-process (snapshots published, not yet
  authoritative-shared) — move to Redis-authoritative state to scale
  the gateway horizontally.
- Semantic vectors live in-process (lost on restart) — pgvector
  persistence is the next step (schema already targets the pgvector
  image; Neon on Render supports it).
- Window metrics aggregate in memory over the trace store — at volume,
  switch to SQL aggregates with time-partitioned traces.
- In-process FastEmbed under high concurrency dominates overhead
  (measured: 464 ms p95 at 50-way concurrency vs <1 ms pure gateway
  path) — use the API embedder or a dedicated embedding service.
