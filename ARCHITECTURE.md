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
    subgraph Clients["Clients"]
        T["Product teams<br/>Bearer tmt_ key"]
        E["Eval scripts"]
    end
    subgraph GW["Gateway · FastAPI (uvloop) — tomato/main.py"]
        AUTH["Auth<br/>SHA-256 digest"]
        PR["Prompt resolve<br/>+ render"]
        PII["PII redact<br/>+ blocked topics"]
        ROUTE["Router + Breaker<br/>Peak-EWMA TTFT"]
        LIM["Admission<br/>Redis Lua reserve"]
        CACHE["Semantic cache<br/>cosine + entity guard"]
        EXEC["Executor<br/>retry + fallback"]
        SCH["Schema validate<br/>+ 1 repair"]
        AUTH --> PR --> PII --> ROUTE --> LIM --> CACHE --> EXEC --> SCH
    end
    subgraph Data["Data stores"]
        PG[("Postgres<br/>teams · traces · prompts<br/>evals · shadow")]
        RD[("Redis<br/>Lua limits · trace stream<br/>breaker snapshots")]
    end
    PROV["Groq · Gemini · OpenAI<br/>Anthropic · Mock"]
    CTRL["Control plane<br/>Admin UI · Agent · Evals · MCP"]
    T --> AUTH
    E --> AUTH
    EXEC --> PROV
    LIM --> RD
    CACHE --> PG
    CTRL --> GW
    SCH -->|"trace enqueue"| RD
    RD -->|"XREADGROUP → batch write"| PG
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
   exact-only, never delays the hot path. A burst guard caps concurrent
   embedding lookups (`TOMATO_CACHE_MAX_EMBED_INFLIGHT`, default 2): excess
   requests skip the semantic lookup instead of queueing behind the serial
   embedder (counted as `embed_skipped` in cache stats). Cache hits settle ₹0.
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

```mermaid
flowchart TD
    A["POST /v1/chat/completions"] --> B{"API key<br/>valid?"}
    B -- No --> E401["401 invalid_api_key"]
    B -- Yes --> C["Prompt resolve<br/>PII redact · blocked topics"]
    C --> D{"Blocked topic<br/>or bad schema?"}
    D -- Yes --> E400["400"]
    D -- No --> F["Route by team policy<br/>cheapest / fastest / quality"]
    F --> G{"Redis Lua admission<br/>RPM · ₹ budget · tokens"}
    G -- Reject --> E429["429 + Retry-After"]
    G -- Reserve --> H{"Cache hit?<br/>exact + entity guard"}
    H -- Yes --> R["Replay answer · settle ₹0"]
    H -- No --> I["Provider call<br/>breaker · retry · fallback"]
    I --> J{"Schema<br/>valid?"}
    J -- No --> K["1 repair retry"]
    K --> L{"Valid now?"}
    L -- No --> E502["502 schema_validation_failed"]
    L -- Yes --> M["Cache store (redacted)<br/>PII restore · settle"]
    J -- Yes --> M
    M --> N[("Trace → Redis Stream<br/>→ worker → Postgres")]
    R --> N
```

## Durability: traces

With `REDIS_URL` set, traces are `XADD`ed to the `tomato:traces` Redis
Stream (MAXLEN ~100k) and a consumer-group worker (`tomato/streamtraces.py`)
`XREADGROUP`s batches into Postgres, `XACK`ing only after a successful
write — unacked entries redeliver after a crash. `enqueue()` never
blocks a request; failures drop+count. Without Redis, a bounded
in-process queue with the same contract is used (dev/tests).

## Data model

**Postgres** (`tomato/pgstore.py`; identical in-memory stores are used when
`DATABASE_URL` is unset):

| Table | Key / identity | Contents |
|---|---|---|
| `teams` | `id` PK, `api_key_hash` UNIQUE (SHA-256 digest only — plaintext keys are never stored) | name, key prefix for display, rpm, budget (₹ + micro-INR), token budget, blocked topics, routing policy, cache threshold/TTL, shadow/A-B config, created_at |
| `traces` | `request_id` PK (makes stream redelivery idempotent; pending→settled upsert for the ledger) | ts, team, route/requested+served model/provider, attempts JSONB, prompt/completion tokens, cost micro-INR, latency + overhead ms, cache status, A/B bucket, fallback, status/error, prompt preview + `prompt_id@version`, `ledger_status` + `reserved_cost_micro_inr` (Phase 9) |
| `cache_entries` | (`team_id`, `route_key`, `exact_key`) PK | embedding as pgvector `vector(384)` (+ HNSW cosine index) or JSONB fallback, response JSONB, fingerprint, created_at + TTL (Phase 9) |
| `prompts` | (`id`, `version`) composite PK — versions are immutable | template, variable list, description, created_at |
| `prompt_labels` | `id` PK | the `production` pointer (label flip = promotion, no deploy) |
| `eval_datasets` | `name` PK | cases JSONB (input/messages/variables/expected) |
| `eval_runs` | `id` PK | dataset, prompt×model config, per-cell results (accuracy/latency/cost), summary, status, timestamps |
| `shadow_comparisons` | `id` BIGSERIAL PK | request/team, primary vs shadow model, agreement, Jaccard similarity, primary/shadow latency + cost, error |

**Redis** (`tomato/limiter.py`, `tomato/streamtraces.py`):

- `rl:{team_id}:{key_id}` — RPM sliding-window sorted set (Lua-maintained).
- `bud:{team_id}` — budget hash (`spent` / `reserved` / token counters), plus a
  reservations sorted set for expiring holds; reserve → settle is one Lua script.
- `tomato:traces` — Redis Stream (consumer group `tomato-trace-writers`,
  MAXLEN ~100k); acked only after the Postgres batch write succeeds.
- `tomato:breakers` — breaker snapshot hash with 30 s TTL, published every 10 s
  for cluster visibility in `/admin/console`; a 0.5 s sync loop also imports
  peer snapshots so trips propagate cluster-wide (Phase 9).
- `tomato:probe:{provider}` — half-open probe lease (`SET NX EX`, token-checked
  release): exactly one replica probes a recovering provider at a time (Phase 9).

**In-process:** breaker window counters and Peak-EWMA TTFT estimates stay
per-process (they only decide when a breaker trips). The decisions that must
be shared are authoritative: open/hard-disable states propagate via the
`tomato:breakers` snapshots (≤0.5 s sync loop) and exactly one replica may
hold a half-open probe (`tomato:probe:{provider}` lease, Phase 9). Semantic
cache entries persist to `cache_entries` when `DATABASE_URL` is set (and
`TOMATO_CACHE_PERSIST != off`), tagged with the producing embedder, and are
hydrated into memory at startup; the lookup hot path never touches
Postgres. The spend ledger rides the traces table: a pending row (on the
Redis-Streams pipeline: awaited XADD intent) precedes each provider call
and upserts to settled after it; a boot/rebuild sweep settles orphaned
pending rows at their reserved estimate.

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
| `tomato/cache.py` | Exact + semantic cache with entity guard + burst guard |
| `tomato/prompts.py` / `evals.py` | Immutable prompt versions + `production` label; gateway-true eval runner (accuracy/latency/cost per prompt×model, fallback off) |
| `tomato/shadow.py` | Background candidate re-runs, agreement + token-Jaccard similarity |
| `tomato/streamtraces.py` | Redis Streams trace transport + breaker snapshot publishing + probe-lease backend |
| `tomato/ledger.py` | Ledger-before-call summary + budget rebuild from the durable ledger (Phase 9) |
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

## Deployment

```mermaid
flowchart TB
    subgraph Render["Render · Singapore · free"]
        WEB["tomato-gateway<br/>Docker image · uvloop<br/>/ (UI) · /admin-ui · /agent · /mcp · /v1"]
    end
    subgraph Neon["Neon · free Postgres"]
        PG[("teams · traces · prompts<br/>evals · shadow_comparisons")]
    end
    subgraph Upstash["Upstash · free Redis"]
        RD[("Lua limits · tomato:traces stream<br/>tomato:breakers snapshots")]
    end
    DEV["Browser / curl / grader"] --> WEB
    WEB --> PG
    WEB --> RD
    WEB -.->|"HTTPS"| PROV["Groq · Gemini · OpenAI"]
```

Local development is the same image via `docker compose up --build`
(app + pgvector Postgres + Redis). See `docs/DEPLOY_RENDER.md`.

## Trade-offs

- **Atomic Lua admission vs a Redis pipeline** — budgets are a correctness
  contract, so RPM/₹/token reserve+settle is a single Lua script (no overshoot
  under concurrency). Cost: slightly more complex failure handling than a
  best-effort pipeline that admits small overshoot.
- **Entity-guarded semantic cache vs pure cosine similarity** — a hit needs
  cosine ≥ threshold *and* exact entity-fingerprint equality (amount bound to
  currency+scale, negation, IDs, script). We accept a lower hit rate so a
  paraphrase can never serve an answer about a different amount or a negated
  request.
- **Substring blocked topics vs embedding matching** — deterministic matching
  is auditable and cannot false-block unrelated requests near a topic.
  Cost: misses obfuscated/paraphrased wording (accepted, documented).
- **Redis Streams tracing, ack-after-write vs in-process queue** — at-least-once
  delivery with `request_id` PK idempotency survives crashes; cost is an extra
  hop before traces are queryable. Without Redis the in-process queue keeps the
  same never-block contract for dev/tests.
- **Per-process windows + Redis-authoritative decisions (Phase 9)** — window
  counters stay local (fast, no hot-path Redis), but open/hard-disable state
  and the single half-open probe are cluster-authoritative: a trip on one
  replica stops traffic everywhere within 0.5 s, and recovery probes happen
  exactly once across the fleet instead of once per replica.
- **Burst guard (cap concurrent embeds, skip the rest) vs unbounded queue** —
  bounding beats queueing: a skipped semantic lookup costs one provider call,
  a queued one costs the 50 ms overhead budget *and* the provider call.
  Cost: some cacheable requests miss during bursts (visible via
  `embed_skipped`).
- **In-process FastEmbed + persisted vectors (Phase 9)** — vectors are
  written through to pgvector (`vector(384)` + HNSW, JSONB fallback) and
  hydrated into the in-memory index at startup, so restarts keep the cache
  while lookups stay in-process fast. Measured cost of local FastEmbed is
  CPU contention at 50-way concurrency (464 ms p95 vs <1 ms pure gateway
  path); production path: API embedder or dedicated service.
- **One image, `SERVICE_ROLE=all` vs split gateway/worker/control services** —
  one-command demo and one deployable for a hackathon; the split-service split
  points (stream consumer, prompt/eval stores) are already isolated if scale
  demands it.
- **Eval hooks gated off in public deploys** — `POST /api/eval/team` and chaos
  are enabled only with `ENABLE_EVAL_HOOKS=true` (local/dev + graders locally);
  the public demo creates teams via the authenticated admin API instead, so
  anonymous internet users cannot mint keys or poison shared breaker/cache
  state. Chaos attempts never trip breakers or populate cache either way.
- **Mock-first providers** — the mock provider makes every gate deterministic
  and free to test; real providers (Groq/Gemini/OpenAI-compatible) slot in
  behind the same executor with no pipeline changes.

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
  path) — mitigated by the burst guard (Phase 8: at most 2 concurrent
  embedding lookups, the rest skip); for sustained volume use the API
  embedder or a dedicated embedding service.
