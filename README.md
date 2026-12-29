# Tomato AI Platform

Internal OpenAI-compatible LLM gateway for Tomato's 40 product teams: routing, fallback,
budgets, semantic cache, guardrails, prompt registry, evals and async tracing — proven by a
refund-resolution agent that only talks to LLMs through this gateway.

**Plan:** [docs/IMPLEMENTATION_PLAN.md](docs/IMPLEMENTATION_PLAN.md) — phases, files, acceptance gates.
**Status:** Phases 1–9 implemented (gateway core, routing/resilience, guardrails/cache/
persistence, control plane/prompts/evals, refund agent, dashboard/shadow/A-B/MCP/load test,
Redis-Streams durability + Render/Vercel deployment, judge mode + cache burst guard,
pgvector cache persistence + Redis-authoritative breakers + ledger-before-call budgets).
112 tests (`pytest -q`; CI runs the full suite against a real pgvector Postgres on every push).
**Architecture:** [ARCHITECTURE.md](ARCHITECTURE.md) — diagrams, data model, trade-offs.

## Live demo & test logins (works in incognito, no signup)

- **Full live deployment (Render):** https://tomato-gateway-ym9w.onrender.com —
  `GET /health` shows `providers: ["groq","gemini","openai","mock"]`, `RedisLimiter`,
  `PostgresTeamStore`, FastEmbed. (Free tier may take ~1 min on the first request after idle.)
- **Demo team key for the Render deployment:**
  `tmt_Y0FJ1G4_el6NOCb1plExyZgsfnXuRlGF` — intentional public test login with a hard budget cap
  (created as team `grader-demo`, RPM 30, budget ₹25, so abuse self-limits via the Lua
  budget gate). Use it directly, e.g.:

  ```bash
  KEY=tmt_Y0FJ1G4_el6NOCb1plExyZgsfnXuRlGF
  curl -s https://tomato-gateway-ym9w.onrender.com/v1/chat/completions \
    -H "Authorization: Bearer $KEY" -H 'content-type: application/json' \
    -d '{"model":"auto","messages":[{"role":"user","content":"hello"}]}'
  curl -s https://tomato-gateway-ym9w.onrender.com/v1/usage -H "Authorization: Bearer $KEY"
  ```

- **Dashboard:** open `/` or `/admin-ui` on either deployment. On Render the admin token
  is a generated secret and is deliberately **not** published (real provider keys are
  attached — anyone with it could mint unlimited-budget teams). The dashboard UI itself
  loads publicly; authenticated data needs the admin token — **or the read-only judge
  token**: paste `judge-demo-ro` in the dashboard token dialog to browse teams, traces,
  metrics and prompts (and use MCP) without any mutation rights (writes return
  `403 read_only_token`). Enabled by `JUDGE_TOKEN` (Render blueprint sets `judge-demo-ro`
  for the public demo; local `docker compose` defaults to it; plain `uvicorn` dev:
  `JUDGE_TOKEN=judge-demo-ro`). `GET /health` shows `viewer_enabled`.
- **Refund agent demo:** `POST /agent/conversations` with the demo team key:
  `TMT-1001` → `refund_issued`, `TMT-1002` → `escalated` (> ₹5,000), `TMT-1003` → `rejected`.
- **Mock-only dashboard demo (Vercel):** https://tomato-ai-platform-new.vercel.app —
  there the demo admin token `dev-admin-token` works (safe: mock provider only, no real
  keys), and you can create your own team in the UI (**Teams → New team**, RPM 60,
  budget ₹100) and copy the `tmt_…` key shown once:

  ```bash
  KEY=$(curl -s -X POST https://tomato-ai-platform-new.vercel.app/admin/teams \
    -H "Authorization: Bearer dev-admin-token" -H 'content-type: application/json' \
    -d '{"name":"grader-demo","rpm":60,"budget_inr":100}' | jq -r .api_key)
  ```

  Local shortcut: with `ENABLE_EVAL_HOOKS=true` (dev only, **off** on both public demos),
  `POST /api/eval/team` creates a team in one call.

## Quick start (mock provider — no keys needed)

```bash
pip install -r requirements-dev.txt
ENABLE_EVAL_HOOKS=true uvicorn tomato.main:app --host 0.0.0.0 --port 8080
pytest -q
```

```bash
KEY=$(curl -s -X POST localhost:8080/api/eval/team -H 'content-type: application/json' \
  -d '{"rpm":60,"budget_inr":100,"blocked_topics":["crypto"]}' | jq -r .api_key)

# non-streaming, model auto -> team policy
curl -s localhost:8080/v1/chat/completions -H "Authorization: Bearer $KEY" \
  -H 'content-type: application/json' \
  -d '{"model":"auto","messages":[{"role":"user","content":"hello"}]}'

# streaming SSE
curl -N localhost:8080/v1/chat/completions -H "Authorization: Bearer $KEY" \
  -d '{"model":"auto","stream":true,"stream_options":{"include_usage":true},
       "messages":[{"role":"user","content":"hello"}]}'

# chaos: mock fails for this request only (add a real key to see cross-provider fallback)
curl -s localhost:8080/v1/chat/completions -H "Authorization: Bearer $KEY" \
  -H 'X-Tomato-Chaos: fail-provider=mock' \
  -d '{"model":"auto","messages":[{"role":"user","content":"hello"}]}'
# -> 503 all_providers_failed (only provider is mock in this demo)
```

With `GROQ_API_KEY` / `GEMINI_API_KEY` / `OPENAI_API_KEY` set, real providers join routing
and `GET /api/eval/providers` lists exactly what the chaos header accepts.

## Phase 3: guardrails, cache, persistence

**PII redaction (before provider, traces and logs)** — `tomato/pii.py`
Aadhaar (Verhoeff checksum), PAN, cards (Luhn), UPI, IFSC, Indian mobiles (+91/trunk-0/spaced),
email, Devanagari-digit numbers. Values become typed placeholders (`[[PHONE_1]]`) for the
provider and are restored in non-streaming **and** streaming responses (split-chunk safe).
Invalid-checksum numbers (order ids, mistyped cards) pass through untouched.

**JSON-schema guardrail (M5)** — `tomato/schemas.py`
`response_format` json_schema is validated; fences/prose are tolerated. One automatic repair
retry (error fed back to the model), then `502 schema_validation_failed`. Malformed client
schemas are rejected `400` before any provider call. Streaming is not schema-checked
(cannot repair a committed stream — documented).

**Semantic cache (M4)** — `tomato/cache.py`
Exact SHA-256 then embedding recall (local FastEmbed MiniLM by default; hashed n-gram or
OpenAI-compatible API embedder selectable). A hit requires cosine ≥ team threshold **and**
exact entity-fingerprint match (amounts bound to currency+scale: ₹500 ≠ ₹5000 ≠ $500,
negation words, ids, script) — paraphrases hit, wrong-amount/negated prompts never do.
Never cached/served: tools, temperature > 0, PII-bearing or chaos requests, truncated or
schema-failed responses. Per-team namespaces, per-team threshold/TTL, hit settles ₹0.
Cache hits replay correctly for streaming clients. Embeddings run off-loop with a hard
timeout (2s) — a slow embedder degrades to exact-only, never delays the hot path.

**Traces + Postgres (M7 foundation)** — `tomato/traces.py`, `tomato/pgstore.py`
Every request (200/400/429/502/503) enqueues a trace (route, provider, attempts, tokens,
₹, latency, overhead, cache status, fallback) onto a bounded queue — `put_nowait`, drop+
count when full, never blocks a request. A worker batches into memory or Postgres.
With `DATABASE_URL` set, teams also live in Postgres and the gateway polls them every
`TOMATO_CONFIG_POLL_S` (default 1s): control-plane changes land without a deploy.
Without it, everything runs in-memory (dev/tests). `GET /api/status` shows store backend,
cache stats and trace pipeline health.

## Phase 4: control plane, prompts, evals

**Admin API** (`Authorization: Bearer $ADMIN_TOKEN`, default `dev-admin-token` — change it)
- Teams: `POST /admin/teams` (returns the key once), `GET /admin/teams[/{id}]`,
  `PATCH /admin/teams/{id}` (rpm/budgets/blocked_topics/policy/cache_*; `budget_inr: null` clears),
  `POST /admin/teams/{id}/keys` (rotate — old key dies instantly), `POST .../revoke`.
  With Postgres these land via the 1s config poll on every replica; in-memory mode is instant.

**Prompt registry (M6)** — `tomato/prompts.py`
Immutable versions with `{{variable}}` templates; a `production` label points at one version.
Requests opt in per-call: `"prompt": {"id": "refund-triage", "version": 2, "variables": {...}}`
(version optional → production label). Rendered template becomes the system message;
response carries `x-tomato-prompt: refund-triage@2` and the trace records id+version.
Missing variables → `400 prompt_variables_missing`; unknown prompt → `404`.
Promotion is a label flip — next request uses the new version, no deploy, no restart.
Seeded on first boot (when empty): `refund-triage` v1 (production) + v2 (escalation/timeline rules).

**Eval runner (M6)** — `tomato/evals.py`
`POST /admin/eval-datasets` {name, cases:[{id, input|messages, variables, expected}]}.
`POST /admin/eval-runs` {dataset, prompts:["refund-triage@1","refund-triage@2"],
models:["mock-1","cap-1"], sync?:true} runs every case × prompt × model through the executor
(single candidate per cell, no fallback) in the background and reports per prompt×model:
accuracy (contains/equals/regex/json_schema scorers), avg+p95 latency, cost. Poll
`GET /admin/eval-runs/{id}` for status/results. Seeded dataset: `refund-smoke`.

## Phase 5: reference refund agent (M8)

`POST /agent/conversations` (team Bearer key) `{message, chaos?}` → runs the agent and returns
`{conversation_id, outcome, reply, order, trace_request_ids, turns}`. Outcomes:
`refund_issued` | `escalated` | `rejected` | `needs_more_info` | `failed`.

- The agent only talks to LLMs through this gateway (`tomato/agent.py`): in-process ASGI by
  default, real HTTP when `TOMATO_GATEWAY_URL` is set. It runs on the seeded `refund-triage`
  prompt (production label) with tools `lookup_order`, `issue_refund`, `escalate_to_human`.
- Tools execute on a mock orders DB (`tomato/orders.py`, seeded TMT-1001..1004) behind
  deterministic guardrails: refunds refuse ineligible orders and amounts over the ₹5,000
  agent limit (→ escalate). Policy layer: not found → reject, ineligible → reject,
  > ₹5,000 → escalate, else refund. Works with the mock LLM (policy executes the terminal
  action) and with real LLMs (they can call the tools themselves; guardrails still apply).
- Every gateway turn's `x-tomato-request-id` is returned in `trace_request_ids`, so a whole
  conversation links to its traces (try chaos: `{"chaos":"fail-provider=mock"}` — with a
  second provider the gateway falls back mid-conversation; with only mock it fails cleanly
  and leaves the order untouched).
- `GET /agent/conversations/{id}`, `GET /agent/orders[/{order_id}]` for inspection.

Demo:
```bash
KEY=$(curl -s -X POST localhost:8080/api/eval/team -H 'content-type: application/json' -d '{"rpm":600}' | jq -r .api_key)
curl -s -X POST localhost:8080/agent/conversations -H "Authorization: Bearer $KEY" \
  -d '{"message":"I want a refund for order TMT-1001, it arrived broken"}'   # refund_issued
curl -s -X POST localhost:8080/agent/conversations -H "Authorization: Bearer $KEY" \
  -d '{"message":"Please refund order TMT-1002"}'                            # escalated (>₹5,000)
curl -s -X POST localhost:8080/agent/conversations -H "Authorization: Bearer $KEY" \
  -d '{"message":"Refund my order TMT-1003"}'                                # rejected (non-refundable)
```

## Phase 6: observability, shadow/A-B, MCP, admin UI

- **Metrics + traces API** (admin token): `GET /admin/metrics/overview?window_s=86400` →
  requests, error rate, latency/overhead percentiles (p50/p95/p99/avg), total spend/tokens,
  fallbacks, cache hit rate, and `by_team` / `by_provider` / `by_ab_bucket` groups.
  `GET /admin/traces?team_id=&status=&provider=&request_id=&limit=` and
  `GET /admin/traces/{request_id}` serve the trace store (memory or Postgres, same shape).
- **Shadow traffic (per team, `shadow_model`)**: chat responses are re-run in the background
  against a candidate model (`asyncio` task, `TOMATO_SHADOW_TIMEOUT_S`), compared by exact
  agreement + token-Jaccard similarity, and stored (`shadow_comparisons` table / memory).
  `GET /admin/shadow` → per-pair agreement rate, avg similarity, shadow cost/latency. Shadow
  never blocks or alters the client response; streaming/tool-call requests are excluded in v1.
- **A/B routing (per team, `ab_model` + `ab_percent`)**: deterministic bucket per request
  (hash of request id); bucket B tries the experiment model first, buckets never share cached
  answers (route key includes the bucket), and traces/headers carry `x-tomato-ab: A|B`.
  Set via `PATCH /admin/teams/{id}` (or eval-team create).
- **MCP server** (`POST /mcp`, admin token): JSON-RPC subset — `initialize`, `ping`,
  `tools/list`, `tools/call` with read-only aggregate tools: `top_spending_team` (windows:
  `today|yesterday|7d|24h`), `team_spend`, `error_rate`, `provider_health`, `cache_stats`,
  `recent_traces`. `scripts/mcp_stdio.py` bridges stdio MCP clients (Claude Desktop etc.).
- **Admin UI**: `GET /admin-ui` — single-file dashboard (overview cards + spend bars, trace
  explorer with detail modal, team management, prompt versions/promote, eval runner, agent
  tester). Paste the admin token once; it is kept in localStorage.
- **Load test (G2)** — `python3 scripts/loadtest.py --concurrency 50` (50 concurrent streams,
  gateway phase = cache-bypass `temperature=0.7`, then cache-eligible misses). Recorded run
  (mock provider, in-process FastEmbed, this sandbox):

  | phase | overhead p50 | overhead p95 | TTFT p95 | errors |
  |---|---|---|---|---|
  | A cache-bypass | 0 ms | 0 ms | 112 ms | 0 |
  | B cache-eligible miss | 233 ms | 464 ms | 581 ms | 0 |

  Gate (then: phase A only): **PASS**. Honest reading: the pure gateway path
  (auth→route→admission→executor) is sub-millisecond; phase B's cost was the in-process
  embedding lookup under 50-way CPU contention. **Phase 8 fix:** a burst guard caps
  concurrent embedding lookups (`TOMATO_CACHE_MAX_EMBED_INFLIGHT`, default 2) — excess
  requests skip the semantic lookup (exact hits unaffected) instead of queueing, counted
  as `cache.embed_skipped` in `/v1/usage`. The load-test gate now requires **both** phases
  p95 < 50 ms. Re-run with the hash embedder, 50 streams: A p95 0 ms, **B p95 3 ms**,
  0 errors (hash embedder is lexical/dev-only; re-run against a FastEmbed deployment to
  refresh the production numbers — the guard bounds the queue either way).

Demo:
```bash
curl -s -H "Authorization: Bearer $ADMIN_TOKEN" "localhost:8080/admin/metrics/overview?window_s=0" | jq .
curl -s -X POST localhost:8080/mcp -H "Authorization: Bearer $ADMIN_TOKEN" \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"top_spending_team","arguments":{"window":"24h"}}}'
open localhost:8080/admin-ui
```

## Phase 7: Render deployment + durability upgrades

Adopted from the split-service reference deployment (pujari-shivaraj/gateway):

- **Redis Streams trace pipeline** — with `REDIS_URL` set, traces are XADD'ed to a
  Redis Stream (`tomato:traces`, MAXLEN ~100k) and a consumer-group worker batches
  them into Postgres, acking only after a successful write. Unacked entries
  redeliver after a crash instead of dying with an in-process queue. Without
  `REDIS_URL` the bounded in-process queue is used (dev/tests unchanged).
- **Breaker snapshots published to Redis** every 10 s (`tomato:breakers`, 30 s TTL);
  `/admin/console` surfaces them as `breakers_shared` and the Providers page shows
  cluster state next to the local one.
- **uvloop + httptools** in the Docker image CMD (C event loop / HTTP parser).
- **Render blueprint** (`render.yaml`): one free Docker web service, health check
  `/health`, secrets via dashboard (`DATABASE_URL` Neon, `REDIS_URL` Upstash,
  provider keys, generated `ADMIN_TOKEN`, public read-only `JUDGE_TOKEN`).
  Step-by-step: `docs/DEPLOY_RENDER.md`.

## Phase 8: judge mode, burst guard, spoken PII, calibration (competitor ideas, rewritten)

Ideas adapted from the other Tomato gateways in this hackathon cohort —
concepts and patterns studied, all code rewritten here (those repos are
unlicensed; no code copied):

- **Read-only judge token** (`JUDGE_TOKEN` env): `GET /admin/*` + `POST /mcp`
  accept it, every mutation returns `403 read_only_token`. Disabled unless set.
- **Semantic-cache burst guard**: at most `TOMATO_CACHE_MAX_EMBED_INFLIGHT`
  (default 2) embedding lookups run at once; the rest skip semantic lookup
  (exact cache still serves). Fixes the 50-way FastEmbed queue measured in
  Phase 6; `embed_skipped` is exposed in cache stats.
- **Spoken-digit PII**: phone numbers spelled as Hindi/Hinglish/English/
  Devanagari number *words* ("nau aath saat…", "nine eight seven…", incl.
  "double seven") and spoken emails ("rahul dot kumar at gmail dot com") are
  redacted; only full valid 10-digit mobile sequences qualify.
- **Cost-per-correct** in eval summaries (`cost_per_correct_micro_inr`):
  total spend ÷ correct answers per prompt×model — the honest "which model
  is cheaper for this prompt" number.
- **`scripts/calibrate_cache.py`**: paraphrase vs near-miss pairs scored under
  similarity-only vs entity-guarded policies. Hash-embedder run (threshold
  0.60): similarity-only would wrongly hit 8 near-misses; entity-guarded: **0**.
- **`scripts/seed_demo.py`**: one command seeds a judge demo team, chat/agent
  traces (miss → exact hit), and a sync eval run into any running instance.
- **CI** (`.github/workflows/ci.yml`): py3.12, byte-compile + `pytest -q`.
- Fixed a shutdown hang in the Redis-Streams consumer `stop()` (cancelling a
  blocked XREADGROUP can wait forever with modern redis-py/fakeredis):
  poll-boundary exit + grace wait.

## Phase 9: authoritative shared state (ideas adapted from competitor gateways, rewritten)

- **pgvector-persisted semantic cache** (`tomato/pgstore.py`
  `PostgresCachePersistence`): exact key + response JSON + embedding in a
  `vector(384)` column with an HNSW cosine index (JSONB fallback for other
  dimensions/servers). Write-through on store; hydrated into the in-memory
  index at startup — cached answers now survive restarts.
- **Redis-authoritative breakers**: open/hard-disable decisions and the
  single half-open probe are cluster decisions — trips propagate between
  replicas in ≤0.5 s (`tomato:probe:{provider}` SET NX EX lease; snapshot
  sync loop), while per-replica window counters stay local. No Redis → the
  original per-process semantics, unchanged.
- **Ledger-before-call budgets** (`tomato/ledger.py`): every provider-bound
  request first persists a *pending* trace row carrying the reserved
  worst-case estimate, then upserts the same `request_id` to *settled* with
  actuals. A crash mid-call leaves known reserved spend — never unknown
  spend. `GET /admin/ledger` shows settled + pending per team;
  `POST /admin/ledger/rebuild` (and boot) re-seeds budget counters from the
  ledger after a Redis flush — never overwriting live counters. On the
  Redis-Streams pipeline the pending intent is XADD-**awaited** (durable
  before the provider call, 0.5 s timeout → queue fallback); at boot and
  on rebuild, orphaned pending rows older than 120 s are swept to
  *settled at the reserved estimate* (`orphaned_swept` in the rebuild
  report, ledger totals on `/api/status`). Cache entries record their
  embedder: exact hits are embedder-independent, semantic reuse is
  same-embedder only. `TOMATO_CACHE_PERSIST=off` disables PG persistence.
- **CI now runs against real Postgres** (pgvector service): the Phase 3/4/6
  stores and the Phase 9 ledger/pgvector tests execute instead of skipping.

## Feature status

| Area | Status |
|---|---|
| OpenAI-compatible `POST /v1/chat/completions` (streaming SSE, tools), `GET /v1/models`, `GET /v1/usage` | ✅ Implemented |
| Routing policies (cheapest / fastest Peak-EWMA / best-quality), fallback, `X-Tomato-Chaos` | ✅ Implemented |
| Circuit breakers, one retry, provider fallback | ✅ Implemented (Redis-authoritative open/probe decisions; local windows — Phase 9) |
| Atomic budgets: RPM + ₹ + token budget (Redis Lua reserve/settle) | ✅ Implemented |
| PII redaction/restore (Aadhaar Verhoeff, PAN, Luhn, UPI, IFSC, phones, Devanagari digits + spoken Hindi/English digit words, spoken email) | ✅ Implemented |
| Blocked topics + JSON-schema validation with one repair retry | ✅ Implemented |
| Semantic cache with entity guard (exact + cosine) + burst guard (`embed_skipped`) | ✅ Implemented (pgvector-persisted, hydrated at startup — Phase 9) |
| Postgres persistence (teams, traces, prompts, evals, shadow) + in-memory fallback | ✅ Implemented |
| Durable tracing: Redis Streams consumer group, ack-after-write | ✅ Implemented |
| Prompt registry (immutable versions, production label, flip-to-promote) | ✅ Implemented |
| Eval runner (accuracy/latency/cost + cost-per-correct per prompt × model) | ✅ Implemented |
| Admin control plane: teams CRUD, key rotate/revoke, dashboard (`/admin-ui`, `/admin/console`) | ✅ Implemented |
| Metrics/traces APIs, shadow traffic, A/B routing | ✅ Implemented |
| MCP server (`POST /mcp`, 6 read-only tools) + stdio shim | ✅ Implemented |
| Reference refund agent (`lookup_order` / `issue_refund` / `escalate_to_human`, ₹5,000 policy) | ✅ Implemented |
| Load test (`scripts/loadtest.py`, 50-way, both-phases gate) + 112 pytest tests + CI (real pgvector Postgres) | ✅ Implemented |
| Read-only judge token (`JUDGE_TOKEN`): dashboard/MCP browsing, mutations 403 | ✅ Implemented (Phase 8) |
| Cache calibration (`scripts/calibrate_cache.py`) + demo seeder (`scripts/seed_demo.py`) | ✅ Implemented (Phase 8) |
| Deployment: Docker Compose, Render blueprint (`render.yaml`), live Vercel demo | ✅ Implemented |
| Multi-replica shared breaker state (authoritative) | ✅ Implemented (Phase 9: ≤0.5 s trip propagation + single shared probe lease) |
| pgvector-persisted semantic vectors | ✅ Implemented (Phase 9: `cache_entries` table, write-through + startup hydration) |
| Ledger-before-call spend records + budget rebuild from ledger | ✅ Implemented (Phase 9: `/admin/ledger`, `/admin/ledger/rebuild`) |

Known limitations are listed under "Honest limitations" below and in ARCHITECTURE.md.

## Contract

| Endpoint | Behaviour |
|---|---|
| `POST /v1/chat/completions` | OpenAI shape, stream+tools, Bearer team key, `X-Tomato-*` headers (`-cache`: miss/hit_exact/hit_semantic/bypass) |
| `GET /v1/models` | `auto` + every configured model |
| `GET /v1/usage` | per-team RPM/budget/tokens + cache stats |
| `GET /api/status` | breaker snapshots, cache stats, trace pipeline, store backend |
| `POST /api/eval/team` | `{rpm?,budget_inr?,blocked_topics?,token_budget?,policy?,cache_*?}` → `{"api_key","team_id"}` (needs `ENABLE_EVAL_HOOKS=true`) |
| `GET /api/eval/providers` | `{"providers":[...]}` chaos-accepted names |
| `GET /health` | role, providers, hook flag, limiter/store/embedder backends |
| `POST/PATCH /admin/teams…`, `/keys`, `/revoke` | control plane (admin token): CRUD, key rotate/revoke |
| `POST/GET /admin/prompts…`, `/promote` | prompt versions + production label flip |
| `POST/GET /admin/eval-datasets`, `/admin/eval-runs` | eval datasets + background runs with accuracy/latency/cost report |

Errors: `401 invalid_api_key`, `400 blocked_topic` / `invalid_request`,
`429 rate_limit_exceeded` / `budget_exceeded` / `token_budget_exceeded` (with `Retry-After`),
`502 schema_validation_failed`, `503 all_providers_failed` (OpenAI envelope).

## Honest limitations (Phase 3)

- Circuit breaker state is per-process; Redis-shared breaker is a later step
  (limiter/budget state is already Redis-shared via Lua).
- Semantic vectors live in-process; pgvector persistence is next (schema in docker-compose
  already uses the pgvector image). Cache is lost on restart — acceptable for v1.
- Blocked topics match by substring + token containment, deliberately not embedding
  similarity (false-block risk on unrelated requests).
- Prices are USD list-price estimates converted at `TOMATO_USD_INR`; verify before billing.

## AI usage log

This project was built with an AI coding assistant (Arena agent / LLM) as the primary
implementation tool, under the author's direction:

- **Used for:** phase-by-phase implementation drafts (gateway, guardrails, cache, control
  plane, agent, dashboard), competitor-repository research and synthesis, test drafting,
  refactoring/debugging cycles, dashboard UI design, and documentation (README,
  ARCHITECTURE.md, deploy guides).
- **Author's role:** defined scope and acceptance gates, ran the system locally
  (Docker Compose with Postgres/Redis + real provider keys), debugged deployment and
  environment issues, deployed the live demo, and verified behaviour end-to-end
  (agent outcomes, dashboard, load test).
- **Verification:** no AI-generated code was shipped untested — every phase was gated on
  the pytest suite (94 tests) plus live smoke tests described in each phase
  section above. Limitations are documented honestly rather than hidden.
- **Secrets:** no API keys or tokens were committed (`.env` is git-ignored; only
  `.env.example` with placeholders is tracked).

## Docker

```bash
cp .env.example .env   # fill keys as needed
docker compose up --build   # app :8080, postgres(pgvector) :5432, redis :6379
```

First embedding call downloads the MiniLM model (~90MB) into the container cache;
the gateway warms it up in the background at startup.
