# Implementation plan — Tomato AI Platform

Phase-by-phase plan that was actually executed. Each phase was gated on the
pytest suite passing before moving on (`pytest -q`; see tests/test_phase*.py).
Status as of Phase 8 (judge mode + burst guard, Dec 2026): all phases below
are implemented; known partials are listed at the end, not hidden.

| Phase | Scope | Key files | Acceptance gate |
|---|---|---|---|
| 1 | OpenAI-compatible gateway core: `/v1/chat/completions` (streaming SSE + tools), `/v1/models`, `/v1/usage`, per-team Bearer keys, mock provider, chaos header | `tomato/main.py`, `tomato/providers/` | Contract tests pass against the OpenAI Python SDK shape |
| 2 | Routing & resilience: cheapest/fastest (Peak-EWMA TTFT)/best-quality policies, fallback, retry, circuit breakers, Redis-Lua RPM/₹/token admission | `tomato/router.py`, `tomato/breaker.py`, `tomato/limiter.py`, `tomato/executor.py` | Chaos test: killing the first provider still answers; budgets never overshoot under concurrency |
| 3 | Guardrails, cache, persistence: PII redaction/restore (Aadhaar-Verhoeff, PAN, Luhn cards, UPI, IFSC, phones, Devanagari digits), blocked topics, JSON-schema validation + 1 repair retry, entity-guarded semantic cache, async traces + Postgres store | `tomato/pii.py`, `tomato/schemas.py`, `tomato/cache.py`, `tomato/pgstore.py`, `tomato/traces.py` | PII never reaches provider/logs; ₹500 cached answer never serves a ₹5000 question |
| 4 | Control plane: admin teams CRUD + key rotate/revoke, immutable prompt registry with `production` label, eval datasets/runs (accuracy/latency/cost per prompt×model) | `tomato/prompts.py`, `tomato/evals.py`, admin endpoints in `tomato/main.py` | Prompt promotion is a label flip, no deploy; eval report completes sync and async |
| 5 | Reference refund agent: talks to LLMs only through the gateway, tools `lookup_order`/`issue_refund`/`escalate_to_human`, deterministic ₹5,000 policy on a mock orders DB | `tomato/agent.py`, `tomato/orders.py` | TMT-1001 refunds, TMT-1002 escalates, TMT-1003 rejects; every turn links to gateway traces |
| 6 | Observability & experiments: metrics/traces APIs, admin dashboard, shadow traffic, A/B routing, MCP server (6 read-only tools) + stdio shim, load test | `tomato/static/admin.html`, `tomato/shadow.py`, `tomato/mcp.py`, `scripts/loadtest.py` | Load gate: 50-stream gateway overhead p95 < 50 ms |
| 7 | Durability & deployment: Redis Streams trace pipeline (consumer group, ack-after-write, idempotent `request_id`), breaker snapshots published to Redis, uvloop+httptools image, Render blueprint (Neon Postgres + Upstash Redis) | `tomato/streamtraces.py`, `Dockerfile`, `render.yaml`, `docker-compose.yml` | Kill the trace writer mid-flight: no trace loss after restart |
| 8 | Judge mode & hardening (ideas adapted from competitor gateways, rewritten): read-only judge token for `/admin/*` GETs + MCP, semantic-cache burst guard, spoken-digit Hindi/English PII, cost-per-correct eval metric, cache calibration script, demo seeder, CI | `tomato/config.py`, `tomato/cache.py`, `tomato/pii.py`, `scripts/calibrate_cache.py`, `scripts/seed_demo.py`, `.github/workflows/ci.yml` | Viewer token reads but cannot mutate (403); burst guard caps embed concurrency; calibration shows 0 guarded wrong-hits |
| 9 | Authoritative shared state: pgvector-persisted semantic cache (write-through + startup hydration), Redis-authoritative breaker decisions (≤0.5 s trip propagation, single cluster-wide probe lease), ledger-before-call budgets (pending row → settled upsert, rebuild counters from ledger after Redis loss), CI against real pgvector Postgres | `tomato/pgstore.py`, `tomato/cache.py`, `tomato/breaker.py`, `tomato/streamtraces.py`, `tomato/ledger.py`, `tomato/limiter.py`, `.github/workflows/ci.yml` | Kill Redis: budgets rebuild from the ledger (never reset to zero); two replicas share one probe; cache hits survive a gateway restart |

## Known partials (honest)

- Breaker *windows* are per-process (by design — they only decide when to
  trip); open/hard-disable decisions and the half-open probe are
  Redis-authoritative since Phase 9. With no `REDIS_URL`, behaviour falls
  back to purely local breakers.
- Semantic-cache vectors persist to Postgres/pgvector when `DATABASE_URL`
  is set (Phase 9); without it they are memory-only as before.
- Window metrics aggregate in memory over the trace store.
- One image (`SERVICE_ROLE=all`) runs gateway + control plane + agent;
  split points (stream consumer, stores) are isolated if scale demands it.
