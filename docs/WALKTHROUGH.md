# AI Walkthrough — Tomato AI Platform (detailed)

**What this document is.** The project went through two distinct periods, and
this walkthrough keeps them strictly separate so it is always clear what was
**Part A — originally submitted** versus **Part B — added afterwards through
Arena**. **Part C** then walks through one AI request end-to-end in today's
code.

- **TL;DR:** an internal OpenAI-compatible LLM gateway for ~40 product teams:
  policy routing, fallback, circuit breakers, atomic ₹ budgets, PII
  guardrails, a pgvector-backed semantic cache, prompt registry, evals, an
  admin control plane with a read-only judge mode, durable async tracing,
  and a reference refund agent that only talks to LLMs through the gateway.

---

# Part A — What was originally submitted (pre-Arena)

**Snapshot:** commit `d66d10e`, 2026-12-28 14:14 IST · **48 files · 84 tests ·
Phases 1–7 implemented.** This is the state that went into the original
submission. Everything in this part existed then; nothing in Part B did.

| Phase | What it delivered | Key files |
|---|---|---|
| 1 — Gateway core | `POST /v1/chat/completions` (streaming SSE + tool calls), `/v1/models`, `/v1/usage`, per-team Bearer keys, mock provider, `X-Tomato-Chaos` header for failover drills | `tomato/main.py`, `tomato/providers/` |
| 2 — Routing & resilience | cheapest / fastest (Peak-EWMA TTFT) / best-quality policies, one retry, provider fallback, per-process circuit breakers, Redis-Lua RPM + ₹ + token-budget admission (reserve → settle) | `tomato/router.py`, `tomato/breaker.py`, `tomato/limiter.py`, `tomato/executor.py` |
| 3 — Guardrails, cache, persistence | PII redaction/restore (Aadhaar-Verhoeff, PAN, Luhn cards, UPI, IFSC, phones, Devanagari digits), blocked topics, JSON-schema validation + one repair retry, entity-guarded semantic cache, async traces + Postgres stores with in-memory fallback | `tomato/pii.py`, `tomato/schemas.py`, `tomato/cache.py`, `tomato/pgstore.py`, `tomato/traces.py` |
| 4 — Control plane | Admin teams CRUD + key rotate/revoke, immutable prompt registry with a `production` label (promotion = label flip, no deploy), eval datasets/runs with accuracy/latency/cost per prompt×model | `tomato/prompts.py`, `tomato/evals.py`, admin endpoints |
| 5 — Refund agent | Reference agent that talks to LLMs **only through the gateway**; tools `lookup_order` / `issue_refund` / `escalate_to_human` behind a deterministic ₹5,000 policy on a mock orders DB (TMT-1001 refunds, TMT-1002 escalates, TMT-1003 rejects) | `tomato/agent.py`, `tomato/orders.py` |
| 6 — Observability & experiments | Dashboard (`/admin-ui`, `/admin/console`), metrics/traces APIs, shadow traffic, A/B routing, MCP server (6 read-only tools) + stdio shim, load-test script | `tomato/static/admin.html`, `tomato/shadow.py`, `tomato/mcp.py`, `scripts/loadtest.py` |
| 7 — Durability & deployment | Redis Streams trace pipeline (consumer group, ack-after-write, idempotent `request_id`), breaker snapshots published to Redis, uvloop+httptools Docker image, Render blueprint (Neon Postgres + Upstash Redis), Vercel demo | `tomato/streamtraces.py`, `Dockerfile`, `render.yaml`, `docker-compose.yml` |

**Known partials at submission time (honest list):**

- No CI workflow — tests were run manually only.
- Circuit-breaker state was per-process; Redis snapshots were published
  every 10 s for *visibility* but were **not authoritative** (two replicas
  could each send a half-open probe to a recovering provider).
- Semantic-cache vectors lived **in memory only** — a restart lost the whole
  cache, and replicas did not share entries.
- Spend was recorded **after** the provider call (post-hoc traces). A crash
  between call and settle left spend unaccounted.
- No read-only judge/demo token — the public demo exposed either everything
  (admin token) or nothing.
- Spoken-digit PII ("nine eight seven…", Hindi digit words) was not covered.
- Load numbers were dev-scale (hash embedder), not production FastEmbed.
- Window metrics aggregated in memory over the trace store.

---

# Part B — What Arena added afterwards (only this part)

Everything below landed **after** the original submission, via Arena working
on branch `arena/2677192a-tomato-ai-platform-new`. Current `main`: **59
files · 129 tests**, pytest CI green on `main`.

| Commit | PR | What |
|---|---|---|
| `6189e9b` | #1 (merged `f950f35`) | **Phase 8** — judge mode, cache burst guard, spoken-digit PII, cost-per-correct, calibration + seeder scripts, CI, docs |
| `75c90ce`, `c4f0c75` | #2 (merged `9982b07`) | Two CI fixes (see below) |
| `7949991` | #2 | **Phase 9** — pgvector cache persistence, Redis-authoritative breaker, ledger-before-call |
| `dffe3c0` | #5 (merged `4bdc7f6`) | **Phase 9.1** — awaited ledger intent, orphan sweep, embedder-safe hydration |
| `87e71ac` | #6 (merged `fa57bde`) | **Phase 9.2** — Gemini thought-signature placeholder (live prod bug fix) |

> **Timeline footnote (honesty):** after PR #2 merged, a revert PR (#3)
> briefly undid one CI fix on `main` (CI went red), and `main` was then
> restored to the PR #2 merge commit; the current tip also carries the
> author's own `602eb27` squash-workflow experiment (workflow-only, no code
> change). The pytest suite on `main` is green.

## B1. Phase 8 — judge mode & hardening (`6189e9b`)

Ideas were adapted from competitor gateways and **rewritten** against this
codebase (those repos are unlicensed; no code was copied).

- **Read-only judge token** (`JUDGE_TOKEN`, `tomato/config.py`,
  `_admin_guard` in `tomato/main.py`): a viewer token may `GET /admin/*` and
  call read-only MCP tools, but every mutation returns
  `403 read_only_token`. Admin token retains full access. `/health` reports
  `viewer_enabled`. The dashboard shows a judge hint and a toast on 403.
- **Cache burst guard** (`tomato/cache.py`): at most
  `TOMATO_CACHE_MAX_EMBED_INFLIGHT` (default 2) embedding lookups run
  concurrently; excess requests skip the *semantic* lookup (counted as
  `embed_skipped`) instead of queueing behind a serial embedder and blowing
  the 50 ms overhead budget. Exact-cache hits are unaffected. This fixed a
  measured 50-way FastEmbed queue (464 ms p95).
- **Spoken-digit PII** (`tomato/pii.py`): Hindi/Hinglish/English/Devanagari
  spoken numbers ("nau aath saat…", "nine eight seven…", "double seven")
  and spoken emails ("rahul dot kumar at gmail dot com") are redacted and
  restored; only full valid 10-digit sequences qualify, so counting aloud
  is safe.
- **Cost-per-correct** (`tomato/evals.py`): eval summaries gained
  `cost_per_correct_micro_inr` per prompt×model — total spend ÷ correct
  answers, the honest "which model is cheaper for this prompt" number.
- **`scripts/calibrate_cache.py`**: scores paraphrase vs near-miss pairs
  under similarity-only vs entity-guarded policies. Hash-embedder run at
  threshold 0.60: similarity-only would wrongly hit 8 near-misses;
  entity-guarded: **0 wrong hits**. This is why the entity guard exists.
- **`scripts/seed_demo.py`**: one command seeds a judge demo team, chat +
  agent traces (miss → exact hit), and a sync eval run into any instance.
- **CI** (`.github/workflows/ci.yml`): Python 3.12, byte-compile +
  `pytest -q` on every push/PR.
- **Shutdown-hang fix** (`tomato/streamtraces.py`): stopping the Redis
  Streams consumer could hang forever on a blocked `XREADGROUP`; now it
  polls at block boundaries with a grace wait.
- **Docs**: `docs/IMPLEMENTATION_PLAN.md`, `docs/DEPLOY_RENDER.md`,
  `docs/SUBMISSION.md`, rewritten `contracts/README.md`, de-drifted
  `pyproject.toml`, `JUDGE_TOKEN=judge-demo-ro` wired through
  `render.yaml` / compose / `.env.example`.

## B2. Two CI fixes (`75c90ce`, `c4f0c75`)

The new CI immediately caught two real bugs:

1. `actions/setup-python` input was `python:` instead of `python-version:`.
2. Bare `pytest` (console script) doesn't put the repo root on `sys.path`,
   so collection failed with `ModuleNotFoundError: No module named 'tomato'`
   — masked locally because `python -m pytest` adds CWD. Fixed properly via
   `[tool.pytest.ini_options] pythonpath = ["."]` in `pyproject.toml`, CI
   switched to `python -m pytest`, and `TOMATO_EMBEDDER=hash` set so CI
   never downloads the FastEmbed model.

## B3. Phase 9 — authoritative shared state (`7949991`)

The three Phase-7/8 partials, closed properly:

- **pgvector cache persistence** (`PostgresCachePersistence` in
  `tomato/pgstore.py`, wired in `tomato/cache.py`): every soft-cache store
  also writes through to a `cache_entries` table — embedding in a pgvector
  `vector(384)` column with an HNSW cosine index when the extension exists,
  JSONB embedding fallback otherwise. At startup the in-memory index is
  **hydrated from Postgres**, so cached answers survive restarts. The
  lookup hot path never touches Postgres, and a persistence failure is
  logged, never fatal to the response.
- **Redis-authoritative breaker** (`tomato/breaker.py`,
  `RedisProbeBackend` in `tomato/streamtraces.py`, sync loop in
  `tomato/main.py`): per-replica window counters stay local (they only
  decide *when* to trip), but the decisions are cluster-wide — open and
  hard-disabled states propagate between replicas in ≤0.5 s via wall-clock
  snapshot fields, and exactly **one** replica may hold the half-open probe
  (`SET NX EX` lease with token-checked release). No `REDIS_URL` → original
  local semantics, unchanged.
- **Ledger-before-call** (`tomato/traces.py`, `tomato/ledger.py`,
  `tomato/limiter.py`): each provider-bound request first persists a
  **pending** ledger row carrying the reserved worst-case estimate, then
  upserts the same `request_id` to **settled** with actuals (memory dedupe;
  Postgres `ON CONFLICT` with a no-regress guard). A crash mid-call leaves
  *known reserved* spend — never unknown spend. `GET /admin/ledger` shows
  settled + pending per team; `POST /admin/ledger/rebuild` (and boot)
  re-seeds budget counters from the ledger after a Redis flush, never
  overwriting live counters (`seed_spent` in both limiters).

## B4. Phase 9.1 — hardening (`dffe3c0`)

- **Awaited ledger intent**: on the Redis-Streams pipeline the pending row
  is XADD-**awaited** (`enqueue_awaited`, 0.5 s timeout → queue fallback),
  so it is durable *before* the provider call, not merely scheduled.
- **Orphan sweep**: pending rows older than 120 s settle at their reserved
  estimate at boot and on rebuild (`orphaned_swept` in the report; ledger
  totals also on `/api/status`). Crashes count as spend — never free.
- **Embedder-safe hydration**: `cache_entries` gained an `embedder` column
  (additive migration). Exact hits are embedder-independent (key is a text
  hash); semantic vectors load only for the embedder that produced them.
- **`TOMATO_CACHE_PERSIST=off|pg`** gate (default `pg`).
- **Cluster breaker proof tests**: two `BreakerSet` instances on one
  (fake) Redis — trip on A visible on B, exactly one half-open probe
  cluster-wide, lease freed by verdict.

*Deliberately not adopted* from the review spec: a full per-attempt Lua
`RedisBreaker` (5–30 ms Upstash RTT per attempt against a 50 ms overhead
budget; the shipped design gives the same observable behaviour at ~zero
hot-path cost) and per-lookup PG L2 reads (hydration kept).

## B5. Phase 9.2 — Gemini thought-signature fix (`87e71ac`)

A live production bug: the refund agent failed TMT-1002 with
`gemini HTTP 400: Function call is missing a thought_signature…`.
Root cause: under the default **cheapest** policy, turn 1 was served by
Groq (unsigned tool call); turn 2 failed over to Gemini, which rejects
history function calls that carry no signature. Gemini's *own* signed
calls already round-tripped verbatim through agent → gateway → provider
(proven locally end-to-end). Fix: in `OpenAICompatProvider._payload`
(shared by streaming and non-streaming), on Gemini endpoints only, fill
Google's documented placeholder
`extra_content.google.thought_signature = "skip_thought_signature_validator"`
into unsigned assistant tool calls. Copy-on-write; real signatures and
other `extra_content` keys preserved; non-Gemini providers untouched.
Covered by `tests/test_gemini_tools.py` including a strict
Google-simulator wire test (400 without the fix, pass with it).

---

# Part C — One AI request, end to end (today's code)

`POST /v1/chat/completions` with a team Bearer key:

1. **Auth** — key → team (Postgres `teams` with in-memory fallback store).
2. **Prompt render** (if `prompt: {id, variables}` sent) — template rendered
   and prepended to the system message.
3. **PII redaction** — messages deep-copied; phones/Aadhaar/PAN/cards/UPI/
   spoken-digit numbers replaced by `[[PHONE_1]]`-style placeholders.
   Providers and logs never see raw PII; the mapping never leaves the
   request.
4. **Blocked-topic check** on the redacted text (substring or all topic
   tokens present) → `400 blocked_topic` before any spend.
5. **Schema check** — a malformed client `response_format` is rejected at
   the door; a *response* that violates it gets exactly one repair retry.
6. **Routing** — candidates ordered by team policy (cheapest / fastest
   Peak-EWMA / best-quality), A/B bucketing, then `X-Tomato-Chaos`
   rewrites the order for drills (chaos attempts never trip breakers,
   never populate cache).
7. **Admission** — the reservation is priced at the most expensive
   candidate failover could land on; Redis Lua admits atomically against
   RPM + ₹ budget + token budget (memory limiter identical when no Redis).
   Denied → `429` with `Retry-After` for rate limits.
8. **Ledger intent** — a *pending* trace row with the reserved estimate is
   persisted (awaited XADD on the Streams pipeline) **before** any provider
   call. Crash from here on = known reserved spend.
9. **Semantic cache lookup** — exact hash first, then cosine over vectors
   with the entity guard (a ₹500 cached answer never serves a ₹5,000
   near-miss; different order IDs / amounts never match). Burst guard caps
   concurrent embeds. Tools, temperature > 0, PII, chaos and truncated
   responses always bypass. A hit settles at ₹0.
10. **Provider attempts** (executor) — per candidate: breaker check
    (cluster-authoritative open state + single-probe lease), provider call
    with per-attempt timeouts, one retry on retryable errors, immediate
    fallback on hard/model-only errors, panic mode if everything is open.
    On Gemini-bound requests, unsigned history tool calls get the
    placeholder signature (B5).
11. **Schema repair** — if a JSON-schema response fails validation, one
    repair retry is issued; still invalid → `502 schema_validation_failed`
    (the spend is still settled and traced).
12. **Cache store** — successful, complete, schema-valid responses are
    stored (redacted form) in memory **and** written through to pgvector
    when configured; restored per-request on later hits.
13. **Settle + trace** — limiter settles actuals (fail-open: settlement
    trouble never fails a response); the pending ledger row upserts to
    **settled** with real tokens/cost/latency/attempts.
14. **Shadow** (if configured) — fire-and-forget comparison run on the
    shadow model; never delays the response.
15. **Response** — OpenAI-shaped JSON (or SSE stream) with
    `x-tomato-*` headers (request id, provider, model, route, fallback,
    attempts, cache status, cost, overhead) and `x-ratelimit-*` headers.
    PII placeholders in the answer are restored just before sending.

**Streaming** differs only in transport: first-chunk timeout gates
failover, SSE chunks pass through a restore writer that holds back split
placeholders, usage is parsed from the final chunk, and settle/trace
happen in the generator's `finally`.

**The refund agent** loops steps 1–15 per turn through the gateway
(in-process ASGI by default): model emits a tool call → deterministic
policy executes it (₹5,000 limit) → tool result returns to the model →
final answer. Every turn links back to gateway traces by request ID.

**Control plane** — `/admin/*` behind the admin token (full) or judge
token (read-only): teams/keys, prompts + promote, eval datasets/runs,
console, metrics, traces, shadow report, ledger + rebuild. `/mcp`
exposes six read-only aggregate tools. `/health` reports the wiring
(cache persistence on/off, breaker authority, viewer enabled).

---

# Part D — Evidence

| Signal | At submission (`d66d10e`) | Now (`main`) |
|---|---|---|
| Test functions | 84 | **129** (`tests/test_phase*.py` + `test_gemini_tools.py`) |
| Files | 48 | 59 |
| CI | none | GitHub Actions, Python 3.12, full suite against a **real pgvector Postgres service** (Postgres-backed tests run instead of skipping) |
| Local full-suite run | — | **129 passed** against Postgres 16 + pgvector 0.6.2 |
| Live checks performed | — | Cache `miss → hit_exact → restart → hit_exact` from pgvector; ledger settled/pending across restart; orphan sweep; embedder migration on a pre-existing table; Gemini signature round-trip + placeholder wire test |

# Part E — File map (the parts that matter)

| File | Responsibility |
|---|---|
| `tomato/main.py` | App factory: chat/agent/admin/eval/MCP routes, auth, admission→cache→execute→settle pipeline, ledger intent, lifespan (hydration, sweep, rebuild, breaker sync) |
| `tomato/router.py` + `breaker.py` + `pricing.py` | Policy ordering, Peak-EWMA, breaker rules + cluster authority, micro-INR pricing |
| `tomato/executor.py` | Attempts: breaker gate, timeouts, retry, fallback, panic mode, chaos |
| `tomato/limiter.py` | Memory/Redis-Lua RPM + budgets (reserve/settle/seed) |
| `tomato/cache.py` | Semantic cache: exact + cosine + entity guard + burst guard + persistence hooks |
| `tomato/pii.py` | Redaction/restore incl. spoken-digit numbers, stream restorer |
| `tomato/pgstore.py` | Postgres stores: teams, traces (+ledger upsert/sweep), cache entries (pgvector), prompts, evals, shadow |
| `tomato/traces.py` + `streamtraces.py` | Trace pipeline (in-process queue / Redis Streams), loom of breaker snapshots + probe backend |
| `tomato/ledger.py` | Ledger summary + orphan sweep + budget rebuild from the durable ledger |
| `tomato/prompts.py` + `evals.py` | Immutable prompt versions/labels; eval runner w/ cost-per-correct |
| `tomato/agent.py` + `orders.py` | Refund agent + deterministic tool policy |
| `tomato/providers/` | Mock + OpenAI-compatible (Groq/Gemini/OpenAI) with thought-signature handling |
| `scripts/` | `demo.py`, `loadtest.py`, `calibrate_cache.py`, `seed_demo.py`, `mcp_stdio.py` |

# Part F — Still honestly partial / next

- Window metrics still aggregate over the trace store in memory in some
  console paths (the Postgres aggregate path is SQL-backed).
- Prices are list-price estimates; FastEmbed production load numbers have
  not been re-run on the deployed instance (dev numbers use the hash
  embedder).
- The demo deployment itself (Render/Vercel) is operated outside the repo:
  redeploying `main` and seeding via `scripts/seed_demo.py` is an
  operational step — see `docs/DEPLOY_RENDER.md` and `docs/SUBMISSION.md`.
