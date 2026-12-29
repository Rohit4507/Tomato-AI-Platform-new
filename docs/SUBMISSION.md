# Submission

## 3-line summary (form field, max 600 characters)

Tomato AI Platform: an OpenAI-compatible LLM gateway (Python/FastAPI, Postgres, Redis) giving 40 product teams per-team keys, cost/speed/quality routing with fallback and circuit breakers, atomic ₹/token budgets, an entity-guarded semantic cache, India-specific PII redaction (Aadhaar-Verhoeff, PAN, UPI, Devanagari + spoken digits), JSON repair, versioned prompts with evals, durable Redis-Streams tracing, shadow/A-B tests and an MCP server — proven by a refund agent that only talks to LLMs through the gateway.

## Checklist

- [ ] Public repo (MIT), no secrets committed (`.env` ignored; only `.env.example`)
- [ ] Live demo works in incognito: Render gateway `/health`, `/v1`, dashboard `/` (see README for links + capped demo team key)
- [ ] Judge login: paste judge token `judge-demo-ro` in the dashboard (read-only: everything browsable, mutations 403) — needs `JUDGE_TOKEN` set on the deployment (Render blueprint sets it)
- [ ] Refund agent demo: `POST /agent/conversations` with any team key (TMT-1001 → refund, TMT-1002 → escalate, TMT-1003 → reject)
- [ ] Local run: `pip install -r requirements-dev.txt && ENABLE_EVAL_HOOKS=true uvicorn tomato.main:app --port 8080` (mock provider, no keys needed), then `python3 scripts/seed_demo.py`
- [ ] Tests: `pytest -q` (CI runs this on every push — `.github/workflows/ci.yml`)
- [ ] Load test: `python3 scripts/loadtest.py --base-url http://127.0.0.1:8080` (50 streams, both phases p95 < 50 ms gate; cache phase bounded by the burst guard, see `cache.embed_skipped` in `/v1/usage`)
- [ ] Cache safety evidence: `python3 scripts/calibrate_cache.py` (0 guarded wrong-hits vs similarity-only wrong-hits on near-miss pairs)
- [ ] README: setup, test logins, feature status, AI usage log · ARCHITECTURE.md: diagrams, data model, trade-offs · docs/IMPLEMENTATION_PLAN.md: phases + gates

## Known limits (stated honestly, detailed in README/ARCHITECTURE.md)

Per-process breaker state (Redis snapshots published, not yet authoritative);
semantic-cache vectors in-process (pgvector persistence is next); metrics
aggregate in memory; prices are list-price estimates converted at
`TOMATO_USD_INR`.
