# Contracts — runtime shapes (the frozen interface between gateway parts)

No separate JSON-schema files are shipped: the code dataclasses **are** the
contract, and any replacement component (e.g. a Go data plane) must produce
and consume exactly these shapes. Changes are additive-only (new optional
fields); renaming/removing a field is a breaking contract change.

## Trace event

One event per request, emitted on the Redis Stream `tomato:traces`
(when `REDIS_URL` is set) or the in-process queue, and persisted to the
`traces` table with `request_id` as primary key (making stream redelivery
idempotent). Shape: `tomato.traces.TraceRecord`

- identity: `request_id`, `ts`, `team_id`
- routing: `route` (team policy), `requested_model`, `provider`, `model`,
  `attempts[]` = [{provider, model, outcome, status, ms, error}]
- usage/cost: `prompt_tokens`, `completion_tokens`, `total_tokens`,
  `cost_micro_inr` (integer micro-INR)
- timing: `latency_ms` (total), `overhead_ms` (gateway pre-provider time)
- outcome: `cache_status` (`hit_exact|hit_semantic|miss|bypass`),
  `ab_bucket` (`A|B|null`), `fallback`, `status`, `error_code`
- content pointers: `prompt_preview` (redacted, truncated — never raw PII),
  `prompt_id`, `prompt_version`

## Config snapshot

Teams, prompt versions/labels, eval datasets/runs and shadow comparisons
live in Postgres (`tomato/pgstore.py`) when `DATABASE_URL` is set, polled
every `TOMATO_CONFIG_POLL_S` (default 1 s) so control-plane changes land
without a restart; without it the identical in-memory stores are used
(`tomato/store.py` `Team` dataclass is the team shape: id, key hash +
prefix, rpm, ₹/token budgets, blocked topics, policy, cache/ shadow/A-B
config). API keys are stored as SHA-256 digests only — plaintext keys are
returned once at creation/rotation.

## Wire contract (clients)

- `POST /v1/chat/completions` — OpenAI shape (streaming SSE, tools);
  `Authorization: Bearer tmt_…`; response headers `x-tomato-request-id`,
  `x-tomato-provider`, `x-tomato-cache`, `x-tomato-overhead-ms`, …
- Errors use the OpenAI envelope with `code` in:
  `invalid_api_key`, `blocked_topic`, `invalid_request`,
  `rate_limit_exceeded`, `budget_exceeded`, `token_budget_exceeded` (429 +
  `Retry-After`), `schema_validation_failed` (502),
  `all_providers_failed` (503).
- Admin: `Authorization: Bearer $ADMIN_TOKEN` (full) or the read-only
  judge token (`JUDGE_TOKEN` env; GETs + `POST /mcp` only, mutations 403).
