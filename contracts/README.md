# Contracts (frozen in Phase 3)

Two JSON schemas will live here before services are split, so the gateway can be
replaced (e.g. Go data plane) without touching the control plane:

- `config_snapshot.schema.json` — teams (hashed keys), policies/routes, budgets,
  blocked topics, prompt versions + production pointers, cache config per team,
  provider catalog/prices, shadow/A-B config. Published versioned to Postgres,
  broadcast via Redis pub/sub; gateway keeps an in-memory snapshot.
- `trace_event.schema.json` — one event per request on Redis Stream `traces`:
  request/session ids, team, route/policy, requested+served model/provider,
  attempts[], tokens, cost micro-INR, latency/TTFT/gateway-overhead ms,
  cache outcome, fallback count, PII count, topic/schema flags, prompt `name@v`.

Phase 1 emits neither yet (headers only); freezing these shapes in Phase 3 is a gate.
