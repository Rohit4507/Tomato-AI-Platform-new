# Deploy on Render (one free web service + Neon + Upstash)

The same Docker image runs locally (`docker compose up --build`) and on
Render. Local dev needs no cloud accounts; this page is only for the
public demo deployment.

## 1. Databases (free tiers)

1. **Postgres:** create a Neon project; copy the connection string
   (`postgresql://...neon.tech/...?sslmode=require`). The app creates its
   own tables on boot (`tomato/pgstore.py`).
2. **Redis:** create an Upstash database; copy the `rediss://` URL. Used
   for Lua admission (RPM/₹/token budgets), the trace stream, and breaker
   snapshots.

## 2. Render service

1. Render Dashboard → New → Blueprint → connect this repo → Apply.
   `render.yaml` provisions one Docker web service (`tomato-gateway`,
   Singapore, `/health` check) from the repo `Dockerfile`.
2. Set the `sync: false` secrets in the service dashboard:
   `DATABASE_URL`, `REDIS_URL`, `GROQ_API_KEY`, `GEMINI_API_KEY`,
   `OPENAI_API_KEY` (any subset — the mock provider fills local gaps).
   `ADMIN_TOKEN` is auto-generated (`generateValue: true`).
3. `JUDGE_TOKEN` is set in `render.yaml` to `judge-demo-ro`: a public,
   **read-only** dashboard/MCP token for judges. It can browse teams,
   traces and metrics but every mutation returns
   `403 read_only_token`. Change or remove it for any non-demo deploy.
4. Deploy. First request after the free tier sleeps can take ~1 minute
   (cold start) — warm it with `curl https://<service>/health`.

## 3. Verify

```bash
curl -s https://<service>/health
# {"status":"ok","providers":[...],"viewer_enabled":true,...}

# judge (read-only) dashboard data:
curl -s https://<service>/admin/console -H "Authorization: Bearer judge-demo-ro" | head -c 300

# gateway call with a team key (create one in the dashboard, or use the
# capped public demo key documented in README.md):
curl -s https://<service>/v1/chat/completions \
  -H "Authorization: Bearer $KEY" -H 'content-type: application/json' \
  -d '{"model":"auto","messages":[{"role":"user","content":"hello"}]}'
```

## 4. Troubleshooting

| Symptom | Likely cause |
|---|---|
| `/health` slow on first call | Free-tier sleep/cold start; wait ~1 min and retry |
| Dashboard loads but data is empty | No traffic yet — run `python3 scripts/seed_demo.py --base-url https://<service>` once (needs the real `ADMIN_TOKEN`) |
| `401 invalid_admin_token` | Token ≠ dashboard-generated `ADMIN_TOKEN`; `judge-demo-ro` is read-only (POST/PATCH → 403) |
| Providers list only `mock` | No provider keys set, or `TOMATO_MOCK_PROVIDER=true` with keys unset |
| Traces stop appearing | Check `GET /api/status` → `traces` pipeline stats; Redis Stream consumer (`tomato/streamtraces.py`) drains into Postgres |

## Local equivalent

```bash
cp .env.example .env   # JUDGE_TOKEN=judge-demo-ro for the local judge login
docker compose up --build   # app :8080, postgres(pgvector) :5433, redis :6379
python3 scripts/seed_demo.py --base-url http://127.0.0.1:8080
```
