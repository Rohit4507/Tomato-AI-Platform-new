#!/usr/bin/env python3
"""Seed a judge-friendly demo into a running gateway (idea adopted from
competitor demo-seeding scripts, rewritten here).

Creates a demo team, runs a few chat + refund-agent calls (so traces,
cache stats and metrics are non-empty), then runs the seeded
refund-smoke eval dataset across prompt v1/v2 synchronously. Safe to
re-run: it creates a fresh team each time (revoke it in the dashboard
when done). Needs the admin token; pass --api-key to skip team creation.

  python3 scripts/seed_demo.py --base-url http://127.0.0.1:8080
  ADMIN_TOKEN=... python3 scripts/seed_demo.py --base-url https://your-demo
"""
import argparse
import os
import sys

import httpx


def _must(resp, what):
    if resp.status_code != 200:
        raise SystemExit(f"{what} failed: HTTP {resp.status_code} {resp.text[:300]}")
    return resp.json()


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--base-url", default=os.getenv("TOMATO_BASE_URL", "http://127.0.0.1:8080"))
    ap.add_argument("--admin-token", default=os.getenv("ADMIN_TOKEN", "dev-admin-token"))
    ap.add_argument("--api-key", default=None, help="existing team key (skip team creation)")
    args = ap.parse_args(argv)
    base = args.base_url.rstrip("/")
    admin = {"Authorization": f"Bearer {args.admin_token}"}

    with httpx.Client(base_url=base, timeout=120) as c:
        if args.api_key:
            key, team_id = args.api_key, "(existing)"
        else:
            made = _must(c.post("/admin/teams", headers=admin, json={
                "name": "judge-demo", "rpm": 600, "budget_inr": 100,
                "blocked_topics": ["crypto"]}), "create team")
            key, team_id = made["api_key"], made["team_id"]
            print(f"team        : {team_id}\napi key     : {key}  (shown once — save it)")
        team_h = {"Authorization": f"Bearer {key}"}

        models = _must(c.get("/v1/models"), "list models")["data"]
        model = next((m["id"] for m in models if m["id"] != "auto"), "auto")
        print(f"model       : {model}")

        chats = [
            "hello, how do I track my order?",                  # miss
            "hello, how do I track my order?",                  # exact hit
            "how can I track my order please?",                 # semantic hit?
            "my phone is 9876543210, refund order TMT-1001",    # PII redacted
        ]
        for text in chats:
            r = c.post("/v1/chat/completions", headers=team_h, json={
                "model": "auto", "messages": [{"role": "user", "content": text}]})
            print(f"chat {r.status_code} cache={r.headers.get('x-tomato-cache')} :: {text[:48]}")

        agent = _must(c.post("/agent/conversations", headers=team_h, json={
            "message": "I want a refund for order TMT-1001, it arrived broken"}),
            "refund agent")
        print(f"agent       : outcome={agent.get('outcome')} "
              f"traces={agent.get('trace_request_ids')}")

        run = _must(c.post("/admin/eval-runs", headers=admin, json={
            "dataset": "refund-smoke",
            "prompts": ["refund-triage@1", "refund-triage@2"],
            "models": [model], "sync": True}), "eval run")
        summary = (run.get("summary") or {}).get("by_prompt_model") or []
        for g in summary:
            print(f"eval        : {g['prompt']} x {g['model']} "
                  f"accuracy={g.get('accuracy')} cost/correct={g.get('cost_per_correct_micro_inr')}")
        usage = _must(c.get("/v1/usage", headers=team_h), "usage")
        print(f"cache stats : {usage.get('cache')}")
        print("seeded. Open /admin-ui and paste the admin (or judge) token.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
