"""Phase 4: admin control plane, prompt registry + promotion, eval runner."""
import os
import asyncio
import copy
import time

import pytest
from fastapi.testclient import TestClient

from tomato.config import Settings
from tomato.main import create_app
from tomato.providers.base import ModelInfo, Provider

ADMIN = {"Authorization": "Bearer test-admin"}


class EchoAllProvider(Provider):
    """Echoes the whole conversation (system included) so eval scorers can
    see exactly which prompt template reached the model."""

    def __init__(self, name):
        self.name = name
        self.models = [ModelInfo(f"{name}-1", name, 1, 3, 1.0, 1.0, 100)]
        self.calls = 0
        self.payloads = []

    async def complete(self, model, payload):
        self.calls += 1
        self.payloads.append(copy.deepcopy(payload))
        text = " ".join(str(m.get("content")) for m in payload.get("messages", []))
        return {"id": "x", "model": model,
                "choices": [{"message": {"role": "assistant", "content": f"echo:{text}"},
                             "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}}

    async def stream(self, model, payload):
        yield b"data: [DONE]\n\n"


def make_app(providers, **settings_kw):
    settings = Settings(eval_hooks_enabled=True, mock_enabled=False,
                        embedder="hash", admin_token="test-admin", **settings_kw)
    return create_app(settings=settings, providers=providers)


def chat(client, key, content="hi", **extra):
    body = {"model": "auto", "messages": [{"role": "user", "content": content}], **extra}
    return client.post("/v1/chat/completions", json=body,
                       headers={"Authorization": f"Bearer {key}"})


# ------------------------------------------------------------------- admin auth
def test_admin_auth_required():
    client = TestClient(make_app([EchoAllProvider("cap")]))
    assert client.get("/admin/teams").status_code == 401
    assert client.get("/admin/teams", headers={"Authorization": "Bearer wrong"}).status_code == 401
    assert client.get("/admin/teams", headers=ADMIN).status_code == 200
    assert client.post("/admin/prompts", json={"id": "x", "template": "t"}).status_code == 401


# --------------------------------------------------------------- team management
def test_admin_team_crud_and_key_lifecycle():
    cap = EchoAllProvider("cap")
    client = TestClient(make_app([cap]))
    r = client.post("/admin/teams", headers=ADMIN,
                    json={"name": "support", "rpm": 600})
    assert r.status_code == 200, r.text
    team_id, key = r.json()["team_id"], r.json()["api_key"]
    assert chat(client, key).status_code == 200

    lst = client.get("/admin/teams", headers=ADMIN).json()["teams"]
    assert any(t["id"] == team_id for t in lst)
    assert "api_key_hash" not in lst[0] and "api_key" not in lst[0]

    # tiny budget -> next request 429s; clearing it restores service
    r = client.patch(f"/admin/teams/{team_id}", headers=ADMIN, json={"budget_inr": 0.0001})
    assert r.status_code == 200 and r.json()["team"]["budget_micro_inr"] == 100
    assert chat(client, key).status_code == 429
    r = client.patch(f"/admin/teams/{team_id}", headers=ADMIN,
                     json={"budget_inr": None, "policy": "fastest"})
    assert r.status_code == 200 and r.json()["team"]["budget_micro_inr"] is None
    r = chat(client, key)
    assert r.status_code == 200 and r.headers["x-tomato-route"] == "fastest"

    # rotate: old key dies, new key works
    r = client.post(f"/admin/teams/{team_id}/keys", headers=ADMIN)
    new_key = r.json()["api_key"]
    assert chat(client, key).status_code == 401
    assert chat(client, new_key).status_code == 200

    # revoke: current key dies too
    assert client.post(f"/admin/teams/{team_id}/revoke", headers=ADMIN).json()["revoked"] is True
    assert chat(client, new_key).status_code == 401


def test_admin_team_validation_and_404():
    client = TestClient(make_app([EchoAllProvider("cap")]))
    assert client.get("/admin/teams/nope", headers=ADMIN).status_code == 404
    assert client.patch("/admin/teams/nope", headers=ADMIN, json={"rpm": 5}).status_code == 404
    assert client.post("/admin/teams/nope/keys", headers=ADMIN).status_code == 404
    r = client.post("/admin/teams", headers=ADMIN, json={"rpm": -1})
    assert r.status_code == 400
    r = client.post("/admin/teams", headers=ADMIN, json={"name": "x"})
    tid = r.json()["team_id"]
    r = client.patch(f"/admin/teams/{tid}", headers=ADMIN, json={"policy": "yolo"})
    assert r.status_code == 400
    r = client.patch(f"/admin/teams/{tid}", headers=ADMIN, json={"rpm": True})
    assert r.status_code == 400


# --------------------------------------------------------------------- prompts
def test_prompt_promote_gate_next_request_new_version():
    cap = EchoAllProvider("cap")
    client = TestClient(make_app([cap]))          # seeded refund-triage v1+v2
    key = client.post("/api/eval/team", json={"rpm": 600}).json()["api_key"]

    prompts = client.get("/admin/prompts", headers=ADMIN).json()["prompts"]
    assert prompts["refund-triage"]["production"] == 1
    assert [v["version"] for v in prompts["refund-triage"]["versions"]] == [1, 2]

    r = chat(client, key, "help", prompt={"id": "refund-triage",
                                          "variables": {"order_id": "ORD-1"}})
    assert r.status_code == 200, r.text
    assert r.headers["x-tomato-prompt"] == "refund-triage@1"     # production = v1

    r = client.post("/admin/prompts/refund-triage/promote", headers=ADMIN, json={"version": 2})
    assert r.status_code == 200 and r.json()["version"] == 2

    # v2 needs {{issue}} too — missing variable is a clean 400
    r = chat(client, key, "help", prompt={"id": "refund-triage",
                                          "variables": {"order_id": "ORD-1"}})
    assert r.status_code == 400 and r.json()["error"]["code"] == "prompt_variables_missing"
    assert "issue" in r.json()["error"]["message"]

    # no redeploy: the very next request runs v2
    r = chat(client, key, "help", prompt={"id": "refund-triage",
                                          "variables": {"order_id": "ORD-1",
                                                        "issue": "refund stuck"}})
    assert r.status_code == 200
    assert r.headers["x-tomato-prompt"] == "refund-triage@2"
    assert "escalate" in r.json()["choices"][0]["message"]["content"]


def test_prompt_create_versions_errors_and_pii_via_variables():
    cap = EchoAllProvider("cap")
    client = TestClient(make_app([cap]))
    key = client.post("/api/eval/team", json={"rpm": 600}).json()["api_key"]

    r = client.post("/admin/prompts", headers=ADMIN,
                    json={"id": "support-x", "template": "Hi {{name}}, order {{order_id}}"})
    assert r.status_code == 200, r.text
    assert r.json()["prompt"]["version"] == 1
    assert r.json()["prompt"]["variables"] == ["name", "order_id"]   # auto-extracted

    r = client.post("/admin/prompts", headers=ADMIN,
                    json={"id": "support-x", "template": "v2 {{name}}", "version": 1})
    assert r.status_code == 400                                # immutable versions

    r = chat(client, key, "yo", prompt={"id": "support-x", "version": 1,
                                        "variables": {"name": "Raj", "order_id": "ORD-9"}})
    assert r.status_code == 200 and r.headers["x-tomato-prompt"] == "support-x@1"

    r = chat(client, key, "yo", prompt={"id": "ghost-prompt", "variables": {}})
    assert r.status_code == 404 and r.json()["error"]["code"] == "prompt_not_found"

    # PII arriving through prompt variables is redacted before the provider
    r = client.post("/admin/prompts", headers=ADMIN,
                    json={"id": "callme", "template": "Call the customer at {{phone}} about refund"})
    assert r.status_code == 200
    r = chat(client, key, "go", prompt={"id": "callme",
                                        "variables": {"phone": "9876543210"}})
    assert r.status_code == 200
    seen = cap.payloads[-1]["messages"][0]["content"]
    assert "9876543210" not in seen and "[[PHONE_1]]" in seen
    assert "9876543210" in r.json()["choices"][0]["message"]["content"]   # restored


def test_prompt_create_validation():
    client = TestClient(make_app([EchoAllProvider("cap")], seed_defaults=False))
    assert client.get("/admin/prompts", headers=ADMIN).json()["prompts"] == {}
    r = client.post("/admin/prompts", headers=ADMIN, json={"id": "Bad Slug!", "template": "x"})
    assert r.status_code == 400
    r = client.post("/admin/prompts", headers=ADMIN, json={"id": "ok-id", "template": "  "})
    assert r.status_code == 400
    r = client.post("/admin/prompts", headers=ADMIN, json={"id": "ok-id", "template": "hi"})
    assert r.status_code == 200 and r.json()["prompt"]["version"] == 1
    # creating again auto-increments
    r = client.post("/admin/prompts", headers=ADMIN, json={"id": "ok-id", "template": "hi2"})
    assert r.json()["prompt"]["version"] == 2


# ------------------------------------------------------------------------ evals
def _seed_eval_dataset(client):
    r = client.post("/admin/eval-datasets", headers=ADMIN, json={
        "name": "gate-eval", "cases": [
            {"id": "timeline", "input": "When will my refund arrive?",
             "variables": {"order_id": "ORD-1", "issue": "late refund"},
             "expected": {"type": "contains", "value": "5-7"}},
            {"id": "escalation", "input": "My refund is stuck",
             "variables": {"order_id": "ORD-2", "issue": "stuck refund"},
             "expected": {"type": "contains", "value": "escalate"}},
        ]})
    assert r.status_code == 200, r.text


def test_eval_run_sync_v1_vs_v2_two_models():
    a, b = EchoAllProvider("capA"), EchoAllProvider("capB")
    client = TestClient(make_app([a, b]))
    _seed_eval_dataset(client)
    r = client.post("/admin/eval-runs", headers=ADMIN, json={
        "dataset": "gate-eval",
        "prompts": ["refund-triage@1", "refund-triage@2"],
        "models": ["capA-1", "capB-1"], "sync": True})
    assert r.status_code == 200, r.text
    run = r.json()
    assert run["status"] == "completed", run.get("error")
    assert len(run["results"]) == 8                 # 2 cases x 2 prompts x 2 models
    by = {(g["prompt"], g["model"]): g for g in run["summary"]["by_prompt_model"]}
    for model in ("capA-1", "capB-1"):
        assert by[("refund-triage@1", model)]["accuracy"] == 0.0    # no 5-7/escalate in v1
        assert by[("refund-triage@2", model)]["accuracy"] == 1.0    # v2 has both rules
        assert by[("refund-triage@2", model)]["errors"] == 0
        assert by[("refund-triage@2", model)]["total_cost_micro_inr"] == \
            2 * 1275                                                  # 2 cases x 1275
        assert by[("refund-triage@2", model)]["avg_latency_ms"] >= 0
    assert run["summary"]["totals"]["cells"] == 8


def test_eval_run_async_polling():
    cap = EchoAllProvider("cap")
    app = make_app([cap])
    with TestClient(app) as client:
        _seed_eval_dataset(client)
        r = client.post("/admin/eval-runs", headers=ADMIN, json={
            "dataset": "gate-eval", "prompts": ["refund-triage@2"], "models": ["cap-1"]})
        assert r.status_code == 200
        run_id = r.json()["id"]
        deadline = time.time() + 10
        status = None
        while time.time() < deadline:
            got = client.get(f"/admin/eval-runs/{run_id}", headers=ADMIN).json()["run"]
            status = got["status"]
            if status == "completed":
                break
            time.sleep(0.1)
        assert status == "completed", got
        assert got["summary"]["totals"]["cells"] == 2
        lst = client.get("/admin/eval-runs", headers=ADMIN).json()["runs"]
        assert any(x["id"] == run_id for x in lst)


def test_eval_validation_and_failed_run():
    client = TestClient(make_app([EchoAllProvider("cap")]))
    r = client.post("/admin/eval-datasets", headers=ADMIN,
                    json={"name": "bad name!", "cases": [{"input": "x"}]})
    assert r.status_code == 400
    r = client.post("/admin/eval-runs", headers=ADMIN, json={
        "dataset": "nope", "prompts": ["refund-triage@1"], "models": ["cap-1"]})
    assert r.status_code == 404
    _seed_eval_dataset(client)
    r = client.post("/admin/eval-runs", headers=ADMIN, json={
        "dataset": "gate-eval", "prompts": ["ghost@1"], "models": ["cap-1"], "sync": True})
    assert r.status_code == 200
    assert r.json()["status"] == "failed"
    assert "ghost" in (r.json().get("error") or "") or "prompt not found" in (r.json().get("error") or "")
    assert client.get("/admin/eval-runs/run_missing", headers=ADMIN).status_code == 404


def test_seeded_defaults_present():
    client = TestClient(make_app([EchoAllProvider("cap")]))
    ds = client.get("/admin/eval-datasets/refund-smoke", headers=ADMIN)
    assert ds.status_code == 200
    assert len(ds.json()["dataset"]["cases"]) == 2


# -------------------------------------------------------------------- Postgres
PG_DSN = os.environ.get("TOMATO_TEST_PG_DSN",
                      "host=/tmp port=5433 user=postgres dbname=postgres")


def _pg_available() -> bool:
    try:
        import psycopg
        with psycopg.connect(PG_DSN, connect_timeout=2) as c:
            c.execute("SELECT 1")
        return True
    except Exception:
        return False


@pytest.mark.skipif(not _pg_available(), reason="local Postgres not running")
def test_postgres_prompt_registry_and_eval_store():
    from tomato.pgstore import PostgresEvalStore, PostgresPromptRegistry
    reg = PostgresPromptRegistry(PG_DSN)
    reg.ensure_schema()
    reg.refresh()
    es = PostgresEvalStore(PG_DSN)
    es.ensure_schema()
    pid = "pg-prompt-test"
    run_id = "run_pgtest_1"
    try:
        v1 = reg.create(pid, "Hello {{name}} v1")
        v2 = reg.create(pid, "Hello {{name}} v2 — escalate if needed")
        assert (v1.version, v2.version) == (1, 2)
        reg.promote(pid, 1)
        # fresh instance + refresh sees everything (poll path)
        reg2 = PostgresPromptRegistry(PG_DSN)
        reg2.refresh()
        assert reg2.get(pid).version == 1                 # production label
        assert reg2.get(pid, 2).template.endswith("escalate if needed")
        assert reg2.production(pid) == 1

        # ₹ must survive the round trip even on a SQL_ASCII-encoded server
        # (regression: json.dumps ascii-escapes used to be rejected by PG).
        es.create_dataset("pg-ds-test", [{"id": "c1", "input": "refund ₹9,000 stuck",
                                          "expected": {"type": "contains", "value": "₹"}}])
        ds = es.get_dataset("pg-ds-test")
        assert ds["cases"][0]["id"] == "c1"
        assert "₹9,000" in ds["cases"][0]["input"]
        es.save_run({"id": run_id, "status": "completed", "dataset": "pg-ds-test",
                     "prompts": [f"{pid}@1"], "models": ["mock-1"],
                     "created_at": time.time(), "finished_at": time.time(),
                     "results": [{"case_id": "c1"}], "summary": {"totals": {}}})
        got = es.get_run(run_id)
        assert got["status"] == "completed" and got["results"][0]["case_id"] == "c1"
        assert any(r["id"] == run_id for r in es.list_runs())
    finally:
        import psycopg
        with psycopg.connect(PG_DSN) as c:
            c.execute("DELETE FROM prompt_labels WHERE id=%s", (pid,))
            c.execute("DELETE FROM prompts WHERE id=%s", (pid,))
            c.execute("DELETE FROM eval_runs WHERE id=%s", (run_id,))
            c.execute("DELETE FROM eval_datasets WHERE name=%s", ("pg-ds-test",))
            c.commit()
