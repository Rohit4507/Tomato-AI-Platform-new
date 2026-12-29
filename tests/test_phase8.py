"""Phase 8: judge (read-only viewer) token, cache burst guard, spoken-digit
PII, cost-per-correct evals, cache calibration, demo seeder, docs.

Ideas adapted from competitor gateways and rewritten against this codebase
(no competitor code copied — those repos are unlicensed).
"""
import asyncio
import importlib.util
import subprocess
import sys
import time
from pathlib import Path

from fastapi.testclient import TestClient

from tomato.cache import HashEmbedder, SemanticCache
from tomato.config import Settings
from tomato.evals import _summarize
from tomato.main import create_app
from tomato.pii import Redactor

ROOT = Path(__file__).resolve().parent.parent
ADMIN = {"Authorization": "Bearer test-admin"}
VIEWER = {"Authorization": "Bearer judge-ro"}


def make_client(**kw):
    settings = Settings(eval_hooks_enabled=True, mock_enabled=True,
                        embedder="hash", admin_token="test-admin",
                        viewer_token="judge-ro", **kw)
    return TestClient(create_app(settings=settings))


# ---------------------------------------------------------------- judge token
def test_viewer_token_readonly_access():
    c = make_client()
    assert c.get("/health").json()["viewer_enabled"] is True
    for path in ("/admin/teams", "/admin/console", "/admin/prompts",
                 "/admin/eval-datasets", "/admin/eval-runs",
                 "/admin/metrics/overview", "/admin/traces", "/admin/shadow"):
        r = c.get(path, headers=VIEWER)
        assert r.status_code == 200, (path, r.text[:200])
    # MCP tools are read-only aggregates: viewer may call them.
    r = c.post("/mcp", headers=VIEWER,
               json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
    assert r.status_code == 200 and r.json()["result"]["tools"]


def test_viewer_token_cannot_mutate():
    c = make_client()
    r = c.post("/admin/teams", headers=VIEWER, json={"name": "sneaky"})
    assert r.status_code == 403 and r.json()["error"]["code"] == "read_only_token"
    assert c.patch("/admin/teams/t1", headers=VIEWER, json={"rpm": 5}).status_code == 403
    assert c.post("/admin/teams/t1/revoke", headers=VIEWER).status_code == 403
    assert c.post("/admin/prompts/refund-triage/promote", headers=VIEWER,
                  json={"version": 1}).status_code == 403
    # admin token keeps full access
    assert c.post("/admin/teams", headers=ADMIN, json={"name": "ok"}).status_code == 200


def test_viewer_token_disabled_unless_configured():
    settings = Settings(eval_hooks_enabled=True, mock_enabled=True, embedder="hash",
                        admin_token="test-admin")  # viewer_token=None default
    c = TestClient(create_app(settings=settings))
    assert c.get("/health").json()["viewer_enabled"] is False
    r = c.get("/admin/teams", headers={"Authorization": "Bearer judge-ro"})
    assert r.status_code == 401


# -------------------------------------------------------------- burst guard
class SlowEmbedder:
    name = "slow"
    dim = 4

    def embed(self, texts):
        time.sleep(0.4)
        return [[1.0, 0.0, 0.0, 0.0] for _ in texts]


def test_cache_burst_guard_skips_excess_embeds():
    async def run():
        cache = SemanticCache(SlowEmbedder(), max_embed_inflight=2)
        body = {"temperature": 0}
        await cache.store("t1", "auto", "hello order 101", body,
                          {"choices": [{"message": {"content": "hi"}}]})
        started = time.perf_counter()
        results = await asyncio.gather(*(
            cache.lookup("t1", "auto", f"unique question {i} xyz", body,
                         embed_timeout_s=5.0)
            for i in range(12)))
        elapsed = time.perf_counter() - started
        # admitted: 2 concurrent embeds (~0.4s); the other 10 skip instantly
        assert elapsed < 1.2, elapsed
        assert all(status == "miss" for status, _ in results)
        stats = cache.stats("t1")
        assert stats["embed_skipped"] == 10, stats
        # exact hits never touch the embedder, guard or not
        status, _resp = await cache.lookup("t1", "auto", "hello order 101", body)
        assert status == "hit_exact"
    asyncio.run(run())


# ------------------------------------------------------------- spoken PII
def test_spoken_digit_phones_redacted_and_restored():
    cases = [
        "call me nau aath saat chaar paanch chhe teen do ek shunya please",
        "my number is nine eight seven six five four three two one zero",
        "मेरा नंबर नौ आठ सात छह पाँच चार तीन दो एक शून्य है",
        "double seven double seven double seven double seven double seven",
    ]
    for text in cases:
        r = Redactor()
        out = r.redact(text)
        assert "[[PHONE_1]]" in out and "nau" not in out and "nine" not in out, out
        assert r.restore(out) == text


def test_spoken_email_and_counting_not_redacted():
    r = Redactor()
    out = r.redact("write to rahul dot kumar at gmail dot com soon")
    assert out == "write to [[EMAIL_1]] soon" and r.restore(out).startswith("write to rahul")
    calm = Redactor().redact("one two three four five six seven eight nine is a counting song")
    assert "one two three" in calm


# ------------------------------------------------------- eval cost-per-correct
def test_eval_cost_per_correct():
    def cell(passed, cost):
        return {"prompt": "p@1", "model": "m", "passed": passed,
                "error": None, "latency_ms": 10, "cost_micro_inr": cost,
                "total_tokens": 5}
    summary = _summarize([cell(True, 1000), cell(False, 1000), cell(True, 2000)])
    g = summary["by_prompt_model"][0]
    assert g["passed"] == 2 and g["cost_per_correct_micro_inr"] == 2000.0
    none_g = _summarize([cell(False, 500)])["by_prompt_model"][0]
    assert none_g["cost_per_correct_micro_inr"] is None


# ------------------------------------------------------------------ calibration
def _load_script(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / "scripts" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_cache_calibration_no_guarded_false_hits():
    mod = _load_script("calibrate_cache")
    report = mod.evaluate(mod.PAIRS, threshold=0.60, embedder=HashEmbedder())
    assert report["guarded_false_hits"] == 0, report["details"]
    assert report["similarity_only_false_hits"] >= 5   # guard is doing real work
    assert report["paraphrase_hits"] >= 1


def test_seed_demo_script_help():
    r = subprocess.run([sys.executable, str(ROOT / "scripts" / "seed_demo.py"), "--help"],
                       capture_output=True, text=True, timeout=60)
    assert r.returncode == 0 and "--base-url" in r.stdout


# ----------------------------------------------------------------------- docs
def test_submission_docs_exist_and_contract_current():
    for rel in ("docs/IMPLEMENTATION_PLAN.md", "docs/DEPLOY_RENDER.md", "docs/SUBMISSION.md"):
        p = ROOT / rel
        assert p.exists() and len(p.read_text(encoding="utf-8")) > 400, rel
    contracts = (ROOT / "contracts" / "README.md").read_text(encoding="utf-8")
    assert "TraceRecord" in contracts and "will live here" not in contracts
    ci = ROOT / ".github" / "workflows" / "ci.yml"
    assert ci.exists() and "pytest -q" in ci.read_text(encoding="utf-8")
