"""Eval datasets + runner (M6).

A dataset is named cases: {id, input?, messages?, variables?, expected?}.
A run sweeps prompts × models × cases through the executor (single
candidate per cell — no fallback, so the report reflects exactly the
model+prompt under test), scores each answer, and aggregates accuracy /
latency (avg+p95) / cost per prompt×model. Runs execute in the background;
`sync: true` on the create call awaits completion (demo/test convenience).

Scorers (expected): contains | equals | regex | json_schema. No expected
-> unscored (latency/cost still recorded).
"""
import asyncio
import logging
import re
import time
import uuid

from .executor import AllProvidersFailed, ClientError
from .pii import Redactor
from .pricing import cost_micro_inr
from .prompts import render as render_prompt
from .schemas import validate as schema_validate

log = logging.getLogger("tomato.evals")


# --------------------------------------------------------------------- scoring
def score(content: str, expected) -> tuple[bool | None, str]:
    if expected is None:
        return None, "unscored"
    if isinstance(expected, str):
        expected = {"type": "contains", "value": expected}
    if not isinstance(expected, dict):
        return None, "unscored"
    typ = str(expected.get("type", "contains")).lower()
    value = expected.get("value", "")
    text = content or ""
    if typ == "contains":
        ok = str(value).lower() in text.lower()
        return ok, f"{'contains' if ok else 'missing'}: {value!r}"
    if typ == "equals":
        ok = text.strip().lower() == str(value).strip().lower()
        return ok, "equals" if ok else "not equal"
    if typ == "regex":
        try:
            ok = re.search(str(value), text, re.IGNORECASE) is not None
        except re.error as e:
            return False, f"bad regex: {e}"
        return ok, f"regex {'matched' if ok else 'no match'}"
    if typ == "json_schema":
        ok, err = schema_validate(text, value if isinstance(value, dict) else {})
        return ok, err or "json_schema ok"
    return None, f"unknown scorer {typ!r}"


# ------------------------------------------------------------------ memory store
class MemoryEvalStore:
    def __init__(self):
        self._datasets: dict[str, dict] = {}
        self._runs: dict[str, dict] = {}

    def create_dataset(self, name: str, cases: list) -> dict:
        ds = {"name": name, "cases": cases, "created_at": time.time()}
        self._datasets[name] = ds
        return ds

    def get_dataset(self, name: str) -> dict | None:
        return self._datasets.get(name)

    def list_datasets(self) -> list[dict]:
        return [{"name": d["name"], "cases": len(d["cases"]),
                 "created_at": d["created_at"]} for d in self._datasets.values()]

    def save_run(self, record: dict) -> None:
        self._runs[record["id"]] = record

    def get_run(self, run_id: str) -> dict | None:
        return self._runs.get(run_id)

    def list_runs(self) -> list[dict]:
        return [self._run_summary(r) for r in
                sorted(self._runs.values(), key=lambda r: r["created_at"], reverse=True)]

    @staticmethod
    def _run_summary(r: dict) -> dict:
        return {k: r.get(k) for k in
                ("id", "status", "dataset", "prompts", "models",
                 "created_at", "finished_at", "error")}


def new_run_id() -> str:
    return "run_" + uuid.uuid4().hex[:12]


# ------------------------------------------------------------------------ runner
def resolve_prompt_ref(registry, ref) -> tuple[str, int] | None:
    """Accepts 'id', 'id@2', {'id':..,'version':..} -> (id, version) resolved."""
    if isinstance(ref, str):
        if "@" in ref:
            pid, _, ver = ref.partition("@")
            try:
                version = int(ver)
            except ValueError:
                return None
            pv = registry.get(pid, version)
            return (pv.id, pv.version) if pv else None
        pv = registry.get(ref)
        return (pv.id, pv.version) if pv else None
    if isinstance(ref, dict) and isinstance(ref.get("id"), str):
        ver = ref.get("version")
        pv = registry.get(ref["id"], int(ver) if ver is not None else None)
        return (pv.id, pv.version) if pv else None
    return None


def _summarize(results: list[dict]) -> dict:
    groups: dict[tuple, dict] = {}
    for cell in results:
        key = (cell["prompt"], cell["model"])
        g = groups.setdefault(key, {"prompt": cell["prompt"], "model": cell["model"],
                                    "cells": 0, "scored": 0, "passed": 0, "errors": 0,
                                    "latencies": [], "total_cost_micro_inr": 0,
                                    "total_tokens": 0})
        g["cells"] += 1
        if cell.get("passed") is not None:
            g["scored"] += 1
            if cell["passed"]:
                g["passed"] += 1
        if cell.get("error"):
            g["errors"] += 1
        g["latencies"].append(cell.get("latency_ms") or 0)
        g["total_cost_micro_inr"] += cell.get("cost_micro_inr") or 0
        g["total_tokens"] += cell.get("total_tokens") or 0
    out = []
    for g in groups.values():
        lat = sorted(g.pop("latencies") or [0])
        p95 = lat[min(len(lat) - 1, int(0.95 * len(lat)))]
        cells = g["cells"]
        out.append({**g,
                    "accuracy": round(g["passed"] / g["scored"], 4) if g["scored"] else None,
                    "avg_latency_ms": round(sum(lat) / len(lat), 1),
                    "p95_latency_ms": p95,
                    "avg_cost_micro_inr": round(g["total_cost_micro_inr"] / cells, 1) if cells else 0,
                    # Cost per *correct* answer (idea adopted from a
                    # competitor's eval reports): the number that decides
                    # "which model is actually cheaper for this prompt" —
                    # a cheap model that is usually wrong costs more.
                    "cost_per_correct_micro_inr":
                        round(g["total_cost_micro_inr"] / g["passed"], 1) if g["passed"] else None})
    return {"by_prompt_model": out,
            "totals": {"cells": len(results),
                       "passed": sum(1 for c in results if c.get("passed")),
                       "scored": sum(1 for c in results if c.get("passed") is not None),
                       "errors": sum(1 for c in results if c.get("error")),
                       "total_cost_micro_inr": sum(c.get("cost_micro_inr") or 0 for c in results)}}


async def execute_run(run_id: str, *, registry, eval_store, executor, providers,
                      router, settings) -> dict:
    run = eval_store.get_run(run_id)
    if run is None:
        raise KeyError(f"eval run {run_id} not found")
    run["status"] = "running"
    eval_store.save_run(run)
    try:
        dataset = eval_store.get_dataset(run["dataset"])
        if dataset is None:
            raise ValueError(f"dataset {run['dataset']!r} not found")
        cases = dataset["cases"]

        prompt_refs = []
        for ref in run["prompts"]:
            resolved = resolve_prompt_ref(registry, ref)
            if resolved is None:
                raise ValueError(f"prompt not found: {ref!r}")
            prompt_refs.append(resolved)
        run["prompts_resolved"] = [f"{i}@{v}" for i, v in prompt_refs]

        model_targets = []   # (requested_label, provider, ModelInfo|None)
        for model_id in run["models"]:
            if model_id == "auto":
                cands = router.candidates("auto", providers, policy="cheapest")
                if cands:
                    p, mi = cands[0]
                    model_targets.append((model_id, p, mi))
                else:
                    model_targets.append((model_id, None, None))
            else:
                found = None
                for p in providers:
                    for mi in p.models:
                        if mi.id == model_id:
                            found = (p, mi)
                pd_, mi_ = found if found else (None, None)
                model_targets.append((model_id, pd_, mi_))

        sem = asyncio.Semaphore(settings.eval_concurrency)

        async def run_cell(case, prompt_id, prompt_version, model_label, provider, mi):
            async with sem:
                started = time.perf_counter()
                cell = {"case_id": case.get("id") or "", "prompt": f"{prompt_id}@{prompt_version}",
                        "model": model_label,
                        "served_model": mi.id if mi else None,
                        "provider": provider.name if provider else None,
                        "passed": None, "detail": "", "latency_ms": 0,
                        "cost_micro_inr": 0, "total_tokens": 0, "error": None}
                try:
                    if provider is None or mi is None:
                        raise ValueError(f"model not found: {model_label}")
                    pv = registry.get(prompt_id, prompt_version)
                    rendered = render_prompt(pv.template, case.get("variables") or {})
                    messages = [{"role": "system", "content": rendered}]
                    if case.get("messages"):
                        messages += list(case["messages"])
                    else:
                        messages.append({"role": "user",
                                         "content": case.get("input") or "Hello"})
                    redactor = Redactor() if settings.pii_enabled else None
                    if redactor is not None:
                        messages = redactor.redact_messages(messages)
                    body = {"model": mi.id, "messages": messages}
                    resp, _report = await executor.complete([(provider, mi)], body, set())
                    usage = resp.get("usage") or {}
                    cell["cost_micro_inr"] = int(cost_micro_inr(mi, usage, settings.usd_inr))
                    cell["total_tokens"] = int(usage.get("total_tokens") or
                                               (int(usage.get("prompt_tokens") or 0) +
                                                int(usage.get("completion_tokens") or 0)))
                    content = ""
                    try:
                        c = resp["choices"][0]["message"].get("content")
                        content = c if isinstance(c, str) else ""
                    except Exception:  # noqa: BLE001
                        content = ""
                    if redactor is not None:
                        content = redactor.restore(content)
                    cell["passed"], cell["detail"] = score(content, case.get("expected"))
                    cell["content_preview"] = content[:200]
                except (AllProvidersFailed, ClientError) as e:
                    cell["error"] = f"{type(e).__name__}: {e}"
                    cell["passed"] = False if case.get("expected") is not None else None
                except Exception as e:  # noqa: BLE001 — one bad cell never kills the run
                    cell["error"] = f"{type(e).__name__}: {e}"
                    cell["passed"] = False if case.get("expected") is not None else None
                cell["latency_ms"] = int((time.perf_counter() - started) * 1000)
                return cell

        tasks = []
        for case in cases:
            for pid, ver in prompt_refs:
                for model_label, provider, mi in model_targets:
                    tasks.append(run_cell(case, pid, ver, model_label, provider, mi))
        results = await asyncio.gather(*tasks)
        run["results"] = results
        run["summary"] = _summarize(results)
        run["status"] = "completed"
    except Exception as e:  # noqa: BLE001
        run["status"] = "failed"
        run["error"] = f"{type(e).__name__}: {e}"
        log.exception("eval run %s failed", run_id)
    run["finished_at"] = time.time()
    eval_store.save_run(run)
    return run
