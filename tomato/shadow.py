"""Shadow traffic (G3): mirror requests to a candidate model in the
background — the user only ever sees the primary response — and record
how the shadow answer compares (agreement, similarity, latency, cost).

Shadow runs never block or fail the primary request: they execute as a
fire-and-forget task after the response is committed, with their own
timeout. Streaming responses are not shadowed (documented v1 limit).
"""
import re
import time
from collections import deque
from dataclasses import dataclass, field


def jaccard(a: str, b: str) -> float:
    wa = set(re.findall(r"[a-z0-9]+", (a or "").lower()))
    wb = set(re.findall(r"[a-z0-9]+", (b or "").lower()))
    if not wa and not wb:
        return 1.0
    if not wa or not wb:
        return 0.0
    return len(wa & wb) / len(wa | wb)


@dataclass
class ShadowRecord:
    request_id: str
    team_id: str
    primary_model: str
    shadow_model: str
    ts: float = field(default_factory=time.time)
    agreement: bool = False
    similarity: float = 0.0
    primary_ms: int = 0
    shadow_ms: int = 0
    shadow_cost_micro_inr: int = 0
    error: str | None = None

    def to_dict(self) -> dict:
        return {"request_id": self.request_id, "team_id": self.team_id,
                "primary_model": self.primary_model, "shadow_model": self.shadow_model,
                "ts": self.ts, "agreement": self.agreement,
                "similarity": round(self.similarity, 4),
                "primary_ms": self.primary_ms, "shadow_ms": self.shadow_ms,
                "shadow_cost_micro_inr": self.shadow_cost_micro_inr,
                "error": self.error}


def summarize_shadow(records: list[ShadowRecord]) -> dict:
    groups: dict = {}
    for r in records:
        k = (r.primary_model, r.shadow_model)
        g = groups.setdefault(k, {"primary_model": k[0], "shadow_model": k[1],
                                  "comparisons": 0, "agreements": 0, "errors": 0,
                                  "_sim": [], "_lat": [], "shadow_cost_micro_inr": 0})
        g["comparisons"] += 1
        if r.agreement:
            g["agreements"] += 1
        if r.error:
            g["errors"] += 1
        else:
            g["_sim"].append(r.similarity)
            g["_lat"].append(r.shadow_ms)
        g["shadow_cost_micro_inr"] += r.shadow_cost_micro_inr or 0
    out = []
    for g in groups.values():
        sims = g.pop("_sim")
        lats = g.pop("_lat")
        scored = g["comparisons"] - g["errors"]
        out.append({**g,
                    "agreement_rate": round(g["agreements"] / scored, 4) if scored else None,
                    "avg_similarity": round(sum(sims) / len(sims), 4) if sims else None,
                    "avg_shadow_latency_ms": round(sum(lats) / len(lats), 1) if lats else None})
    return {"comparisons": len(records), "by_pair": out}


class MemoryShadowStore:
    def __init__(self, capacity: int = 1000):
        self._records: deque[ShadowRecord] = deque(maxlen=capacity)

    async def record(self, rec: ShadowRecord) -> None:
        self._records.append(rec)

    async def recent(self, limit: int = 50) -> list[dict]:
        return [r.to_dict() for r in list(self._records)[::-1][:limit]]

    async def summary(self) -> dict:
        return summarize_shadow(list(self._records))

    async def count(self) -> int:
        return len(self._records)
