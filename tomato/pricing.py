"""Token/cost estimation. Money is integer micro-INR (1 INR = 1,000,000 uINR).
Estimate pattern (gowtham): cap output at 512 tokens + 10% headroom, so a huge
max_tokens cannot lock up 10x the real cost for other requests."""
import math

from .providers.base import ModelInfo


def estimate_tokens_in(body: dict) -> int:
    total = 0
    for m in body.get("messages", []) or []:
        if not isinstance(m, dict):
            continue
        c = m.get("content", "")
        if isinstance(c, list):
            text = " ".join(p.get("text", "") if isinstance(p, dict) else str(p) for p in c)
        else:
            text = str(c)
        total += max(1, math.ceil(len(text) / 4)) + 4
    return max(1, total)


def estimate_micro_inr(model: ModelInfo, tokens_in: int, max_out: int | None, usd_inr: float) -> int:
    out_cap = min(max_out or 512, 512)
    usd = (tokens_in * model.price_in + out_cap * model.price_out) / 1e6
    return int(math.ceil(usd * usd_inr * 1_000_000 * 1.10))


def cost_micro_inr(model: ModelInfo, usage: dict | None, usd_inr: float) -> int:
    """Actual cost from provider-reported usage (settle step)."""
    if not usage:
        return 0
    pin = int(usage.get("prompt_tokens") or 0)
    pout = int(usage.get("completion_tokens") or 0)
    usd = (pin * model.price_in + pout * model.price_out) / 1e6
    return int(math.ceil(usd * usd_inr * 1_000_000))
