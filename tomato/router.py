"""Routing policies + per-deployment health (Peak-EWMA TTFT) + retry budget.

Policies:
- cheapest: lowest estimated blended cost for this request shape.
- fastest: lowest Peak-EWMA TTFT * (inflight + 1) per deployment.
- best_quality: highest catalog quality prior (evals can update priors later).
Known model/provider names go first, then policy order (vendor-diverse-ish by
construction of the catalog); unknown/`auto` models use the team policy.
"""
import math
import random
import re
import time
from collections import deque
from dataclasses import dataclass, field

from .breaker import BreakerSet
from .pricing import estimate_micro_inr
from .providers.base import ModelInfo, Provider

TAU_S = 10.0  # Peak-EWMA decay


def parse_chaos(header_value: str | None) -> set[str]:
    """X-Tomato-Chaos: fail-provider=groq | groq,gemini | groq|gemini (';'/'&' separated directives ok)."""
    if not header_value:
        return set()
    out: set[str] = set()
    for part in re.split(r"[;&]", header_value):
        k, sep, v = part.partition("=")
        if sep and k.strip().lower().replace("_", "-") in ("fail-provider", "fail-providers"):
            out.update(x.strip().lower() for x in re.split(r"[,|]", v) if x.strip())
    return out


def chaos_matches(provider_name: str, model_id: str, chaos: set[str]) -> bool:
    if not chaos:
        return False
    return (provider_name.lower() in chaos or model_id.lower() in chaos
            or model_id.split("/")[0].lower() in chaos)


@dataclass
class DeployHealth:
    ewma_ttft_ms: float
    last: float = field(default_factory=time.monotonic)
    inflight: int = 0

    def observe(self, ttft_ms: float) -> None:
        now = time.monotonic()
        w = math.exp(-(now - self.last) / TAU_S)
        self.last = now
        if ttft_ms > self.ewma_ttft_ms:
            self.ewma_ttft_ms = ttft_ms          # peak: snap up immediately
        else:
            self.ewma_ttft_ms = self.ewma_ttft_ms * w + ttft_ms * (1 - w)

    def score(self) -> float:
        return self.ewma_ttft_ms * (self.inflight + 1)


class RetryBudget:
    """Caps retries at ~20% of recent requests (10s window, floor 100) so
    retries cannot amplify an outage (gowtham pattern)."""

    def __init__(self):
        self._reqs: deque = deque()
        self._retries: deque = deque()

    def _trim(self, dq, now):
        while dq and now - dq[0] > 10:
            dq.popleft()

    def note_request(self):
        self._reqs.append(time.monotonic())

    def try_spend(self) -> bool:
        now = time.monotonic()
        self._trim(self._reqs, now)
        self._trim(self._retries, now)
        if len(self._retries) < max(100, 0.2 * len(self._reqs)):
            self._retries.append(now)
            return True
        return False


class Router:
    def __init__(self, usd_inr: float = 85.0, breaker_clock=time.monotonic,
                 breaker_backend=None):
        self.usd_inr = usd_inr
        self.health: dict[tuple[str, str], DeployHealth] = {}
        # breaker_backend (Phase 9): optional Redis probe-claim backend
        # making open/probe decisions cluster-authoritative; None = local.
        self.breakers = BreakerSet(clock=breaker_clock, backend=breaker_backend)
        self.retry_budgets: dict[str, RetryBudget] = {}

    def deploy_health(self, provider: Provider, model: ModelInfo) -> DeployHealth:
        key = (provider.name, model.id)
        h = self.health.get(key)
        if h is None:
            h = self.health[key] = DeployHealth(float(model.prior_ttft_ms))
        return h

    def retry_budget(self, provider_name: str) -> RetryBudget:
        rb = self.retry_budgets.get(provider_name)
        if rb is None:
            rb = self.retry_budgets[provider_name] = RetryBudget()
        return rb

    def _sort(self, entries, policy: str, tokens_in: int, max_out: int | None):
        if policy == "best_quality":
            return sorted(entries, key=lambda e: (-e[1].quality_rank, e[1].price_rank))
        if policy == "fastest":
            return sorted(entries, key=lambda e: self.deploy_health(e[0], e[1]).score())
        return sorted(entries, key=lambda e: (
            estimate_micro_inr(e[1], tokens_in, max_out, self.usd_inr), e[1].price_rank))

    @staticmethod
    def _mock_last(entries: list[tuple[Provider, ModelInfo]]):
        """Mock is a last-resort candidate for auto/policy routing.

        Its price/TTFT are 0/~0, so without this it would win `cheapest` and
        `fastest` forever and real providers would never serve `auto`
        requests (general QnA would get canned mock echoes). Explicit
        `mock`/`mock-1` requests still head the list (handled by caller);
        with only mock configured behaviour is unchanged.
        """
        real = [e for e in entries if e[0].name.lower() != "mock"]
        mock = [e for e in entries if e[0].name.lower() == "mock"]
        return real + mock if real else entries

    @staticmethod
    def chaos_first(candidates, chaos: set[str]):
        """Promote chaos-named candidates to the front (stable).

        Chaos is an explicit per-request failure injection: the named
        provider must be *attempted* (recorded as a chaos attempt) and then
        failed over, even if policy routing would not have picked it first
        (e.g. mock demoted to last-resort for `auto`).
        """
        if not chaos:
            return candidates
        hit = [c for c in candidates if chaos_matches(c[0].name, c[1].id, chaos)]
        rest = [c for c in candidates if c not in hit]
        return hit + rest

    def candidates(self, requested_model: str | None, providers: list[Provider],
                   policy: str = "cheapest", tokens_in: int = 64,
                   max_out: int | None = None) -> list[tuple[Provider, ModelInfo]]:
        entries = [(p, m) for p in providers for m in p.models]
        ordered = self._sort(entries, policy, tokens_in, max_out)
        if not requested_model or requested_model == "auto":
            return self._mock_last(ordered)
        req_low = requested_model.lower()
        # Exact model-id match first: ids like Groq's "openai/gpt-oss-20b"
        # contain another provider's name as prefix and must not be routed
        # to that provider by the head-match below.
        exact_any = [e for e in ordered if e[1].id.lower() == req_low]
        if exact_any:
            return exact_any + [e for e in ordered if e not in exact_any]
        head = req_low.split("/")[0]
        for p in providers:
            if p.name.lower() == head:
                mine = [e for e in ordered if e[0] is p]
                exact = [e for e in mine if e[1].id.lower() == req_low]
                first = exact or mine
                return first + self._mock_last([e for e in ordered if e not in first])
        exact = [e for e in ordered if e[1].id.lower() == req_low]
        if exact:
            return exact + self._mock_last([e for e in ordered if e not in exact])
        return self._mock_last(ordered)  # unknown model -> team policy (required contract)


# Backwards-compatible helper (Phase 1 signature).
def order_candidates(requested_model, providers, policy="cheapest"):
    return Router().candidates(requested_model, providers, policy)
