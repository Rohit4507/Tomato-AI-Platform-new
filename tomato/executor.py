"""Fallback executor: walks candidates, retries once with jittered backoff,
falls back on retryable/health failures, fails fast on client errors, skips
breaker-open providers (panic mode: tries them again as a last resort).
Chaos-injected failures are recorded as attempts but NEVER touch the breaker
and are never retried — the chaos header exists to exercise this failover.

Streaming: fallback is possible until the first chunk arrives (start_stream
returns only after a first chunk); after that the caller is committed.
"""
import asyncio
import random
import time
from dataclasses import dataclass, field
from typing import AsyncIterator, Awaitable, Callable

import httpx

from .providers.base import ModelInfo, Provider, ProviderError
from .router import Router, chaos_matches


@dataclass
class Attempt:
    provider: str
    model: str
    outcome: str            # succeeded | failed | chaos | circuit_open | client_error | hard_disabled
    status: int | None = None
    error: str | None = None
    ms: float = 0.0


@dataclass
class Report:
    attempts: list[Attempt] = field(default_factory=list)
    served_provider: Provider | None = None
    served_model: ModelInfo | None = None
    upstream_ms: float = 0.0

    @property
    def used_fallback(self) -> bool:
        return any(a.outcome != "succeeded" for a in self.attempts)

    @property
    def attempt_count(self) -> int:
        return len(self.attempts)  # successful attempt is appended like any other


class ClientError(Exception):
    """Provider said the request itself is wrong (4xx): no retry, no fallback."""

    def __init__(self, err: ProviderError, report: Report):
        super().__init__(err.message)
        self.err = err
        self.report = report


class AllProvidersFailed(Exception):
    def __init__(self, report: Report, last_error: Exception | None):
        super().__init__(f"all providers failed: {last_error}")
        self.report = report
        self.last_error = last_error


class Executor:
    def __init__(self, router: Router, settings, sleep=asyncio.sleep, jitter=random.uniform):
        self.router = router
        self.settings = settings
        self.sleep = sleep
        self.jitter = jitter

    # ------------------------------------------------------------------ API
    async def complete(self, candidates, body: dict, chaos: set[str]) -> tuple[dict, Report]:
        async def call(provider, mi, timeout_s):
            started = time.perf_counter()
            resp = await provider.complete(mi.id, body)
            return resp, (time.perf_counter() - started) * 1000

        report = Report()
        result = await self._run(candidates, chaos, call, report, stream=False)
        return result, report

    async def start_stream(self, candidates, body: dict, chaos: set[str]) -> tuple[bytes, AsyncIterator[bytes], Report]:
        async def call(provider, mi, timeout_s):
            started = time.perf_counter()
            agen = provider.stream(mi.id, body)
            fc_timeout = min(timeout_s, self.settings.first_chunk_timeout_s)
            try:
                first = await asyncio.wait_for(agen.__anext__(), timeout=fc_timeout)
            except StopAsyncIteration as e:
                raise ProviderError(f"{provider.name} stream ended before any data", 502) from e
            except asyncio.TimeoutError as e:
                await agen.aclose()
                raise ProviderError(f"{provider.name} no first chunk in time", 504) from e
            ttft = (time.perf_counter() - started) * 1000
            return (first, agen), ttft

        report = Report()
        first, agen = await self._run(candidates, chaos, call, report, stream=True)
        return first, agen, report

    # -------------------------------------------------------------- internals
    async def _run(self, candidates, chaos, call, report: Report, stream: bool):
        skipped: list[tuple[Provider, ModelInfo]] = []
        last_error: Exception | None = None
        for idx, (provider, mi) in enumerate(candidates):
            if chaos_matches(provider.name, mi.id, chaos):
                report.attempts.append(Attempt(provider.name, mi.id, "chaos",
                                               status=503, error="chaos header"))
                last_error = ProviderError(f"chaos: {provider.name} forced to fail", 503)
                continue
            timeout_s = (self.settings.nonlast_attempt_timeout_s
                         if idx < len(candidates) - 1 else self.settings.attempt_timeout_s)
            try:
                result, ms = await self._try_candidate(provider, mi, call, timeout_s, gated=True, report=report)
            except ClientError:
                raise
            if result is not None:
                report.upstream_ms += ms
                return result
            last_error = report.attempts[-1].error if report.attempts else last_error
            if report.attempts and report.attempts[-1].outcome == "circuit_open":
                skipped.append((provider, mi))

        # Panic mode: every candidate failed or was breaker-open — try the
        # breaker-open ones anyway rather than fail a request a recovering
        # vendor might still serve (chaos providers are NOT retried: the
        # header says they must fail for this request).
        for provider, mi in skipped:
            try:
                result, ms = await self._try_candidate(
                    provider, mi, call, self.settings.attempt_timeout_s, gated=False, report=report)
            except ClientError:
                raise
            if result is not None:
                report.upstream_ms += ms
                return result
        raise AllProvidersFailed(report, last_error)

    async def _try_candidate(self, provider, mi, call, timeout_s, gated: bool, report: Report):
        breaker = self.router.breakers.get(provider.name)
        health = self.router.deploy_health(provider, mi)
        health.inflight += 1
        was_half_open = gated and breaker.snapshot()["state"] == "half_open"
        try:
            for retry_no in range(2):  # initial try + at most 1 retry
                if gated and not breaker.allow():
                    report.attempts.append(Attempt(provider.name, mi.id, "circuit_open"))
                    return None, 0.0
                started = time.perf_counter()
                err: ProviderError | None = None
                try:
                    result, ms = await asyncio.wait_for(call(provider, mi, timeout_s), timeout=timeout_s)
                except asyncio.TimeoutError:
                    err = ProviderError(f"{provider.name} attempt timed out", 504)
                    result, ms = None, (time.perf_counter() - started) * 1000
                except ProviderError as e:
                    err = e
                    result, ms = None, (time.perf_counter() - started) * 1000
                except httpx.HTTPError as e:
                    err = ProviderError(f"{provider.name} transport error: {e}", 502)
                    result, ms = None, (time.perf_counter() - started) * 1000
                except asyncio.CancelledError:
                    raise
                except Exception as e:  # noqa: BLE001 - a provider bug must fail over, not 500
                    err = ProviderError(
                        f"{provider.name} unexpected error: {type(e).__name__}: {e}", 502)
                    result, ms = None, (time.perf_counter() - started) * 1000

                if err is None:
                    health.observe(ms)
                    breaker.record(True)
                    report.attempts.append(Attempt(provider.name, mi.id, "succeeded",
                                                   status=200, ms=round(ms, 1)))
                    report.served_provider = provider
                    report.served_model = mi
                    return result, ms

                # ---- failure classification ----
                outcome = "failed"
                if err.client_error:
                    outcome = "client_error"
                elif err.hard:
                    outcome = "hard_disabled"
                report.attempts.append(Attempt(provider.name, mi.id, outcome,
                                               status=err.status, error=err.message[:300],
                                               ms=round(ms, 1)))
                if err.client_error:
                    breaker.release()  # never wedge a half-open probe on a bad request
                    raise ClientError(err, report)
                if err.hard:
                    breaker.record_hard_failure()
                    return None, ms
                if err.health:
                    breaker.record(False)
                else:
                    breaker.release()  # 404 etc: no breaker penalty, free the probe slot
                if err.model_only:
                    return None, ms
                # retryable? (not on a timeout, not on a probe, budget permitting,
                # and Retry-After <= 2s — a longer wait means fall back instead)
                if (retry_no == 0 and not was_half_open and err.retryable
                        and not (err.status == 504)
                        and (err.retry_after is None or err.retry_after <= 2)
                        and self.router.retry_budget(provider.name).try_spend()):
                    wait = err.retry_after if err.retry_after is not None else \
                        self.jitter(0, min(1.5, 0.1 * (2 ** retry_no)))
                    await self.sleep(wait)
                    continue
                return None, ms
            return None, 0.0
        finally:
            health.inflight -= 1
