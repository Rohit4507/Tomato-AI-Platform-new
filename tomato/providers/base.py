"""Provider interface + error classification.

Classification (executor relies on these flags):
- hard (401/402/403): disable provider, fall back, never retry same deployment.
- model_only (404): fall back without breaker penalty.
- retryable (429/408/5xx/transport/timeout): 1 retry (budget permitting), then fall back.
- client_error (other 4xx): request itself is wrong — fail fast, no fallback, no breaker hit.
"""
from dataclasses import dataclass
from typing import AsyncIterator


@dataclass(frozen=True)
class ModelInfo:
    id: str                   # public model id sent by clients
    provider: str             # provider name (chaos header accepts this)
    price_rank: int           # coarse rank (kept for tie-breaks)
    quality_rank: int         # higher = better
    price_in: float = 0.0     # USD per 1M prompt tokens (list-price estimates)
    price_out: float = 0.0    # USD per 1M completion tokens
    prior_ttft_ms: int = 800  # starting TTFT guess for fastest routing


class ProviderError(Exception):
    def __init__(self, message: str, status: int = 502, retry_after: float | None = None):
        super().__init__(message)
        self.message = message
        self.status = status
        self.retry_after = retry_after
        self.hard = status in (401, 402, 403)
        self.model_only = status == 404
        self.retryable = status in (408, 429) or status >= 500 or status == 0
        self.health = self.retryable or self.hard
        self.client_error = (400 <= status < 500 and not self.hard
                             and not self.model_only and status != 429)


class Provider:
    name: str = "base"
    models: list[ModelInfo] = []

    async def complete(self, model: str, payload: dict) -> dict:
        raise NotImplementedError

    async def stream(self, model: str, payload: dict) -> AsyncIterator[bytes]:
        raise NotImplementedError
        yield b""  # pragma: no cover
