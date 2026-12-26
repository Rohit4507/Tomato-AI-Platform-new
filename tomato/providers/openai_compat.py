"""Generic OpenAI-compatible provider (Groq, Gemini AI-Studio compat, OpenAI).
Phase 1: passthrough with model rewrite + include_usage. Field whitelisting,
thought-signature handling and buffered schema replay land in Phase 2/3."""
import httpx
from typing import AsyncIterator

from .base import ModelInfo, Provider, ProviderError


class OpenAICompatProvider(Provider):
    def __init__(self, name: str, base_url: str, api_key: str, models: list[ModelInfo]):
        self.name = name
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.models = models

    def _payload(self, model: str, payload: dict, stream: bool) -> dict:
        out = {k: v for k, v in payload.items() if k not in ("prompt", "tomato")}
        out["model"] = model
        out["stream"] = stream
        if stream:
            out["stream_options"] = {"include_usage": True}
        return out

    def _headers(self) -> dict:
        return {"Authorization": f"Bearer {self.api_key}", "Content-Type": "application/json"}

    def _url(self) -> str:
        return f"{self.base_url}/chat/completions"

    async def complete(self, model: str, payload: dict) -> dict:
        try:
            async with httpx.AsyncClient(timeout=60) as client:
                resp = await client.post(self._url(), json=self._payload(model, payload, False),
                                         headers=self._headers())
        except httpx.HTTPError as e:
            raise ProviderError(f"{self.name} transport error: {e}", 502) from e
        if resp.status_code != 200:
            raise ProviderError(f"{self.name} HTTP {resp.status_code}: {resp.text[:300]}",
                                resp.status_code, retry_after=_retry_after(resp.headers.get("retry-after")))
        return resp.json()

    async def stream(self, model: str, payload: dict) -> AsyncIterator[bytes]:
        try:
            async with httpx.AsyncClient(timeout=120) as client:
                async with client.stream("POST", self._url(),
                                         json=self._payload(model, payload, True),
                                         headers=self._headers()) as resp:
                    if resp.status_code != 200:
                        body = await resp.aread()
                        raise ProviderError(
                            f"{self.name} HTTP {resp.status_code}: {body[:300]!r}", resp.status_code)
                    async for chunk in resp.aiter_bytes():
                        if chunk:
                            yield chunk
        except ProviderError:
            raise
        except httpx.HTTPError as e:
            raise ProviderError(f"{self.name} transport error: {e}", 502) from e
