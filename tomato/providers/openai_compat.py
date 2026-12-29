"""Generic OpenAI-compatible provider (Groq, Gemini AI-Studio compat, OpenAI).

Passthrough with model rewrite + include_usage. Gemini 3+ thought
signatures (Phase 9.2): the compat endpoint returns
tool_calls[].extra_content.google.thought_signature and rejects later
requests whose history contains a function call without one. Calls the
model itself signed round-trip unchanged through this gateway; calls from
OTHER providers/models (e.g. a Groq answer in a cheapest-policy failover
chain) carry no signature — for those, Gemini documents the placeholder
"skip_thought_signature_validator", which we fill in on Gemini-bound
requests only (see fill_missing_thought_signatures).
"""
import copy

import httpx
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import AsyncIterator

from .base import ModelInfo, Provider, ProviderError


def _retry_after(value: str | None) -> float | None:
    """Parse a Retry-After header (delta-seconds or HTTP-date).

    Never raises — a malformed header must not mask the upstream error
    itself (this helper is called while constructing a ProviderError).
    """
    if not value:
        return None
    try:
        return max(0.0, float(value))
    except (TypeError, ValueError):
        pass
    try:
        when = parsedate_to_datetime(value)
        if when is not None:
            if when.tzinfo is None:
                when = when.replace(tzinfo=timezone.utc)
            return max(0.0, (when - datetime.now(timezone.utc)).total_seconds())
    except Exception:  # noqa: BLE001 - header parsing must never raise
        pass
    return None


GEMINI_SIGNATURE_PLACEHOLDER = "skip_thought_signature_validator"


def _is_gemini_endpoint(name: str, base_url: str) -> bool:
    """Gemini's AI-Studio compat endpoint only — other OpenAI-compatible
    servers should not receive (and may reject) the extra_content field."""
    return ("gemini" in (name or "").lower()
            or "generativelanguage.googleapis.com" in (base_url or "").lower())


def _signature_of(tool_call) -> str | None:
    if not isinstance(tool_call, dict):
        return None
    ec = tool_call.get("extra_content")
    if isinstance(ec, dict):
        google = ec.get("google")
        if isinstance(google, dict) and google.get("thought_signature"):
            return google["thought_signature"]
    return tool_call.get("thought_signature") or None


def fill_missing_thought_signatures(payload: dict) -> dict:
    """Give every unsigned assistant tool_call the Gemini placeholder
    signature (Phase 9.2). Copy-on-write: returns the SAME payload object
    when nothing is missing, and never mutates the caller's dict. Real
    signatures (and any other extra_content keys) are preserved verbatim;
    only calls with no signature at all — typically tool calls produced by
    a different provider earlier in a failover chain — get the placeholder
    Google documents for exactly that case."""
    messages = payload.get("messages")
    if not isinstance(messages, list):
        return payload
    if not any(isinstance(m, dict)
               and any(isinstance(tc, dict) and not _signature_of(tc)
                       for tc in (m.get("tool_calls") or []))
               for m in messages):
        return payload
    out = dict(payload)
    out["messages"] = copy.deepcopy(messages)
    for m in out["messages"]:
        if not isinstance(m, dict):
            continue
        for tc in m.get("tool_calls") or []:
            if isinstance(tc, dict) and not _signature_of(tc):
                ec = tc.get("extra_content")
                ec = dict(ec) if isinstance(ec, dict) else {}
                google = ec.get("google")
                google = dict(google) if isinstance(google, dict) else {}
                google["thought_signature"] = GEMINI_SIGNATURE_PLACEHOLDER
                ec["google"] = google
                tc["extra_content"] = ec
    return out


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
        if _is_gemini_endpoint(self.name, self.base_url):
            out = fill_missing_thought_signatures(out)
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
            snippet = resp.content[:300].decode("utf-8", "ignore")
            raise ProviderError(f"{self.name} HTTP {resp.status_code}: {snippet}",
                                resp.status_code, retry_after=_retry_after(resp.headers.get("retry-after")))
        try:
            return resp.json()
        except ValueError as e:  # non-JSON 200 body: fail this attempt, not the request
            snippet = resp.content[:200].decode("utf-8", "ignore")
            raise ProviderError(f"{self.name} invalid JSON response: {snippet}", 502) from e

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
