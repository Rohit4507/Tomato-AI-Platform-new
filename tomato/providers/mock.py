"""Deterministic mock provider: offline tests + loadtest. No keys, no spend.
Heuristics: refund/order questions with tools -> a lookup_order tool call;
tool-result messages -> a summary answer; otherwise an echo-style reply."""
import json
import re
import time
import uuid
from typing import AsyncIterator

from .base import ModelInfo, Provider


def _text_of(content) -> str:
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts = []
        for p in content:
            if isinstance(p, dict):
                parts.append(p.get("text", ""))
            elif isinstance(p, str):
                parts.append(p)
        return " ".join(x for x in parts if x)
    return ""


def _last_user_text(messages: list) -> str:
    for m in reversed(messages or []):
        if m.get("role") == "user":
            return _text_of(m.get("content", ""))
    return ""


def _estimate_usage(messages: list, completion_text: str) -> dict:
    prompt_tokens = sum(len(_text_of(m.get("content", "")).split()) + 4 for m in (messages or []))
    completion_tokens = max(1, len(completion_text.split()))
    return {"prompt_tokens": prompt_tokens, "completion_tokens": completion_tokens,
            "total_tokens": prompt_tokens + completion_tokens}


def _respond(payload: dict):
    """Returns (content:str, tool_calls:list|None)."""
    messages = payload.get("messages", []) or []
    tools = payload.get("tools") or []
    # Tool result came back -> summarise it (agent-loop step 2).
    for m in reversed(messages):
        if m.get("role") == "tool":
            body = _text_of(m.get("content", ""))[:240]
            return (f"Based on the tool result ({m.get('name', 'tool')}): {body}. "
                    "I can now complete the refund step."), None
    text = _last_user_text(messages)
    low = text.lower()
    if tools and ("refund" in low or "order" in low):
        m = re.search(r"TMT-\d+", text)
        args = {"order_id": m.group(0) if m else "TMT-1001"}
        return "", [{
            "id": "call_" + uuid.uuid4().hex[:12],
            "type": "function",
            "function": {"name": "lookup_order", "arguments": json.dumps(args)},
        }]
    # Echo includes the system prompt too, so prompt-registry/eval demos can
    # prove which template version actually reached the model.
    system = ""
    for m in messages:
        if m.get("role") == "system":
            system = _text_of(m.get("content", ""))
            break
    echo = text[:300]
    if system:
        echo += f" | system: {system[:400]}"
    return f"Mock response to: {echo}", None


class MockProvider(Provider):
    def __init__(self, name: str = "mock", model_id: str = "mock-1"):
        self.name = name
        self.models = [ModelInfo(id=model_id, provider=name, price_rank=0, quality_rank=0,
                                 price_in=0.0, price_out=0.0, prior_ttft_ms=5)]

    async def complete(self, model: str, payload: dict) -> dict:
        content, tool_calls = _respond(payload)
        msg = {"role": "assistant", "content": content or None}
        if tool_calls:
            msg["tool_calls"] = tool_calls
        return {
            "id": "chatcmpl-mock-" + uuid.uuid4().hex[:12],
            "object": "chat.completion",
            "created": int(time.time()),
            "model": model,
            "choices": [{"index": 0, "message": msg,
                         "finish_reason": "tool_calls" if tool_calls else "stop"}],
            "usage": _estimate_usage(payload.get("messages", []), content or "tool call"),
        }

    async def stream(self, model: str, payload: dict) -> AsyncIterator[bytes]:
        content, tool_calls = _respond(payload)
        cid = "chatcmpl-mock-" + uuid.uuid4().hex[:12]
        created = int(time.time())

        def chunk(delta: dict, finish=None, usage=None) -> bytes:
            obj = {"id": cid, "object": "chat.completion.chunk", "created": created,
                   "model": model,
                   "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}
            if usage is not None:
                obj["usage"] = usage
            return f"data: {json.dumps(obj)}\n\n".encode()

        yield chunk({"role": "assistant", "content": ""})
        if tool_calls:
            tc = tool_calls[0]
            args = tc["function"]["arguments"]
            yield chunk({"tool_calls": [{"index": 0, "id": tc["id"], "type": "function",
                                         "function": {"name": tc["function"]["name"], "arguments": ""}}]})
            mid = max(1, len(args) // 2)
            yield chunk({"tool_calls": [{"index": 0, "function": {"arguments": args[:mid]}}]})
            yield chunk({"tool_calls": [{"index": 0, "function": {"arguments": args[mid:]}}]})
            finish, text = "tool_calls", "tool call"
        else:
            words = content.split(" ")
            for i in range(0, len(words), 3):
                piece = " ".join(words[i:i + 3])
                if i:
                    piece = " " + piece
                yield chunk({"content": piece})
            finish, text = "stop", content
        if (payload.get("stream_options") or {}).get("include_usage"):
            yield chunk({}, finish=None,
                        usage=_estimate_usage(payload.get("messages", []), text))
        yield chunk({}, finish=finish)
        yield b"data: [DONE]\n\n"
