"""Phase 1 contract tests: eval hooks, OpenAI shape, SSE, tools, chaos fallback, auth."""
import json

from fastapi.testclient import TestClient

from tomato.config import Settings
from tomato.main import create_app
from tomato.providers import MockProvider


def make_client(providers=None) -> TestClient:
    settings = Settings(eval_hooks_enabled=True, mock_enabled=True)
    return TestClient(create_app(settings=settings, providers=providers))


def get_key(client, **kw) -> str:
    r = client.post("/api/eval/team", json=kw)
    assert r.status_code == 200, r.text
    return r.json()["api_key"]


def chat(client, key, **kw):
    body = {"model": "auto", "messages": [{"role": "user", "content": "hello"}]}
    body.update(kw)
    return client.post("/v1/chat/completions", json=body,
                         headers={"Authorization": f"Bearer {key}"})


def test_eval_hooks_shape_and_providers():
    c = make_client()
    key = get_key(c, rpm=30, budget_inr=5, blocked_topics=["crypto"])
    assert key.startswith("tmt_")
    r = c.get("/api/eval/providers")
    assert r.status_code == 200
    assert r.json()["providers"] == ["mock"]


def test_eval_hooks_disabled_returns_404():
    c = TestClient(create_app(settings=Settings(eval_hooks_enabled=False)))
    assert c.post("/api/eval/team", json={}).status_code == 404
    assert c.get("/api/eval/providers").status_code == 404


def test_chat_nonstream_auto_and_unknown_model():
    c = make_client()
    key = get_key(c)
    r = chat(c, key)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["object"] == "chat.completion"
    assert body["choices"][0]["message"]["content"]
    assert body["usage"]["total_tokens"] > 0
    assert r.headers["x-tomato-provider"] == "mock"
    # unknown model name routes by policy instead of erroring (required contract)
    assert chat(c, key, model="no-such-model-xyz").status_code == 200


def test_chat_streaming_sse_done_and_usage():
    c = make_client()
    key = get_key(c)
    r = chat(c, key, stream=True, stream_options={"include_usage": True})
    assert r.status_code == 200
    text = r.text
    assert "data: [DONE]" in text
    assert '"content"' in text
    assert '"usage"' in text  # final usage chunk


def test_tool_call_mock():
    c = make_client()
    key = get_key(c)
    tools = [{"type": "function", "function": {"name": "lookup_order",
              "description": "lookup", "parameters": {"type": "object",
              "properties": {"order_id": {"type": "string"}}}}}]
    r = chat(c, key, messages=[{"role": "user",
                                "content": "refund my order TMT-1002 please"}],
             tools=tools)
    assert r.status_code == 200, r.text
    msg = r.json()["choices"][0]["message"]
    assert msg["tool_calls"][0]["function"]["name"] == "lookup_order"
    assert "TMT-1002" in msg["tool_calls"][0]["function"]["arguments"]


def test_chaos_falls_back_to_next_provider():
    providers = [MockProvider("mock-a", "mock-a-1"), MockProvider("mock-b", "mock-b-1")]
    c = make_client(providers)
    key = get_key(c)
    r = c.post("/v1/chat/completions",
               json={"model": "auto", "messages": [{"role": "user", "content": "hi"}]},
               headers={"Authorization": f"Bearer {key}",
                        "X-Tomato-Chaos": "fail-provider=mock-a"})
    assert r.status_code == 200, r.text
    assert r.headers["x-tomato-provider"] == "mock-b"
    assert r.headers["x-tomato-fallback"] == "true"
    # streaming chaos too
    r = c.post("/v1/chat/completions",
               json={"model": "auto", "stream": True,
                     "messages": [{"role": "user", "content": "hi"}]},
               headers={"Authorization": f"Bearer {key}",
                        "X-Tomato-Chaos": "fail-provider=mock-a"})
    assert r.status_code == 200
    assert "Mock response" in r.text and "[DONE]" in r.text


def test_invalid_key_401_and_blocked_topic_400():
    c = make_client()
    r = chat(c, "tmt_wrong")
    assert r.status_code == 401
    assert r.json()["error"]["code"] == "invalid_api_key"

    key = get_key(c, blocked_topics=["crypto"])
    r = chat(c, key, messages=[{"role": "user", "content": "tell me about crypto trading"}])
    assert r.status_code == 400
    assert r.json()["error"]["code"] == "blocked_topic"


def test_models_list_includes_auto():
    c = make_client()
    ids = [m["id"] for m in c.get("/v1/models").json()["data"]]
    assert "auto" in ids and "mock-1" in ids
