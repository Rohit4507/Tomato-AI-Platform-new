"""JSON-schema validation + one-shot repair (M5 guardrails).

Clients may send OpenAI-style response_format:
  {"type": "json_schema", "json_schema": {"name": ..., "schema": {...}}}
Non-streaming responses are validated; on failure the gateway makes ONE
repair call (bad output + validation error fed back) and validates again.
Still invalid -> 502 schema_validation_failed. Streaming responses are not
schema-checked (cannot repair a committed stream) — documented behaviour.
"""
import json

import jsonschema
from jsonschema import validators


def response_format_schema(body: dict) -> dict | None:
    rf = body.get("response_format") if isinstance(body, dict) else None
    if not isinstance(rf, dict):
        return None
    js = rf.get("json_schema") or {}
    schema = js.get("schema") if isinstance(js, dict) else None
    return schema if isinstance(schema, dict) else None


def schema_error(schema: dict) -> str | None:
    """Is the client's schema itself well-formed? (400 at the door if not.)"""
    try:
        validator_cls = validators.validator_for(schema)
        validator_cls.check_schema(schema)
    except jsonschema.SchemaError as e:
        return f"invalid json_schema: {e.message}"
    except Exception as e:  # noqa: BLE001
        return f"invalid json_schema: {e}"
    return None


def _extract_json(content: str):
    text = (content or "").strip()
    candidates = [text]
    if text.startswith("```"):
        stripped = text.strip("`").strip()
        if stripped.lower().startswith("json"):
            stripped = stripped[4:].strip()
        candidates.append(stripped)
    start = min([i for i in (text.find("{"), text.find("[")) if i >= 0], default=-1)
    end = max(text.rfind("}"), text.rfind("]"))
    if start >= 0 and end > start:
        candidates.append(text[start:end + 1])
    last_err = None
    for cand in candidates:
        try:
            return json.loads(cand), None
        except Exception as e:  # noqa: BLE001
            last_err = e
    return None, f"response is not valid JSON: {last_err}"


def validate(content: str, schema: dict) -> tuple[bool, str]:
    """(ok, error_message). Extracts JSON from fences/prose before checking."""
    parsed, err = _extract_json(content)
    if err:
        return False, err
    validator_cls = validators.validator_for(schema)
    v = validator_cls(schema)
    errors = sorted(v.iter_errors(parsed), key=lambda e: list(e.path))
    if errors:
        e = errors[0]
        where = ".".join(str(p) for p in e.path) or "(root)"
        return False, f"JSON schema mismatch at {where}: {e.message}"
    return True, ""
