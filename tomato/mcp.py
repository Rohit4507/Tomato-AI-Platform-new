"""MCP server (bonus) — JSON-RPC 2.0 over HTTP at POST /mcp.

Read-only aggregate tools over the trace store, so an operator (or an
LLM with MCP client support) can ask "which team spent the most
yesterday?" without SQL. Auth: same Bearer admin token as /admin/*.

Protocol: MCP 2024-11-05 subset — initialize, ping, tools/list,
tools/call, notifications ignored. A stdio shim lives in scripts/.
"""
import json
import time
from datetime import datetime, timezone

PROTOCOL_VERSION = "2024-11-05"

TOOLS = [
    {"name": "top_spending_team",
     "description": "Team with the highest spend in a time window.",
     "inputSchema": {"type": "object", "properties": {
         "window": {"type": "string", "enum": ["today", "yesterday", "7d", "24h"],
                    "description": "Default 24h. today/yesterday are UTC calendar days."},
         "hours": {"type": "number", "description": "Alternative: last N hours."}}}},
    {"name": "team_spend",
     "description": "Spend, tokens, requests and errors for one team.",
     "inputSchema": {"type": "object", "properties": {
         "team_id": {"type": "string"},
         "hours": {"type": "number"}}, "required": ["team_id"]}},
    {"name": "error_rate",
     "description": "Overall error rate and request volume for a window.",
     "inputSchema": {"type": "object", "properties": {
         "hours": {"type": "number", "description": "Default 24."}}}},
    {"name": "provider_health",
     "description": "Circuit-breaker state per provider.",
     "inputSchema": {"type": "object", "properties": {}}},
    {"name": "cache_stats",
     "description": "Semantic-cache hit/miss/bypass stats (optionally per team).",
     "inputSchema": {"type": "object", "properties": {
         "team_id": {"type": "string"}}}},
    {"name": "recent_traces",
     "description": "Most recent gateway traces (optionally filtered by team).",
     "inputSchema": {"type": "object", "properties": {
         "limit": {"type": "integer", "description": "Default 10, max 100."},
         "team_id": {"type": "string"}}}},
]


def _window_ts(args: dict, now: float | None = None) -> tuple[float, str]:
    """Returns (since_epoch, label)."""
    now = time.time() if now is None else now
    hours = args.get("hours")
    if isinstance(hours, (int, float)) and hours > 0:
        return now - float(hours) * 3600, f"last {hours}h"
    window = str(args.get("window") or "24h")
    if window == "24h":
        return now - 24 * 3600, "last 24h"
    if window == "7d":
        return now - 7 * 86400, "last 7d"
    if window in ("today", "yesterday"):
        dt = datetime.fromtimestamp(now, tz=timezone.utc)
        start_today = dt.replace(hour=0, minute=0, second=0, microsecond=0).timestamp()
        if window == "today":
            return start_today, "today (UTC)"
        return start_today - 86400, "yesterday (UTC)"
    return now - 24 * 3600, "last 24h"


async def call_tool(name: str, args: dict, *, trace_store, router, cache) -> dict:
    args = args or {}
    if name == "top_spending_team":
        since, label = _window_ts(args)
        agg = await trace_store.aggregate(since)
        # yesterday needs an upper bound too
        if str(args.get("window") or "") == "yesterday" and not args.get("hours"):
            since_ts = since
            recs = await trace_store.query(limit=100000)
            day = [r for r in recs if since_ts <= float(r.get("ts") or 0) < since_ts + 86400]
            from collections import defaultdict
            spend: dict = defaultdict(lambda: {"micro": 0, "requests": 0})
            for r in day:
                spend[r["team_id"]]["micro"] += int(r.get("cost_micro_inr") or 0)
                spend[r["team_id"]]["requests"] += 1
            if not spend:
                return {"team_id": None, "window": label, "spend_micro_inr": 0,
                        "note": "no traces in window"}
            team_id, v = max(spend.items(), key=lambda kv: kv[1]["micro"])
            return {"team_id": team_id, "window": label,
                    "spend_micro_inr": v["micro"], "spend_inr": round(v["micro"] / 1e6, 4),
                    "requests": v["requests"]}
        by_team = agg["by_team"]
        if not by_team:
            return {"team_id": None, "window": label, "spend_micro_inr": 0,
                    "note": "no traces in window"}
        top = by_team[0]
        return {"team_id": top["team_id"], "window": label,
                "spend_micro_inr": top["total_cost_micro_inr"],
                "spend_inr": round(top["total_cost_micro_inr"] / 1e6, 4),
                "requests": top["requests"]}
    if name == "team_spend":
        team_id = args.get("team_id")
        if not team_id:
            raise ValueError("team_id is required")
        since, label = _window_ts(args)
        if str(args.get("window") or "") == "yesterday" and not args.get("hours"):
            since = since
            recs = [r for r in await trace_store.query(limit=100000, team_id=team_id)
                    if since <= float(r.get("ts") or 0) < since + 86400]
            from .traces import summarize_records
            agg = summarize_records(recs)
        else:
            agg = await trace_store.aggregate(since)
            agg = {"requests": 0, "errors": 0, "total_cost_micro_inr": 0,
                   "total_tokens": 0, "by_team": agg["by_team"]}
            for g in agg["by_team"]:
                if g["team_id"] == team_id:
                    agg["requests"] = g["requests"]
                    agg["errors"] = g["errors"]
                    agg["total_cost_micro_inr"] = g["total_cost_micro_inr"]
                    agg["total_tokens"] = g["total_tokens"]
                    break
        return {"team_id": team_id, "window": label,
                "requests": agg["requests"], "errors": agg["errors"],
                "spend_micro_inr": agg["total_cost_micro_inr"],
                "spend_inr": round(agg["total_cost_micro_inr"] / 1e6, 4),
                "tokens": agg["total_tokens"]}
    if name == "error_rate":
        since, label = _window_ts(args)
        agg = await trace_store.aggregate(since)
        return {"window": label, "requests": agg["requests"],
                "errors": agg["errors"], "error_rate": agg["error_rate"]}
    if name == "provider_health":
        return {"providers": router.breakers.snapshots()}
    if name == "cache_stats":
        return cache.stats(args.get("team_id"))
    if name == "recent_traces":
        limit = int(args.get("limit") or 10)
        limit = max(1, min(limit, 100))
        recs = await trace_store.query(limit=limit, team_id=args.get("team_id"))
        keys = ("request_id", "ts", "team_id", "provider", "model", "status",
                "total_tokens", "cost_micro_inr", "latency_ms", "cache_status",
                "fallback", "prompt_id", "prompt_version")
        return {"traces": [{k: r.get(k) for k in keys} for r in recs]}
    raise ValueError(f"unknown tool: {name}")


def _rpc_error(req_id, code: int, message: str) -> dict:
    return {"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": message}}


async def handle_rpc(payload: dict, *, trace_store, router, cache) -> dict | None:
    """Returns a JSON-RPC response dict, or None for notifications."""
    if not isinstance(payload, dict):
        return _rpc_error(None, -32600, "invalid request: expected object")
    method = payload.get("method")
    req_id = payload.get("id")
    params = payload.get("params") or {}
    if method is None:
        return _rpc_error(req_id, -32600, "missing method")
    if isinstance(method, str) and method.startswith("notifications/"):
        return None
    if method == "initialize":
        return {"jsonrpc": "2.0", "id": req_id, "result": {
            "protocolVersion": PROTOCOL_VERSION,
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "tomato-gateway", "version": "0.6.0"}}}
    if method == "ping":
        return {"jsonrpc": "2.0", "id": req_id, "result": {}}
    if method == "tools/list":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": TOOLS}}
    if method == "tools/call":
        name = params.get("name")
        arguments = params.get("arguments") or {}
        try:
            result = await call_tool(name, arguments, trace_store=trace_store,
                                     router=router, cache=cache)
        except ValueError as e:
            return _rpc_error(req_id, -32602, str(e))
        except Exception as e:  # noqa: BLE001
            return _rpc_error(req_id, -32603, f"internal error: {e}")
        return {"jsonrpc": "2.0", "id": req_id, "result": {
            "content": [{"type": "text", "text": json.dumps(result)}]}}
    return _rpc_error(req_id, -32601, f"method not found: {method}")
