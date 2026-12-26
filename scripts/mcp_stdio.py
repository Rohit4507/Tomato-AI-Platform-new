#!/usr/bin/env python3
"""Stdio MCP shim: forwards newline-delimited JSON-RPC from stdin to the
gateway's POST /mcp endpoint, so MCP clients that speak stdio (e.g.
Claude Desktop) can use the Tomato tools.

Env: TOMATO_GATEWAY_URL (default http://127.0.0.1:8080),
     TOMATO_ADMIN_TOKEN (default dev-admin-token).
Example MCP client config:
  {"mcpServers": {"tomato": {"command": "python3", "args": ["scripts/mcp_stdio.py"],
                              "env": {"TOMATO_ADMIN_TOKEN": "..."}}}}
"""
import json
import os
import sys

import httpx

BASE = os.getenv("TOMATO_GATEWAY_URL", "http://127.0.0.1:8080").rstrip("/")
TOKEN = os.getenv("TOMATO_ADMIN_TOKEN", "dev-admin-token")


def main():
    with httpx.Client(timeout=30) as client:
        for line in sys.stdin:
            line = line.strip()
            if not line:
                continue
            try:
                payload = json.loads(line)
            except ValueError:
                continue
            try:
                r = client.post(BASE + "/mcp", json=payload,
                                headers={"Authorization": f"Bearer {TOKEN}"})
                if r.status_code == 202:
                    continue            # notification: no response
                sys.stdout.write(r.text + "\n")
                sys.stdout.flush()
            except Exception as e:  # noqa: BLE001
                err = {"jsonrpc": "2.0", "id": payload.get("id"),
                       "error": {"code": -32603, "message": f"shim error: {e}"}}
                sys.stdout.write(json.dumps(err) + "\n")
                sys.stdout.flush()


if __name__ == "__main__":
    main()
