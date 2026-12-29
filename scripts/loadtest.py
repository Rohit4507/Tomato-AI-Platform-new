#!/usr/bin/env python3
"""G2 load test: 50 concurrent streaming requests, gateway overhead p95.

Overhead = the gateway's own pre-provider time, measured server-side and
returned in the `x-tomato-overhead-ms` response header (provider latency
excluded by construction). Client-observed TTFT (first SSE line) and
total time are reported too.

Two phases, same concurrency:
  A) cache-bypass   — temperature=0.7 + unique prompts: pure gateway path
                      (auth, routing, admission, executor vs mock provider).
  B) cache-eligible — temperature=0 + unique prompts (all misses): adds the
                      semantic-cache embedding lookup to the gateway path.
Gate: BOTH phases overhead p95 < 50 ms, 0 errors (exit 1 otherwise).
Phase B is bounded by the cache burst guard (tomato/cache.py): at most
TOMATO_CACHE_MAX_EMBED_INFLIGHT (default 2) embedding lookups run at once;
the rest skip the semantic lookup, which /v1/usage reports as
cache.embed_skipped. Reproduce with:
  python3 scripts/loadtest.py --base-url http://127.0.0.1:8080 --concurrency 50

The script creates its own high-RPM team via the eval hook (server needs
ENABLE_EVAL_HOOKS=true) unless --api-key is given. The mock provider is
instant, so end-to-end times here are a floor; against real providers the
overhead column is the transferable number.
"""
import argparse
import asyncio
import json
import sys
import time
import uuid

import httpx


def percentile(values, q):
    if not values:
        return None
    vals = sorted(values)
    idx = min(len(vals) - 1, int(q * len(vals)))
    return vals[idx]


async def run_phase(client, base, key, concurrency, temperature, phase):
    nonce = uuid.uuid4().hex[:8]
    results = {"overhead_ms": [], "ttft_ms": [], "total_ms": [], "errors": 0}

    async def one(i):
        body = {"model": "auto", "stream": True, "temperature": temperature,
                "messages": [{"role": "user",
                              "content": f"loadtest {phase} request {i} {nonce} "
                                         f"{uuid.uuid4().hex[:12]}"}]}
        t0 = time.perf_counter()
        try:
            async with client.stream("POST", base + "/v1/chat/completions",
                                     json=body,
                                     headers={"Authorization": f"Bearer {key}"},
                                     timeout=60) as resp:
                if resp.status_code != 200:
                    results["errors"] += 1
                    return
                oh = resp.headers.get("x-tomato-overhead-ms")
                if oh is not None:
                    results["overhead_ms"].append(float(oh))
                ttft = None
                async for _line in resp.aiter_lines():
                    if ttft is None:
                        ttft = (time.perf_counter() - t0) * 1000
                if ttft is not None:
                    results["ttft_ms"].append(ttft)
                results["total_ms"].append((time.perf_counter() - t0) * 1000)
        except Exception:
            results["errors"] += 1

    await asyncio.gather(*(one(i) for i in range(concurrency)))
    return results


def report(label, r):
    def stats(vals):
        return (f"p50={percentile(vals, .5)} p95={percentile(vals, .95)} "
                f"p99={percentile(vals, .99)} max={max(vals) if vals else None}")
    print(f"[{label}] errors={r['errors']}")
    print(f"  gateway overhead ms : {stats(r['overhead_ms'])}")
    print(f"  client TTFT ms      : {stats([round(x,1) for x in r['ttft_ms']])}")
    print(f"  client total ms     : {stats([round(x,1) for x in r['total_ms']])}")
    return percentile(r["overhead_ms"], .95)


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default="http://127.0.0.1:8080")
    ap.add_argument("--concurrency", type=int, default=50)
    ap.add_argument("--api-key", default=None)
    args = ap.parse_args()
    base = args.base_url.rstrip("/")

    async with httpx.AsyncClient() as client:
        key = args.api_key
        if not key:
            r = await client.post(base + "/api/eval/team",
                                  json={"rpm": 100000, "cache_enabled": True})
            if r.status_code != 200:
                print(f"cannot create team (HTTP {r.status_code}); "
                      "start server with ENABLE_EVAL_HOOKS=true or pass --api-key",
                      file=sys.stderr)
                return 2
            key = r.json()["api_key"]

        print(f"loadtest: {args.concurrency} concurrent streams -> {base}")
        # (embedder reported by /health so the numbers are interpretable)
        ra = await run_phase(client, base, key, args.concurrency, 0.7, "bypass")
        p95a = report("A cache-bypass (temperature=0.7)", ra)
        rb = await run_phase(client, base, key, args.concurrency, 0.0, "eligible")
        p95b = report("B cache-eligible misses (temperature=0)", rb)

        cache_stats = {}
        try:
            u = await client.get(base + "/v1/usage",
                                 headers={"Authorization": f"Bearer {key}"})
            if u.status_code == 200:
                cache_stats = u.json().get("cache") or {}
        except Exception:  # noqa: BLE001 — stats are reporting only
            pass
        summary = {"concurrency": args.concurrency,
                   "phaseA_overhead_p95_ms": p95a, "phaseB_overhead_p95_ms": p95b,
                   "phaseA_errors": ra["errors"], "phaseB_errors": rb["errors"],
                   "cache": cache_stats}
        print("SUMMARY " + json.dumps(summary))
        ok = (p95a is not None and p95a < 50 and ra["errors"] == 0
              and p95b is not None and p95b < 50 and rb["errors"] == 0)
        print("GATE both phases overhead p95 < 50ms:", "PASS" if ok else "FAIL")
        return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
