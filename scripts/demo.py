#!/usr/bin/env python3
"""Build dashboard-demo.html: the real admin UI with sample data injected.

The actual admin UI (tomato/static/admin.html) talks to the live gateway.
This demo copy intercepts fetch() calls to /admin/* and /agent/* and answers
with realistic sample JSON, so the full dashboard can be viewed anywhere
(e.g. a file preview) without a running server. Run: python3 scripts/build_dashboard_demo.py
"""
import pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent
src = (ROOT / "tomato" / "static" / "admin.html").read_text(encoding="utf-8")

WRAPPER = r"""
<script>
/* DEMO MODE: sample data injected by scripts/build_dashboard_demo.py */
(function () {
  try { localStorage.setItem("__t", "1"); localStorage.removeItem("__t"); }
  catch (e) {
    var mem = {};
    try { Object.defineProperty(window, "localStorage", { configurable: true, value: {
      getItem: function (k) { return k in mem ? mem[k] : null; },
      setItem: function (k, v) { mem[k] = String(v); },
      removeItem: function (k) { delete mem[k]; } } }); } catch (e2) {}
  }
  var NOW = Date.now() / 1000;
  var TRACES = [
    {request_id:"req_9f2ac41bd7", ts:NOW-42, team_id:"team_acme", provider:"groq", model:"llama-3.3-70b", status:200, latency_ms:1180, overhead_ms:3, total_tokens:412, cost_micro_inr:18500, cache_status:"miss", ab_bucket:null, prompt_id:"refund-triage", prompt_version:2, attempts:1, error_code:null, prompt_preview:"customer asks refund for order..."},
    {request_id:"req_51be07c3a9", ts:NOW-130, team_id:"team_acme", provider:"gemini", model:"gemini-2.5-flash", status:200, latency_ms:640, overhead_ms:2, total_tokens:288, cost_micro_inr:640, cache_status:"hit_semantic", ab_bucket:"B", prompt_id:"support-reply", prompt_version:1, attempts:1, error_code:null, prompt_preview:"hello, how do I reset..."},
    {request_id:"req_c37d90e214", ts:NOW-305, team_id:"team_globex", provider:"groq", model:"llama-3.1-8b-instant", status:200, latency_ms:210, overhead_ms:1, total_tokens:96, cost_micro_inr:210, cache_status:"miss", ab_bucket:null, prompt_id:null, prompt_version:null, attempts:1, error_code:null, prompt_preview:"summarise this paragraph..."},
    {request_id:"req_82aa10f69b", ts:NOW-512, team_id:"team_acme", provider:"groq", model:"llama-3.3-70b", status:503, latency_ms:3015, overhead_ms:4, total_tokens:0, cost_micro_inr:0, cache_status:"bypass", ab_bucket:null, prompt_id:null, prompt_version:null, attempts:2, error_code:"all_providers_failed", prompt_preview:"translate this to hindi..."},
    {request_id:"req_1d5e77b0c4", ts:NOW-890, team_id:"team_initech", provider:"mock", model:"mock-1", status:200, latency_ms:12, overhead_ms:1, total_tokens:15, cost_micro_inr:0, cache_status:"hit_exact", ab_bucket:"A", prompt_id:"refund-triage", prompt_version:2, attempts:0, error_code:null, prompt_preview:"refund for a broken item..."},
    {request_id:"req_77f0c2d831", ts:NOW-1400, team_id:"team_globex", provider:"gemini", model:"gemini-2.5-flash", status:200, latency_ms:720, overhead_ms:3, total_tokens:331, cost_micro_inr:715, cache_status:"miss", ab_bucket:"B", prompt_id:"support-reply", prompt_version:1, attempts:1, error_code:null, prompt_preview:"where is my invoice..."},
    {request_id:"req_3b91e5a6d2", ts:NOW-2100, team_id:"team_initech", provider:"groq", model:"llama-3.1-8b-instant", status:429, latency_ms:2, overhead_ms:2, total_tokens:0, cost_micro_inr:0, cache_status:"bypass", ab_bucket:null, prompt_id:null, prompt_version:null, attempts:0, error_code:"rate_limit_exceeded", prompt_preview:"bulk request burst..."}
  ];
  var TEAMS = [
    {name:"Acme Support", id:"team_acme", rpm:600, budget_inr:5000, policy:"cheapest", shadow_model:"gemini-2.5-flash", ab_model:"llama-3.3-70b", ab_percent:20, api_key_prefix:"tmt_a91f…"},
    {name:"Globex Docs", id:"team_globex", rpm:300, budget_inr:2000, policy:"fastest", shadow_model:null, ab_model:null, ab_percent:0, api_key_prefix:"tmt_77c2…"},
    {name:"Initech QA", id:"team_initech", rpm:120, budget_inr:null, policy:"best_quality", shadow_model:null, ab_model:null, ab_percent:0, api_key_prefix:"tmt_0be4…"}
  ];
  var OVERVIEW = {
    window_s: 86400, generated_at: NOW, requests: 1284, errors: 23, error_rate: 0.0179,
    latency_ms: {p50: 812, p95: 2340, p99: 2980, avg: 1050},
    overhead_ms: {p50: 2, p95: 3, p99: 5, avg: 2.4},
    total_cost_micro_inr: 412580000, total_tokens: 1912044, fallbacks: 14,
    cache: {hit_exact: 231, hit_semantic: 204, miss: 810, bypass: 39, hit_rate: 0.34},
    by_team: [
      {team_id:"team_acme", requests:842, errors:15, total_tokens:1288400, total_cost_micro_inr:256400000},
      {team_id:"team_globex", requests:296, errors:6, total_tokens:452120, total_cost_micro_inr:118900000},
      {team_id:"team_initech", requests:146, errors:2, total_tokens:171524, total_cost_micro_inr:37280000}
    ],
    by_provider: [
      {provider:"groq", requests:812, error_rate:0.021, avg_latency_ms:1040, p95_latency_ms:2410, total_cost_micro_inr:301200000},
      {provider:"gemini", requests:388, error_rate:0.015, avg_latency_ms:980, p95_latency_ms:2105, total_cost_micro_inr:111380000},
      {provider:"mock", requests:84, error_rate:0.0, avg_latency_ms:18, p95_latency_ms:44, total_cost_micro_inr:0}
    ],
    by_ab_bucket: [
      {bucket:"A", requests:640, total_cost_micro_inr:201000000},
      {bucket:"B", requests:162, total_cost_micro_inr:55400000}
    ]
  };
  var PROMPTS = {prompts: {
    "refund-triage": {production: 2, versions: [
      {version:1, description:"v1 — basic refund triage", variables:["customer_name","order_summary"]},
      {version:2, description:"v2 — adds empathy + ₹5000 escalation rule", variables:["customer_name","order_summary","tone"]}]},
    "support-reply": {production: 1, versions: [
      {version:1, description:"default support reply", variables:["question"]}]}
  }};
  var EVALRUN = {id:"run_demo1", status:"completed", dataset:"refund-smoke", summary:{by_prompt_model:[
    {prompt:"refund-triage@1", model:"mock-1", accuracy:0.0, errors:2, avg_latency_ms:14, p95_latency_ms:22, total_cost_micro_inr:0},
    {prompt:"refund-triage@2", model:"mock-1", accuracy:1.0, errors:0, avg_latency_ms:15, p95_latency_ms:24, total_cost_micro_inr:0},
    {prompt:"refund-triage@2", model:"gemini-2.5-flash", accuracy:1.0, errors:0, avg_latency_ms:640, p95_latency_ms:910, total_cost_micro_inr:1850}
  ]}};
  function route(path, opts) {
    var p = path.split("?")[0], m = ((opts && opts.method) || "GET").toUpperCase();
    if (p === "/admin/metrics/overview") return OVERVIEW;
    if (p === "/admin/traces") return {traces: TRACES};
    if (p.indexOf("/admin/traces/") === 0) {
      var id = p.split("/").pop();
      var t = TRACES.filter(function (x) { return x.request_id === id; })[0];
      return {trace: t || TRACES[0]};
    }
    if (p === "/admin/teams" && m === "GET") return {teams: TEAMS};
    if (p === "/admin/teams" && m === "POST") return {api_key: "tmt_demo_new_key_do_not_use", team_id: "team_demo"};
    if (p.slice(-5) === "/keys") return {api_key: "tmt_demo_rotated_key_do_not_use"};
    if (p.slice(-7) === "/revoke") return {revoked: true};
    if (p.indexOf("/admin/teams/") === 0) return {updated: true};
    if (p === "/admin/prompts" && m === "GET") return PROMPTS;
    if (p === "/admin/prompts" && m === "POST") {
      var b = {}; try { b = JSON.parse((opts && opts.body) || "{}"); } catch (e) {}
      return {prompt: {id: b.id || "demo-prompt", version: 3}};
    }
    if (p.indexOf("/promote") > -1) return {promoted: true};
    if (p === "/admin/eval-datasets") return {datasets: [{name: "refund-smoke", cases: 12}, {name: "pii-hindi", cases: 8}]};
    if (p.indexOf("/admin/eval-runs") === 0) return {run: EVALRUN};
    if (p === "/admin/shadow") return {summary: {comparisons: 42, by_pair: [
      {primary_model: "llama-3.3-70b", shadow_model: "gemini-2.5-flash", comparisons: 42, agreements: 36, errors: 1,
       shadow_cost_micro_inr: 185000, agreement_rate: 0.857, avg_similarity: 0.91, avg_shadow_latency_ms: 640}]}, recent: []};
    if (p === "/agent/conversations") return {conversation_id: "conv_demo1", outcome: "refund_issued",
      reply: "Sorry about the damage — a refund of ₹999 has been issued to your original payment method (ref rfnd_demo123).",
      order_id: "TMT-1001", trace_request_ids: ["req_9f2ac41bd7", "req_51be07c3a9"],
      action_detail: "refund issued rfnd_demo123 · ₹999"};
    return {};
  }
  var realFetch = window.fetch ? window.fetch.bind(window) : null;
  window.fetch = function (input, opts) {
    try {
      var path = (typeof input === "string") ? input : input.url;
      if (path.indexOf("/admin") === 0 || path.indexOf("/agent") === 0 || path.indexOf("/mcp") === 0) {
        var data = route(path, opts || {});
        return Promise.resolve({ok: true, status: 200,
          text: function () { return Promise.resolve(JSON.stringify(data)); },
          json: function () { return Promise.resolve(data); }});
      }
    } catch (e) {}
    return realFetch ? realFetch(input, opts) : Promise.reject(new Error("offline"));
  };
})();
</script>
"""

BANNER = ('<div style="background:#e8442e;color:#fff;font-weight:700;text-align:center;'
          'padding:8px;font-size:13px">DEMO MODE — ye sample data hai, sirf dashboard ka look dekhne ke liye. '
          'Asli dashboard: server ka /admin-ui path (LIVE PREVIEW me).</div>')

html = src.replace("<body>", "<body>\n" + BANNER, 1)
html = html.replace('<script>\n"use strict";', WRAPPER + '\n<script>\n"use strict";', 1)
out = ROOT / "dashboard-demo.html"
out.write_text(html, encoding="utf-8")
print(f"wrote {out} ({len(html)} bytes)")
