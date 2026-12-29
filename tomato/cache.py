"""Exact + semantic response cache (M4), entity-guarded.

Design (patterns rewritten from Prahari's entity-fingerprint idea and the
Pr1ncePS/gowtham cache namespaces; no code copied):
- Lookup happens AFTER admission reserve; a hit settles at 0 cost.
- Exact hit: SHA-256 over (team, route, canonical messages, sampling params).
- Semantic hit: embedding cosine >= team threshold AND the *entity
  fingerprint* matches exactly — amounts bound to currency+scale
  (₹5,000 == 5000 rupees, != $500), bare numbers, ids, negation words and
  script. The embedding only *recalls* candidates; the fingerprint decides.
  This is what stops "₹500 refund?" serving the cached "₹5000" answer.
- Never cached / never served: tools in request, temperature > 0,
  PII-bearing requests, chaos requests, truncated or schema-failed
  responses (callers enforce the last two via skip_reason / store args).
- Per-team namespace: no cross-team serving, ever.
- Embedding runs in a thread with a hard timeout; on timeout the semantic
  lookup is skipped for that request (exact still works). Slow embedder
  must never delay the hot path.

Embedders: FastEmbed local model (default, offline), hashed n-gram
embedder (tests / fallback — lexical only), or an OpenAI-compatible
embeddings API when configured.
"""
import asyncio
import hashlib
import logging
import json
import math
import re
import time
from dataclasses import dataclass, field

from .pii import normalize_digits

log = logging.getLogger("tomato.cache")

# --------------------------------------------------------------------------
# entity fingerprint
# --------------------------------------------------------------------------
_SCALE = {"k": 1_000, "thousand": 1_000, "lakh": 100_000, "crore": 10_000_000,
          "million": 1_000_000, "mn": 1_000_000, "b": 1_000_000_000}
_CUR = {"₹": "INR", "rs": "INR", "rs.": "INR", "inr": "INR", "rupee": "INR",
        "rupees": "INR", "$": "USD", "usd": "USD", "dollar": "USD", "dollars": "USD"}
_NEGATIONS = {
    "not", "no", "never", "cannot", "can't", "cant", "don't", "dont", "won't",
    "wont", "isn't", "isnt", "aren't", "arent", "shouldn't", "shouldnt",
    "without", "none", "neither", "nor", "hardly", "barely", "n't", "non",
    "mat", "mana", "nahin", "nahi",  # Hindi / Hinglish polarity words
}
# Words carrying a negating/opposite prefix (unpaid vs paid, ineligible vs
# eligible): the whole word becomes a fingerprint token whenever a
# recognizable prefix is present, so prefixed antonyms can never collide
# with their base words ("non-refundable" tokenizes to non+refundable,
# caught by neg:non; "nonrefundable"/"unpaid" are caught here).
_PREFIXES = ("non", "anti", "un", "in", "im", "dis")
# Directional / comparative / scope words: "above ₹500" must never serve
# the cached answer for "below ₹500" even though amounts match.
_SCOPE = {
    "above", "below", "before", "after", "over", "under", "more", "less",
    "increase", "increased", "decrease", "decreased", "inside", "outside",
    "open", "closed", "eligible", "ineligible", "refundable", "paid",
}
_AMOUNT = re.compile(
    r"(?P<c1>₹|\$|rs\.?|inr|usd)?\s*"
    r"(?P<num>\d[\d,]*(?:\.\d+)?)\s*"
    r"(?P<scale>thousand|lakh|crore|million|k|mn|b)?\s*"
    r"(?P<c2>rupees?|dollars?|inr|usd)?", re.IGNORECASE)
_ID = re.compile(r"\b(?P<id>[a-z]{1,5}[-_]?\d{4,})\b")
_NUMBER = re.compile(r"\d[\d,]*(?:\.\d+)?")
_WORD = re.compile(r"[a-z']+")


def _minor(amount: float) -> int:
    return int(round(amount * 100))


def entities(text: str) -> frozenset[str]:
    """Safety fingerprint tokens for a piece of text (lowercased input ok)."""
    norm = normalize_digits(text).lower()
    out: set[str] = set()
    consumed: list[tuple[int, int]] = []

    def taken(s: int, e: int) -> bool:
        return any(s < ce and e > cs for cs, ce in consumed)

    for m in _ID.finditer(norm):
        out.add("id:" + re.sub(r"[-_]", "", m.group("id")))
        consumed.append(m.span())

    for m in _AMOUNT.finditer(norm):
        if taken(m.start(), m.end()):
            continue
        num_s = m.group("num")
        try:
            value = float(num_s.replace(",", ""))
        except ValueError:
            continue
        scale = _SCALE.get((m.group("scale") or "").lower(), 1)
        cur = _CUR.get((m.group("c1") or "").lower()) or \
            _CUR.get((m.group("c2") or "").lower())
        if (m.group("scale") or "").lower() in ("lakh", "crore") and not cur:
            cur = "INR"
        tail = norm[m.end():m.end() + 1]
        if cur or m.group("scale"):
            out.add(f"amt:{cur or '?'}{_minor(value * scale)}")
        elif tail == "%":
            out.add(f"pct:{_minor(value)}")
        else:
            out.add(f"num:{_minor(value) if value != int(value) else int(value)}")
        consumed.append(m.span())

    for w in _WORD.findall(norm):
        if w in _NEGATIONS:
            out.add(f"neg:{w}")
        if w in _SCOPE:
            out.add(f"scope:{w}")
        for pre in _PREFIXES:
            if w.startswith(pre) and len(w) - len(pre) >= 4:
                out.add(f"pfx:{w}")
                break
    if re.search(r"[\u0900-\u097F]", text):   # Devanagari script present
        out.add("script:deva")
    return frozenset(out)


def fingerprint(text: str) -> str:
    joined = "|".join(sorted(entities(text)))
    return hashlib.sha256(joined.encode()).hexdigest()[:16]


# --------------------------------------------------------------------------
# embedders
# --------------------------------------------------------------------------
def _l2norm(v: list[float]) -> list[float]:
    n = math.sqrt(sum(x * x for x in v)) or 1.0
    return [x / n for x in v]


def cosine(a: list[float], b: list[float]) -> float:
    if not a or not b or len(a) != len(b):
        return 0.0
    return sum(x * y for x, y in zip(a, b))  # both sides L2-normalised


class HashEmbedder:
    """Deterministic hashed word/char n-grams. Lexical — recall only;
    the entity fingerprint is the correctness layer on top."""
    name = "hash-ngram"
    dim = 384

    def embed(self, texts: list[str]) -> list[list[float]]:
        out = []
        for text in texts:
            norm = normalize_digits(text).lower()
            words = re.findall(r"[a-z0-9]+", norm)
            feats = list(words)
            feats += [f"{words[i]} {words[i + 1]}" for i in range(len(words) - 1)]
            padded = f"  {norm}  "
            feats += [padded[i:i + 4] for i in range(len(padded) - 3)]
            v = [0.0] * self.dim
            for f in feats:
                h = int(hashlib.md5(f.encode()).hexdigest()[:8], 16)
                v[h % self.dim] += 1.0 if (h >> 8) & 1 else -1.0
            out.append(_l2norm(v))
        return out


class FastEmbedEmbedder:
    """Local ONNX embeddings via fastembed (MiniLM default, 384-dim)."""
    def __init__(self, model: str = "sentence-transformers/all-MiniLM-L6-v2"):
        self._model_name = model
        self._model = None
        self.name = f"fastembed:{model}"
        self.dim = 384
        import threading
        self._lock = threading.Lock()   # one load, serial embeds (thread-safe)

    def _load(self):
        if self._model is None:
            with self._lock:
                if self._model is None:
                    from fastembed import TextEmbedding
                    self._model = TextEmbedding(model_name=self._model_name)
        return self._model

    def embed(self, texts: list[str]) -> list[list[float]]:
        model = self._load()
        with self._lock:
            return [_l2norm(list(map(float, v))) for v in model.embed(list(texts))]


class ApiEmbedder:
    """OpenAI-compatible /embeddings endpoint (sync httpx, runs in thread)."""
    def __init__(self, base_url: str, api_key: str, model: str):
        self._base, self._key, self._model = base_url.rstrip("/"), api_key, model
        self.name = f"api:{model}"
        self.dim = 0

    def embed(self, texts: list[str]) -> list[list[float]]:
        import httpx
        r = httpx.post(f"{self._base}/embeddings",
                       headers={"Authorization": f"Bearer {self._key}"},
                       json={"model": self._model, "input": texts}, timeout=10)
        r.raise_for_status()
        data = sorted(r.json()["data"], key=lambda d: d["index"])
        out = [_l2norm([float(x) for x in d["embedding"]]) for d in data]
        if out:
            self.dim = len(out[0])
        return out


def make_embedder(settings) -> object:
    kind = (getattr(settings, "embedder", "fastembed") or "fastembed").lower()
    if kind == "hash":
        return HashEmbedder()
    if kind == "api" and getattr(settings, "openai_api_key", None):
        return ApiEmbedder("https://api.openai.com/v1", settings.openai_api_key,
                           "text-embedding-3-small")
    try:
        import fastembed  # noqa: F401
        return FastEmbedEmbedder(getattr(settings, "embedding_model",
                                         "sentence-transformers/all-MiniLM-L6-v2"))
    except Exception:   # embedder must never break startup
        return HashEmbedder()


# --------------------------------------------------------------------------
# cache core
# --------------------------------------------------------------------------
def messages_to_text(messages) -> str:
    parts = []
    for m in messages or []:
        if not isinstance(m, dict):
            continue
        content = m.get("content")
        if isinstance(content, str):
            text = content
        elif isinstance(content, list):
            text = " ".join(p.get("text", "") for p in content
                            if isinstance(p, dict) and isinstance(p.get("text"), str))
        else:
            text = ""
        parts.append(f"{m.get('role', 'user')}: {text}")
    return "\n".join(parts)


def skip_reason(body: dict, had_pii: bool, chaos: set[str]) -> str | None:
    """Why this request must bypass cache entirely (None = cacheable)."""
    if chaos:
        return "chaos"
    if had_pii:
        return "pii"
    if body.get("tools"):
        return "tools"
    temp = body.get("temperature")
    if temp is not None and float(temp) != 0.0:
        return "temperature"
    return None


@dataclass
class CacheEntry:
    key: str
    fp: str
    vector: list[float] | None
    response: dict
    created_at: float
    ttl_s: float


@dataclass
class _TeamStats:
    hits_exact: int = 0
    hits_semantic: int = 0
    misses: int = 0
    stores: int = 0
    embed_skipped: int = 0        # burst guard skipped the semantic lookup
    bypasses: dict = field(default_factory=dict)


class SemanticCache:
    def __init__(self, embedder, default_ttl_s: float = 3600,
                 default_threshold: float = 0.92, max_per_namespace: int = 5000,
                 clock=time.time, max_embed_inflight: int = 2,
                 persistence=None):
        self.embedder = embedder
        self.default_ttl_s = default_ttl_s
        self.default_threshold = default_threshold
        self.max_per_namespace = max_per_namespace
        # Burst guard: cap concurrent embedding lookups. The local FastEmbed
        # embedder serializes behind a lock, so under a 50-way burst every
        # request used to queue for ~10-400ms of embed time (measured p95
        # 464ms). With a cap of 2, admitted lookups proceed and the rest
        # skip straight to the provider (exact hits unaffected) — overhead
        # stays bounded, and stats().embed_skipped proves it happened.
        self.max_embed_inflight = max(1, int(max_embed_inflight))
        # Optional write-through persistence (Phase 9, pgstore.
        # PostgresCachePersistence): entries survive restarts and are
        # hydrated back into this in-memory index at startup. Lookup hot
        # path is unchanged — persistence only runs on store/load.
        self.persistence = persistence
        self._embed_inflight = 0
        self._clock = clock
        self._exact: dict[tuple[str, str], dict[str, CacheEntry]] = {}
        self._vectors: dict[tuple[str, str], list[CacheEntry]] = {}
        self._stats: dict[str, _TeamStats] = {}

    # -- internals ------------------------------------------------------------
    def _stat(self, team_id: str) -> _TeamStats:
        return self._stats.setdefault(team_id, _TeamStats())

    def _exact_key(self, team_id: str, route_key: str, text: str, body: dict) -> str:
        canon = json.dumps({
            "team": team_id, "route": route_key, "text": text,
            "temperature": body.get("temperature"), "top_p": body.get("top_p"),
            "max_tokens": body.get("max_tokens") or body.get("max_completion_tokens"),
        }, sort_keys=True, ensure_ascii=False)
        return hashlib.sha256(canon.encode()).hexdigest()

    def _live(self, entry: CacheEntry) -> bool:
        return self._clock() < entry.created_at + entry.ttl_s

    async def _embed_one(self, text: str, timeout_s: float,
                         team_id: str | None = None) -> list[float] | None:
        if self._embed_inflight >= self.max_embed_inflight:
            if team_id is not None:
                self._stat(team_id).embed_skipped += 1
            return None
        self._embed_inflight += 1
        try:
            vecs = await asyncio.wait_for(
                asyncio.to_thread(self.embedder.embed, [text]), timeout=timeout_s)
            return vecs[0] if vecs else None
        except Exception:   # timeout / embedder down: semantic is best-effort
            return None
        finally:
            self._embed_inflight -= 1

    # -- public API -------------------------------------------------------------
    async def lookup(self, team_id: str, route_key: str, text: str, body: dict,
                     threshold: float | None = None,
                     embed_timeout_s: float = 2.0) -> tuple[str, dict | None]:
        """Returns (status, response|None): hit_exact|hit_semantic|miss."""
        ns = (team_id, route_key)
        key = self._exact_key(team_id, route_key, text, body)
        entry = self._exact.get(ns, {}).get(key)
        if entry is not None and self._live(entry):
            self._stat(team_id).hits_exact += 1
            return "hit_exact", json.loads(json.dumps(entry.response))
        fp = fingerprint(text)
        vec = await self._embed_one(text, embed_timeout_s, team_id)
        if vec is not None:
            thr = self.default_threshold if threshold is None else threshold
            best, best_sim = None, -1.0
            for cand in list(self._vectors.get(ns, [])):
                if cand.vector is None or cand.fp != fp or not self._live(cand):
                    continue
                sim = cosine(vec, cand.vector)
                if sim > best_sim:
                    best, best_sim = cand, sim
            if best is not None and best_sim >= thr:
                self._stat(team_id).hits_semantic += 1
                return "hit_semantic", json.loads(json.dumps(best.response))
        self._stat(team_id).misses += 1
        return "miss", None

    async def store(self, team_id: str, route_key: str, text: str, body: dict,
                    response: dict, ttl_s: float | None = None,
                    embed_timeout_s: float = 2.0) -> None:
        ns = (team_id, route_key)
        key = self._exact_key(team_id, route_key, text, body)
        vec = await self._embed_one(text, embed_timeout_s, team_id)
        entry = CacheEntry(key=key, fp=fingerprint(text), vector=vec,
                           response=json.loads(json.dumps(response)),
                           created_at=self._clock(),
                           ttl_s=self.default_ttl_s if ttl_s is None else ttl_s)
        bucket = self._exact.setdefault(ns, {})
        old = bucket.get(key)
        if old is not None and old in self._vectors.get(ns, []):
            self._vectors[ns].remove(old)
        bucket[key] = entry
        vecs = self._vectors.setdefault(ns, [])
        vecs.append(entry)
        while len(vecs) > self.max_per_namespace:   # evict oldest first
            victim = vecs.pop(0)
            bucket.pop(victim.key, None)
        self._stat(team_id).stores += 1
        if self.persistence is not None:
            try:
                await asyncio.to_thread(self.persistence.save, {
                    "team_id": team_id, "route_key": route_key, "exact_key": key,
                    "embedder": getattr(self.embedder, "name", "") or "",
                    "fingerprint": entry.fp, "vector": entry.vector,
                    "response": entry.response, "created_at": entry.created_at,
                    "ttl_s": entry.ttl_s})
            except Exception as e:  # noqa: BLE001 — persistence must never fail a response
                log.warning("cache persistence save failed (non-fatal): %s", e)

    async def load_persisted(self) -> int:
        """Hydrate in-memory indexes from the persistent store (Phase 9).
        Expired entries are skipped; per-namespace cap evicts oldest first.
        Returns the number of live entries loaded."""
        if self.persistence is None:
            return 0
        records = await asyncio.to_thread(self.persistence.load_all)
        # Embedder safety (Phase 9.1): exact hits are embedder-independent
        # (key is a text hash), but semantic vectors are only comparable
        # within the embedder that produced them — mismatched entries
        # hydrate for exact hits only, never into the vector index.
        current_emb = getattr(self.embedder, "name", "") or ""
        loaded = 0
        for rec in records or []:
            try:
                entry = CacheEntry(
                    key=rec["exact_key"], fp=rec.get("fingerprint", ""),
                    vector=rec.get("vector"), response=rec["response"],
                    created_at=float(rec["created_at"]), ttl_s=float(rec.get("ttl_s") or 3600))
            except Exception:  # noqa: BLE001 — one bad row must not block boot hydration
                continue
            if not self._live(entry):
                continue
            ns = (rec["team_id"], rec["route_key"])
            bucket = self._exact.setdefault(ns, {})
            old = bucket.get(entry.key)
            if old is not None and old in self._vectors.get(ns, []):
                self._vectors[ns].remove(old)
            bucket[entry.key] = entry
            rec_emb = rec.get("embedder") or ""
            if not rec_emb or not current_emb or rec_emb == current_emb:
                vecs = self._vectors.setdefault(ns, [])
                vecs.append(entry)
                while len(vecs) > self.max_per_namespace:
                    victim = vecs.pop(0)
                    bucket.pop(victim.key, None)
            loaded += 1
        if loaded:
            log.info("semantic cache hydrated %s persisted entries", loaded)
        return loaded

    def note_bypass(self, team_id: str, reason: str) -> None:
        st = self._stat(team_id)
        st.bypasses[reason] = st.bypasses.get(reason, 0) + 1

    def stats(self, team_id: str | None = None) -> dict:
        def one(st: _TeamStats) -> dict:
            total = st.hits_exact + st.hits_semantic + st.misses + sum(st.bypasses.values())
            served = st.hits_exact + st.hits_semantic
            return {"hits_exact": st.hits_exact, "hits_semantic": st.hits_semantic,
                    "misses": st.misses, "stores": st.stores,
                    "embed_skipped": st.embed_skipped,
                    "bypasses": dict(st.bypasses),
                    "hit_rate": round(served / total, 4) if total else 0.0}
        if team_id is not None:
            return one(self._stat(team_id))
        agg = _TeamStats()
        for st in self._stats.values():
            agg.hits_exact += st.hits_exact
            agg.hits_semantic += st.hits_semantic
            agg.misses += st.misses
            agg.stores += st.stores
            agg.embed_skipped += st.embed_skipped
            for k, v in st.bypasses.items():
                agg.bypasses[k] = agg.bypasses.get(k, 0) + v
        return one(agg)

    def size(self) -> int:
        return sum(len(v) for v in self._vectors.values())
