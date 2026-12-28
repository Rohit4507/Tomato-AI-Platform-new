#!/usr/bin/env python3
"""Semantic-cache calibration: paraphrase recall vs wrong-answer risk.

Idea adopted from a competitor gateway's calibration practice (rewritten
here): hand-written pairs of look-alike questions, half true paraphrases
(same entities — a cache hit is correct), half near-misses (different
amount / negation / order id — a cache hit would serve a wrong answer).

For every pair we compute embedding cosine AND entity-fingerprint
equality (tomato.cache.entities). Two policies are scored:

  similarity-only : cosine >= threshold                     (unsafe)
  entity-guarded  : cosine >= threshold AND fingerprints equal (this gateway)

Exit 1 if the guarded policy ever serves a near-miss. Reproduce:

  python3 scripts/calibrate_cache.py                 # hash embedder, offline
  python3 scripts/calibrate_cache.py --threshold 0.92 --embedder fastembed

Note the hash embedder is lexical, so its cosine scale differs from the
production FastEmbed model — use it to compare *policies* on identical
embeddings, and re-run with --embedder fastembed for production numbers.
"""
import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from tomato.cache import HashEmbedder, cosine, entities  # noqa: E402

# (question_a, question_b, same_meaning)
PAIRS = [
    # --- true paraphrases: same entities, reworded -------------------------
    ("I want a refund for order 1042, it arrived broken",
     "please refund order 1042 because it arrived broken", True),
    ("refund ₹500 for the cold food",
     "please refund Rs 500, the food was cold", True),
    ("what is the delivery status of order 2211?",
     "tell me where order 2211 is right now", True),
    ("cancel my order 9871 please",
     "please cancel order 9871", True),
    ("how much does order 3345 cost?",
     "what is the price of order 3345", True),
    ("refund $20 for order 5566",
     "give me a $20 refund for order 5566", True),
    ("ठंडा खाना आया, रिफंड चाहिए ऑर्डर 1042 के लिए",
     "ऑर्डर 1042 का खाना ठंडा आया था, रिफंड कर दीजिए", True),
    ("where is my invoice for order 7788?",
     "send me the bill for order 7788 please", True),
    # --- near-misses: look alike, different correct answer -----------------
    ("refund ₹500 for order 1042",
     "refund ₹5000 for order 1042", False),          # amount scale
    ("refund ₹500 for order 1042",
     "refund $500 for order 1042", False),           # currency
    ("please refund order 1042",
     "do not refund order 1042", False),             # negation
    ("refund order 1042, it arrived broken",
     "refund order 1043, it arrived broken", False),  # order id
    ("cancel my order 9871",
     "cancel my order 9872", False),                 # order id
    ("refund ₹20 for order 5566",
     "refund $20 for order 5566", False),            # currency
    ("the order below ₹500 gets free delivery",
     "the order above ₹500 gets free delivery", False),  # scope direction
    ("my order 2211 is paid and delivered",
     "my order 2211 is unpaid and delivered", False),    # polarity prefix
]


def evaluate(pairs, threshold: float = 0.60, embedder=None) -> dict:
    emb = embedder or HashEmbedder()
    texts = [t for a, b, _ in pairs for t in (a, b)]
    vecs = emb.embed(texts)
    pos = neg = 0
    para_hits = guarded_false = sim_only_false = 0
    details = []
    for i, (a, b, same) in enumerate(pairs):
        sim = cosine(vecs[2 * i], vecs[2 * i + 1])
        fp_equal = entities(a) == entities(b)
        guarded_hit = fp_equal and sim >= threshold
        sim_hit = sim >= threshold
        if same:
            pos += 1
            para_hits += int(guarded_hit)
        else:
            neg += 1
            guarded_false += int(guarded_hit)
            sim_only_false += int(sim_hit)
        details.append({"a": a, "b": b, "same_meaning": same,
                        "cosine": round(sim, 4), "fingerprint_equal": fp_equal,
                        "guarded_hit": guarded_hit, "similarity_only_hit": sim_hit})
    return {"pairs": len(pairs), "paraphrases": pos, "near_miss": neg,
            "paraphrase_hits": para_hits,
            "paraphrase_recall": round(para_hits / pos, 4) if pos else None,
            "guarded_false_hits": guarded_false,
            "similarity_only_false_hits": sim_only_false,
            "threshold": threshold, "details": details}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--threshold", type=float, default=0.60,
                    help="cosine threshold (hash embedder scale; FastEmbed prod default 0.92)")
    ap.add_argument("--embedder", choices=("hash", "fastembed"), default="hash")
    ap.add_argument("--pairs", default=None, help="optional JSON file: [[a, b, same], ...]")
    ap.add_argument("--json", action="store_true", help="print full JSON report")
    args = ap.parse_args(argv)

    pairs = PAIRS
    if args.pairs:
        pairs = [tuple(p) for p in json.loads(Path(args.pairs).read_text(encoding="utf-8"))]
    emb = None
    if args.embedder == "fastembed":
        from tomato.cache import FastEmbedEmbedder
        emb = FastEmbedEmbedder()
    report = evaluate(pairs, threshold=args.threshold, embedder=emb)
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=1))
    else:
        print(f"cache calibration (embedder={args.embedder}, threshold={args.threshold})")
        print(f"  paraphrases found        : {report['paraphrase_hits']}/{report['paraphrases']} "
              f"(recall {report['paraphrase_recall']})")
        print(f"  near-miss WRONG hits     : similarity-only={report['similarity_only_false_hits']} "
              f"entity-guarded={report['guarded_false_hits']}")
        for d in report["details"]:
            if d["guarded_hit"] or (not d["same_meaning"] and d["similarity_only_hit"]):
                print(f"    sim={d['cosine']:.3f} same={d['same_meaning']} "
                      f"fp_equal={d['fingerprint_equal']} guarded_hit={d['guarded_hit']} :: {d['a'][:40]!r} ~ {d['b'][:40]!r}")
        print(f"RESULT false_hits={report['guarded_false_hits']} "
              f"(gate: 0) -> {'PASS' if report['guarded_false_hits'] == 0 else 'FAIL'}")
    return 0 if report["guarded_false_hits"] == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
