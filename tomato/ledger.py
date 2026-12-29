"""Ledger-before-call budget rebuild (Phase 9).

The durable spend record is the trace/ledger store: every provider call is
written as a *pending* row (reserved worst-case estimate) BEFORE the call
and upserted to *settled* with actuals afterwards (see tomato/traces.py
and main.py). Redis counters are a fast cache of that ledger — if Redis is
flushed (counters lost), budgets are rebuilt from the ledger instead of
resetting spend to zero:

  effective_spent(team) = settled actuals + pending reservations

`rebuild_budgets_from_ledger` seeds a limiter only for teams whose counters
are absent/zero, so it is safe to run at startup and via
POST /admin/ledger/rebuild; it never overwrites live counters.
"""
import logging

log = logging.getLogger("tomato.ledger")


async def sweep_orphaned_pending(trace_store, older_than_s: float = 120.0) -> int:
    """Settle orphaned pending ledger rows at their reserved estimate.

    Runs at boot (and on POST /admin/ledger/rebuild) before budgets are
    rebuilt: rows whose process died mid-call count as spent at the
    reserved worst case — never silently free. Stores without sweep
    support (test doubles) simply skip. Returns rows swept."""
    fn = getattr(trace_store, "sweep_orphans", None)
    if fn is None:
        return 0
    try:
        return int(await fn(older_than_s))
    except Exception as e:  # noqa: BLE001 — sweep must never block boot
        log.warning("orphan ledger sweep skipped: %s", e)
        return 0


async def rebuild_budgets_from_ledger(trace_store, limiter) -> dict:
    """Seed limiter spent counters from the ledger for teams with no live
    counter. Returns {"seeded": {team_id: micro_inr}, "skipped": [...]}."""
    seed = getattr(limiter, "seed_spent", None)
    if seed is None:
        return {"seeded": {}, "skipped": [], "reason": "limiter has no seed_spent"}
    summary = await trace_store.ledger_summary()
    report: dict = {"seeded": {}, "skipped": []}
    for team_id, agg in sorted((summary.get("teams") or {}).items()):
        micro = int(agg.get("effective_micro_inr") or 0)
        tokens = int(agg.get("settled_tokens") or 0)
        if micro <= 0 and tokens <= 0:
            continue
        try:
            applied = await seed(team_id, micro, tokens)
        except Exception as e:  # noqa: BLE001 — rebuild is best-effort
            log.warning("ledger rebuild seed failed for %s: %s", team_id, e)
            report["skipped"].append(team_id)
            continue
        if applied:
            report["seeded"][team_id] = micro
            log.info("ledger rebuild: seeded %s spent=%s micro-INR", team_id, micro)
        else:
            report["skipped"].append(team_id)
    return report
