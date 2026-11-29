"""Auxiliary outcome resolvers, shared by the scheduler and scripts/update_outcomes.py.

Before 29/11/2026 the scheduler (run_update_outcomes, 21:30 ART) only resolved
decision_log and Radar Discovery outcomes. Setup events/outcomes and the HOLD audit
lived only in scripts/update_outcomes.py, which is not scheduled: radar_setup_outcomes
had 0 rows for 207 measurable events (auditoria-flags-prod, 27/11). One function, one
list of resolvers, so the two entry points cannot drift again.

Each resolver runs in its own try: a failure is logged and reported as None and never
touches decision_log or the other resolvers. Audit-only: writes only its own tables.
"""
from __future__ import annotations

import logging
import os
from typing import Any, Optional

logger = logging.getLogger(__name__)


def discovery_enabled() -> bool:
    return os.getenv("RADAR_DISCOVERY_LEDGER_ENABLED", "false").lower() == "true"


async def resolve_auxiliary_outcomes(db: Any, *, lookback_days: int = 180,
                                     discovery: Optional[bool] = None) -> dict[str, Optional[int]]:
    """Run every auxiliary resolver; returns {name: updated count or None if it failed}."""
    results: dict[str, Optional[int]] = {}
    pool = await db.get_pool()

    async def step(name, fn):
        try:
            results[name] = int(await fn() or 0)
        except Exception as exc:  # isolated: one resolver never blocks the others
            results[name] = None
            logger.error("%s fallo sin afectar decision_log: %s", name, exc, exc_info=True)

    async def hold():
        from src.analysis.position_hold_audit import resolve_position_hold_outcomes

        async with pool.acquire() as conn:
            return await resolve_position_hold_outcomes(conn, lookback_days=lookback_days)

    await step("hold_audit", hold)

    if discovery_enabled() if discovery is None else discovery:
        from src.analysis.radar_discovery import RadarDiscoveryStore

        store = RadarDiscoveryStore(pool)
        await step("radar_discovery", lambda: store.resolve_pending_outcomes(db))
        # Events first: outcomes are measured from the trigger the events step records.
        await step("radar_setup_events", lambda: store.resolve_pending_setup_events(db))
        await step("radar_setup_outcomes", lambda: store.resolve_pending_setup_outcomes(db))

    logger.info("outcomes auxiliares: %s", results)
    return results
