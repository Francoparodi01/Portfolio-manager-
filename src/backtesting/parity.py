"""Production parity for the replay (arranque=cartera).

Production runs /analisis_full with the flags in ``src.core.analysis_profile.
full_analysis_args`` (today ``--no-llm --no-radar``) over the real portfolio and
only rebalances it. The legacy replay started from cash and opened positions
through the radar (cash bridge), so it measured another engine.

``arranque=cartera`` instead:
- derives the engine flags from the production contract, not from a copy;
- starts from the last real portfolio snapshot taken at or before the first
  cutoff (positions valued at the replay's own causal mark, cash as recorded);
- does not install the cash bridge.

The replay-only overrides (no persistence, no Telegram, exploratory intent) are
the isolation the worker already requires; they do not change the plan.
"""
from __future__ import annotations

import json
from decimal import Decimal, ROUND_FLOOR
from typing import Any

from src.core.analysis_profile import full_analysis_args

STARTUP_PORTFOLIO = "cartera"
PARITY_VARIANT = "PRODUCTION_PARITY"
PARITY_METHODOLOGY = "PRODUCTION_PARITY_PORTFOLIO_START_V1"
START_SNAPSHOT_MAX_AGE_DAYS = 3

# Production CLI flags that shape the plan -> engine.main keyword.
DECISION_FLAGS = {
    "--no-llm": "no_llm",
    "--no-radar": "no_radar",
    "--skip-radar": "skip_radar",
    "--no-sentiment": "no_sentiment",
    "--no-optimizer": "no_optimizer",
}
# Flags that only change where the result goes; the replay overrides them.
ISOLATION_FLAGS = {"--no-telegram", "--no-persist"}
VALUED_FLAGS = {"--owner-chat-id", "--run-intent"}

REPLAY_ISOLATION = dict(tickers_override=[], period="1y", no_telegram=True, no_persist=True,
                        run_intent="exploratory")
# What the replay ran before parity (kept for arranque=nativo/radar).
LEGACY_ENGINE_KWARGS = dict(no_llm=True, no_sentiment=False, no_optimizer=False, skip_radar=False)


def is_parity(spec: dict) -> bool:
    return spec.get("startup") == STARTUP_PORTFOLIO


def production_engine_kwargs(args: list[str] | None = None) -> dict[str, bool]:
    """Decision flags of the production formal plan, as engine.main keywords.

    Raises on any production flag it does not know, so a new flag cannot be
    silently dropped from the replay.
    """
    args = list(full_analysis_args(1, persist=True, notify=False) if args is None else args)
    if not args or not args[0].endswith("run_analysis.py"):
        raise ValueError(f"UNEXPECTED_PRODUCTION_COMMAND: {args[:1]}")
    kwargs = {name: False for name in DECISION_FLAGS.values()}
    rest = iter(args[1:])
    for flag in rest:
        if flag in DECISION_FLAGS:
            kwargs[DECISION_FLAGS[flag]] = True
        elif flag in VALUED_FLAGS:
            next(rest, None)
        elif flag not in ISOLATION_FLAGS:
            raise ValueError(f"UNKNOWN_PRODUCTION_FLAG: {flag}")
    return kwargs


def replay_engine_kwargs(spec: dict) -> dict[str, Any]:
    decision = production_engine_kwargs() if is_parity(spec) else dict(LEGACY_ENGINE_KWARGS)
    return {**REPLAY_ISOLATION, **decision}


def parse_start_portfolio(row: dict) -> dict:
    positions = row.get("positions") or []
    if isinstance(positions, str):
        positions = json.loads(positions)
    return dict(row, positions=list(positions))


def clone_start_portfolio(book, row: dict, *, reset: bool = False) -> dict:
    """Load the real snapshot into ``book`` (cash + whole-unit ARS positions).

    Positions are valued at the book's own causal mark at the snapshot time, and
    ``initial_cash`` becomes the cloned NAV so returns are measured on it. Positions
    that cannot be replayed (not ARS, not in the universe, no price) are excluded
    and reported with their recorded market value.
    """
    snapshot = parse_start_portfolio(row)
    asof = snapshot["scraped_at"]
    if isinstance(asof, str):
        from src.backtesting.ledger import dt
        asof = dt(asof)
    if reset:  # anclar=corte: discard the simulated book, the real snapshot is the input
        for t in book.qty:
            book.qty[t] = 0
            book.basis[t] = Decimal(0)
    # The broker snapshot already reflects every corporate effect that took effect before
    # it (e.g. a split): mark them applied so the ledger does not apply them again to the
    # cloned quantities. Effects after the snapshot still apply as the replay advances.
    from src.backtesting.ledger import dt as _dt
    for effect in getattr(book, "rows", {}).get("corporate_effects", []) or []:
        if _dt(effect["effective_at"]) <= asof:
            book.applied.add(effect["id"])
    book.cash = Decimal(str(snapshot.get("cash") or 0))
    excluded = []
    for position in snapshot["positions"]:
        ticker = str(position.get("ticker") or "").upper()
        quantity = int(Decimal(str(position.get("quantity") or 0)).to_integral_value(rounding=ROUND_FLOOR))
        reason = None
        if position.get("currency") != "ARS":
            reason = "NOT_ARS"
        elif ticker not in book.qty:
            reason = "NOT_IN_UNIVERSE"
        elif quantity <= 0:
            reason = "FRACTIONAL_OR_ZERO"
        if reason is None:
            try:
                price, _meta = book.mark(ticker, asof)
            except (ValueError, KeyError):
                reason = "NO_PRICE"
        if reason is not None:
            excluded.append(dict(ticker=ticker, reason=reason,
                                 market_value_ars=float(position.get("market_value") or 0)))
            continue
        book.qty[ticker] = quantity
        book.basis[ticker] = price * quantity
    invested = sum(book.basis.values(), Decimal(0))
    book.initial_cash = book.cash + invested
    total = float(book.initial_cash) + sum(x["market_value_ars"] for x in excluded)
    return dict(
        snapshot_id=snapshot.get("snapshot_id"),
        scraped_at=asof.isoformat(),
        cash_ars=float(book.cash),
        nav_ars=float(book.initial_cash),
        positions=sum(1 for q in book.qty.values() if q),
        excluded=excluded,
        excluded_share=(sum(x["market_value_ars"] for x in excluded) / total) if total else 0.0,
    )
