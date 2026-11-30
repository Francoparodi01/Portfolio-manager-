"""/rs: fuerza relativa vs SPY de la cartera (63 ruedas, USD sobre el subyacente).

Solo lectura: no genera órdenes ni escribe en decision_log. Guarda la medición
en `relative_strength_snapshots` (tabla aditiva) salvo --no-save.

Uso:
    python scripts/run_relative_strength.py --no-telegram
    python scripts/run_relative_strength.py --no-telegram --precios cierres_usd.csv --tickers NVDA AAPL --no-save
"""
from __future__ import annotations

import argparse
import asyncio
from datetime import datetime, timezone
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pandas as pd

from src.analysis.relative_strength import (
    RelativeStrengthStore,
    compute_rs_panel,
    fetch_usd_closes,
    load_latest_radar_universe,
    render_rs_report,
    ticker_rows,
    usd_symbol_for,
    weakening_transitions,
)
from src.core.logger import get_logger

logger = get_logger(__name__)


def _csv_fetch(path: str):
    def fetch(tickers, period):
        frame = pd.read_csv(path, index_col=0, parse_dates=True)
        frame.columns = [str(c).upper() for c in frame.columns]
        return frame[[c for c in frame.columns if c in set(tickers)]]

    return fetch


def _ledger_owner(cli_owner: int | None, cfg) -> int | None:
    if cli_owner is not None:
        return cli_owner
    raw = str(getattr(cfg.scraper, "telegram_chat_id", "") or "").strip()
    return int(raw) if raw.isdigit() else None


async def run(
    *,
    owner_chat_id: int | None,
    tickers: list[str],
    prices_csv: str | None,
    save: bool,
) -> str:
    from src.collector.db import PortfolioDatabase
    from src.core.config import get_config

    cfg = get_config()
    ledger_owner = _ledger_owner(owner_chat_id, cfg)
    db = PortfolioDatabase(cfg.database.url)
    await db.connect()
    try:
        pool = await db.get_pool()
        if tickers:
            positions = [{"ticker": t.upper(), "asset_type": None} for t in tickers]
        else:
            snapshot = await db.get_latest_snapshot(owner_chat_id=owner_chat_id)
            positions = [
                {"ticker": str(p.get("ticker") or "").upper().strip(), "asset_type": p.get("asset_type")}
                for p in (snapshot or {}).get("positions") or []
                if str(p.get("ticker") or "").strip()
            ]
        universe = await load_latest_radar_universe(pool, owner_chat_id=ledger_owner)
        if not universe and ledger_owner is not None:
            universe = await load_latest_radar_universe(pool, owner_chat_id=None)
        if not universe:
            universe = [
                {"ticker": a["ticker"], "asset_type": a.get("asset_type")}
                for a in await db.get_cocos_universe_assets()
            ]
        universe_types = {str(a["ticker"]).upper(): a.get("asset_type") for a in universe}
        for p in positions:
            if not p.get("asset_type"):
                p["asset_type"] = universe_types.get(p["ticker"]) or ("CEDEAR" if tickers else None)

        assets = [*positions, *universe]
        symbols = {s for a in assets for s in [usd_symbol_for(a["ticker"], a.get("asset_type"))[0]] if s}
        fetch_kwargs = {"fetch": _csv_fetch(prices_csv)} if prices_csv else {}
        closes = fetch_usd_closes(symbols, **fetch_kwargs)
        panel = compute_rs_panel(closes)
        rows = ticker_rows(panel, assets, portfolio=[p["ticker"] for p in positions])

        store = RelativeStrengthStore(pool)
        now = datetime.now(timezone.utc)
        held = [r for r in rows if r.in_portfolio]
        previous = await store.previous_quadrants(
            owner_chat_id=ledger_owner,
            before_as_of=panel.as_of,
            tickers=[r.ticker for r in held],
        )
        transitions = weakening_transitions({r.ticker: r.quadrant for r in held}, previous)
        saved = None
        if save:
            result = await store.save_rows(
                owner_chat_id=ledger_owner,
                captured_at=now,
                as_of=panel.as_of,
                universe_count=panel.universe_count,
                rows=rows,
            )
            saved = int(result["inserted"]) if result.get("as_of") else None
        return render_rs_report(
            rows,
            as_of=panel.as_of,
            prev_as_of=panel.prev_as_of,
            universe_count=panel.universe_count,
            transitions=transitions,
            warnings=panel.warnings,
            saved=saved,
        )
    finally:
        await db.close()


def main() -> int:
    ap = argparse.ArgumentParser(description="Fuerza relativa vs SPY de la cartera (solo lectura)")
    ap.add_argument("--owner-chat-id", type=int, default=None)
    ap.add_argument("--tickers", nargs="*", default=[])
    ap.add_argument("--precios", default=None, help="CSV de cierres USD diarios para correr sin red")
    ap.add_argument("--no-save", action="store_true", help="No guardar la medición en el ledger RS")
    ap.add_argument("--no-telegram", action="store_true")
    args = ap.parse_args()
    report = asyncio.run(
        run(
            owner_chat_id=args.owner_chat_id,
            tickers=args.tickers,
            prices_csv=args.precios,
            save=not args.no_save,
        )
    )
    print(report)
    if not args.no_telegram:
        from src.collector.notifier import TelegramNotifier
        from src.core.config import get_config

        cfg = get_config()
        TelegramNotifier(cfg.scraper.telegram_bot_token, cfg.scraper.telegram_chat_id).send_raw(report)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
