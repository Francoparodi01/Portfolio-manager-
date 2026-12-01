"""/ashadow: compras por evento (shadow) sobre el universo del radar, en USD sobre el subyacente.

Modos:
    hoy      eventos nuevos del último cierre completo + BUY del último análisis del planner.
             Guarda los eventos en `buy_trigger_shadow_events` (tabla aditiva) salvo --no-save.
    estudio  mide cada disparador en la historia disponible (~1 año útil) contra la base y
             contra el BUY del planner. No escribe en la base.

No genera órdenes ni escribe en decision_log; no cambia scoring, umbrales ni planes.

Uso:
    python scripts/run_buy_shadow.py hoy --no-telegram
    python scripts/run_buy_shadow.py estudio --no-telegram
"""
from __future__ import annotations

import argparse
import asyncio
from datetime import date, datetime, timezone
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.analysis.buy_triggers import (
    DIAG_HISTORY_PERIOD,
    HISTORY_PERIOD,
    BuyTriggerShadowStore,
    align_panel,
    fetch_ohlcv_yfinance,
    latest_hits,
    load_last_plan_buys,
    load_planner_buys,
    load_setup_events,
    render_study,
    render_today,
    run_study,
    symbol_resolver,
)
from src.analysis.market_breadth import load_universe_assets
from src.analysis.relative_strength import RS_BENCHMARK, usd_symbol_for
from src.analysis.stock_scans import load_earnings_warnings, local_names
from src.core.logger import get_logger

logger = get_logger(__name__)


def _ledger_owner(cli_owner: int | None, cfg) -> int | None:
    if cli_owner is not None:
        return cli_owner
    raw = str(getattr(cfg.scraper, "telegram_chat_id", "") or "").strip()
    return int(raw) if raw.isdigit() else None


async def _portfolio(db, owner_chat_id: int | None) -> list[dict]:
    snapshot = await db.get_latest_snapshot(owner_chat_id=owner_chat_id)
    return [
        {"ticker": str(p.get("ticker") or "").upper().strip(), "asset_type": p.get("asset_type")}
        for p in (snapshot or {}).get("positions") or []
        if str(p.get("ticker") or "").strip()
    ]


async def run(mode: str, *, owner_chat_id: int | None, save: bool = True) -> str:
    from src.collector.db import PortfolioDatabase
    from src.core.config import get_config

    cfg = get_config()
    owner = _ledger_owner(owner_chat_id, cfg)
    db = PortfolioDatabase(cfg.database.url)
    await db.connect()
    try:
        pool = await db.get_pool()
        universe = await load_universe_assets(db, pool, owner_chat_id=owner)
        positions = await _portfolio(db, owner_chat_id)
        types = {str(a["ticker"]).upper(): a.get("asset_type") for a in universe}
        for p in positions:
            p["asset_type"] = p.get("asset_type") or types.get(p["ticker"])
        assets = [*positions, *universe]
        resolve = symbol_resolver(assets)
        symbols = {s for a in assets for s in [usd_symbol_for(a["ticker"], a.get("asset_type"))[0]] if s}

        if mode == "estudio":
            planner = await load_planner_buys(pool, owner_chat_id=owner)
            setups = await load_setup_events(pool, owner_chat_id=owner)
            db_events = {
                "planner": [(r["decision_date"], resolve(r["ticker"])) for r in planner],
                "setup": [(r["event_session"], resolve(r["ticker"], r.get("asset_type"))) for r in setups],
            }
            db_events = {k: [(d, s) for d, s in v if s] for k, v in db_events.items()}
            symbols |= {s for v in db_events.values() for _, s in v}
            ohlcv = fetch_ohlcv_yfinance(symbols | {RS_BENCHMARK}, DIAG_HISTORY_PERIOD)
            panel = align_panel(ohlcv)
            return render_study(run_study(panel, db_events=db_events, diagnostics=True))

        ohlcv = fetch_ohlcv_yfinance(symbols | {RS_BENCHMARK}, HISTORY_PERIOD)
        panel = align_panel(ohlcv)
        as_of, hits = latest_hits(panel)
        names = local_names(assets)
        portfolio_symbols = {s for p in positions for s in [resolve(p["ticker"], p.get("asset_type"))] if s}
        planner_ts, planner_buys = await load_last_plan_buys(pool, owner_chat_id=owner)
        planner_symbols = {s for r in planner_buys for s in [resolve(r["ticker"])] if s}
        setups_all = await load_setup_events(pool, owner_chat_id=owner)
        setups = [r for r in setups_all if as_of and r["event_session"] and r["event_session"] >= as_of]
        tickers = sorted({t for h in hits for t in (*names.get(h.symbol, []), h.symbol)})
        try:
            earnings = await load_earnings_warnings(db, tickers) if tickers else {}
        except Exception as exc:  # noqa: BLE001 - sin fechas no se avisa, no se inventa
            logger.warning("ashadow sin earnings: %s", type(exc).__name__)
            earnings = {}
        saved = None
        if save:
            saved = await BuyTriggerShadowStore(pool).save(
                owner_chat_id=owner, captured_at=datetime.now(timezone.utc), as_of=as_of, hits=hits,
                names=names, portfolio_symbols=portfolio_symbols, planner_symbols=planner_symbols,
            )
        return render_today(
            as_of=as_of, hits=hits, setups=setups, planner_ts=planner_ts, planner_buys=planner_buys,
            names=names, portfolio_symbols=portfolio_symbols, resolve=resolve, earnings=earnings,
            universe_count=len(panel["Close"].columns) - 1, saved=saved,
        )
    finally:
        await db.close()


def main() -> int:
    ap = argparse.ArgumentParser(description="Compras por evento (shadow) y estudio de disparadores")
    ap.add_argument("modo", choices=("hoy", "estudio"))
    ap.add_argument("--owner-chat-id", type=int, default=None)
    ap.add_argument("--no-save", action="store_true", help="hoy: no guardar los eventos en el ledger")
    ap.add_argument("--no-telegram", action="store_true")
    args = ap.parse_args()
    report = asyncio.run(run(args.modo, owner_chat_id=args.owner_chat_id, save=not args.no_save))
    print(report)
    if not args.no_telegram:
        from src.collector.notifier import TelegramNotifier
        from src.core.config import get_config

        cfg = get_config()
        TelegramNotifier(cfg.scraper.telegram_bot_token, cfg.scraper.telegram_chat_id).send_raw(report)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
