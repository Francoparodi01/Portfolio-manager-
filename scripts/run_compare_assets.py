"""/comparar A B: dos acciones lado a lado (RS 1 mes, tendencia, extensión, setup). Solo lectura.

Uso:
    python scripts/run_compare_assets.py NVDA AMD --no-telegram
"""
from __future__ import annotations

import argparse
import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.analysis.compare_assets import RS_MONTH_LOOKBACK, build_side, render_comparison, resolve_inputs
from src.analysis.market_breadth import load_universe_assets, usd_symbols
from src.analysis.relative_strength import RS_BENCHMARK, compute_rs_panel, usd_symbol_for
from src.analysis.stock_scans import SCAN_HISTORY_PERIOD, features_panel, fetch_ohlcv_yfinance, load_earnings_warnings
from src.core.logger import get_logger

logger = get_logger(__name__)


def _ledger_owner(cli_owner: int | None, cfg) -> int | None:
    if cli_owner is not None:
        return cli_owner
    raw = str(getattr(cfg.scraper, "telegram_chat_id", "") or "").strip()
    return int(raw) if raw.isdigit() else None


async def run(tickers: list[str], *, owner_chat_id: int | None) -> str:
    from src.collector.db import PortfolioDatabase
    from src.core.config import get_config

    cfg = get_config()
    db = PortfolioDatabase(cfg.database.url)
    await db.connect()
    try:
        pool = await db.get_pool()
        assets = await load_universe_assets(db, pool, owner_chat_id=_ledger_owner(owner_chat_id, cfg))
        types = {str(a["ticker"]).upper(): a.get("asset_type") for a in assets}
        resolved = {t: usd_symbol_for(t, types.get(t) or "CEDEAR") for t in tickers}
        symbols = usd_symbols(assets) | {s for s, _ in resolved.values() if s}
        ohlcv = fetch_ohlcv_yfinance(symbols | {RS_BENCHMARK}, SCAN_HISTORY_PERIOD)
        closes = ohlcv["Close"]
        month = compute_rs_panel(closes, lookback=RS_MONTH_LOOKBACK)
        rs63 = compute_rs_panel(closes)
        wanted = {s for s, _ in resolved.values() if s}
        feats = features_panel(ohlcv, wanted)
        a, b = (build_side(t, *resolved[t], month=month, rs63=rs63, feats=feats) for t in tickers)
        try:
            earnings = await load_earnings_warnings(db, sorted(set(tickers) | wanted))
        except Exception as exc:  # noqa: BLE001 - sin fechas no se avisa, no se inventa
            logger.warning("comparar sin earnings: %s", type(exc).__name__)
            earnings = {}
        return render_comparison(a, b, as_of=rs63.as_of, earnings=earnings, universe_count=rs63.universe_count)
    finally:
        await db.close()


def main() -> int:
    ap = argparse.ArgumentParser(description="Compara dos acciones lado a lado (solo lectura)")
    ap.add_argument("tickers", nargs=2)
    ap.add_argument("--owner-chat-id", type=int, default=None)
    ap.add_argument("--no-telegram", action="store_true")
    args = ap.parse_args()
    try:
        tickers = resolve_inputs(args.tickers)
    except ValueError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    report = asyncio.run(run(tickers, owner_chat_id=args.owner_chat_id))
    print(report)
    if not args.no_telegram:
        from src.collector.notifier import TelegramNotifier
        from src.core.config import get_config

        cfg = get_config()
        TelegramNotifier(cfg.scraper.telegram_bot_token, cfg.scraper.telegram_chat_id).send_raw(report)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
