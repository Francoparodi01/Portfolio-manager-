"""/scan <tipo>: scanners de solo lectura sobre el universo del radar (USD sobre el subyacente).

Tipos: rupturas | pullback200 | rs | volumen | acumulacion. No escribe en la base.

Uso:
    python scripts/run_stock_scan.py rupturas --no-telegram
"""
from __future__ import annotations

import argparse
import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.analysis.market_breadth import load_universe_assets, usd_symbols
from src.analysis.relative_strength import RS_BENCHMARK
from src.analysis.stock_scans import (
    SCAN_HISTORY_PERIOD,
    SCAN_TYPES,
    features_panel,
    fetch_ohlcv_yfinance,
    load_earnings_warnings,
    local_names,
    render_breakouts,
    render_scan,
    run_scan,
    scan_breakouts,
    validate_breakout_sessions,
)
from src.core.logger import get_logger

logger = get_logger(__name__)


def _ledger_owner(cli_owner: int | None, cfg) -> int | None:
    if cli_owner is not None:
        return cli_owner
    raw = str(getattr(cfg.scraper, "telegram_chat_id", "") or "").strip()
    return int(raw) if raw.isdigit() else None


async def run(kind: str, *, owner_chat_id: int | None, ruedas: int | None = None) -> str:
    from src.collector.db import PortfolioDatabase
    from src.core.config import get_config

    cfg = get_config()
    db = PortfolioDatabase(cfg.database.url)
    await db.connect()
    try:
        pool = await db.get_pool()
        assets = await load_universe_assets(db, pool, owner_chat_id=_ledger_owner(owner_chat_id, cfg))
        symbols = usd_symbols(assets)
        ohlcv = fetch_ohlcv_yfinance(symbols | {RS_BENCHMARK}, SCAN_HISTORY_PERIOD)
        feats = features_panel(ohlcv, symbols)
        breakouts = None
        if kind == "rupturas":
            windows = (ruedas,) if ruedas else None
            breakouts = scan_breakouts(feats, ohlcv["Close"], **({"windows": windows} if windows else {}))
            hits = [h for _, group in breakouts.groups for h in group]
        else:
            hits = run_scan(kind, feats, ohlcv["Close"])
        names = local_names(assets)
        tickers = sorted({t for h in hits for t in (*names.get(h.symbol, []), h.symbol)})
        try:
            earnings = await load_earnings_warnings(db, tickers) if tickers else {}
        except Exception as exc:  # noqa: BLE001 - sin fechas no se avisa, no se inventa
            logger.warning("scan sin earnings: %s", type(exc).__name__)
            earnings = {}
        as_of = max((f.as_of for f in feats.values()), default=None)
        if breakouts is not None:
            return render_breakouts(breakouts, names=names, earnings=earnings, as_of=as_of, universe_count=len(feats))
        return render_scan(kind, hits, names=names, earnings=earnings, as_of=as_of, universe_count=len(feats))
    finally:
        await db.close()


def main() -> int:
    ap = argparse.ArgumentParser(description="Scanners de solo lectura sobre el universo del radar")
    ap.add_argument("tipo", choices=SCAN_TYPES)
    ap.add_argument("--owner-chat-id", type=int, default=None)
    ap.add_argument("--ruedas", type=int, default=None, help="Solo rupturas: una ventana de N ruedas (10 a 120)")
    ap.add_argument("--no-telegram", action="store_true")
    args = ap.parse_args()
    if args.ruedas is not None:
        if args.tipo != "rupturas":
            ap.error("--ruedas solo aplica a rupturas")
        try:
            validate_breakout_sessions(args.ruedas)
        except ValueError as exc:
            ap.error(str(exc))
    report = asyncio.run(run(args.tipo, owner_chat_id=args.owner_chat_id, ruedas=args.ruedas))
    print(report)
    if not args.no_telegram:
        from src.collector.notifier import TelegramNotifier
        from src.core.config import get_config

        cfg = get_config()
        TelegramNotifier(cfg.scraper.telegram_bot_token, cfg.scraper.telegram_chat_id).send_raw(report)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
