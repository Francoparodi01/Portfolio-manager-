"""/amplitud: amplitud del universo del radar y semáforo (USD sobre el subyacente).

Solo lectura: no genera órdenes ni escribe en decision_log. Guarda una fila por
rueda en `market_breadth_daily` (tabla aditiva) salvo --no-save.

Uso:
    python scripts/run_market_breadth.py --no-telegram
    python scripts/run_market_breadth.py --no-telegram --no-save --sin-macro
"""
from __future__ import annotations

import argparse
import asyncio
from datetime import datetime, timezone
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.analysis.market_breadth import (
    BREADTH_HISTORY_PERIOD,
    MarketBreadthStore,
    compute_breadth,
    fetch_close_volume_yfinance,
    load_universe_assets,
    render_breadth_report,
    traffic_light,
    usd_symbols,
)
from src.analysis.relative_strength import RS_BENCHMARK
from src.core.logger import get_logger

logger = get_logger(__name__)


def _macro() -> tuple[float | None, str | None]:
    """VIX y régimen existentes (src.analysis.macro); si fallan, None sin inventar."""
    try:
        from src.analysis.macro import fetch_macro, get_macro_regime

        snap = fetch_macro()
        return snap.vix, get_macro_regime(snap).get("market") if snap.vix is not None else None
    except Exception as exc:  # noqa: BLE001 - la lectura sigue sin macro
        logger.warning("amplitud sin macro: %s", type(exc).__name__)
        return None, None


def _ledger_owner(cli_owner: int | None, cfg) -> int | None:
    if cli_owner is not None:
        return cli_owner
    raw = str(getattr(cfg.scraper, "telegram_chat_id", "") or "").strip()
    return int(raw) if raw.isdigit() else None


async def run(*, owner_chat_id: int | None, save: bool, with_macro: bool) -> str:
    from src.collector.db import PortfolioDatabase
    from src.core.config import get_config

    cfg = get_config()
    ledger_owner = _ledger_owner(owner_chat_id, cfg)
    db = PortfolioDatabase(cfg.database.url)
    await db.connect()
    try:
        pool = await db.get_pool()
        assets = await load_universe_assets(db, pool, owner_chat_id=ledger_owner)
        symbols = usd_symbols(assets)
        closes, volumes = fetch_close_volume_yfinance(symbols | {RS_BENCHMARK}, BREADTH_HISTORY_PERIOD)
        breadth = compute_breadth(closes, volumes, symbols=symbols)
        vix, regime = _macro() if with_macro else (None, None)
        light, reasons = traffic_light(breadth, vix=vix, regime=regime)
        saved = None
        if save:
            result = await MarketBreadthStore(pool).save(
                owner_chat_id=ledger_owner,
                captured_at=datetime.now(timezone.utc),
                breadth=breadth,
                vix=vix,
                regime=regime,
                light=light,
                reasons=reasons,
            )
            saved = int(result["inserted"]) if result.get("as_of") else None
        return render_breadth_report(breadth, vix=vix, regime=regime, light=light, reasons=reasons, saved=saved)
    finally:
        await db.close()


def main() -> int:
    ap = argparse.ArgumentParser(description="Amplitud del universo del radar y semáforo (solo lectura)")
    ap.add_argument("--owner-chat-id", type=int, default=None)
    ap.add_argument("--no-save", action="store_true", help="No guardar la rueda en market_breadth_daily")
    ap.add_argument("--sin-macro", action="store_true", help="No pedir VIX ni régimen")
    ap.add_argument("--no-telegram", action="store_true")
    args = ap.parse_args()
    report = asyncio.run(run(owner_chat_id=args.owner_chat_id, save=not args.no_save, with_macro=not args.sin_macro))
    print(report)
    if not args.no_telegram:
        from src.collector.notifier import TelegramNotifier
        from src.core.config import get_config

        cfg = get_config()
        TelegramNotifier(cfg.scraper.telegram_bot_token, cfg.scraper.telegram_chat_id).send_raw(report)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
