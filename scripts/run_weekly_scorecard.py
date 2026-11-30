"""/semana: top 10 semanal del radar vs SPY en la semana siguiente, desde el Discovery Ledger.

Solo lectura: no escribe en la base ni en decision_log.

Uso:
    python scripts/run_weekly_scorecard.py --no-telegram
"""
from __future__ import annotations

import argparse
import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.analysis.weekly_scorecard import build_scorecard, load_weekly_picks, render_scorecard


def _ledger_owner(cli_owner: int | None, cfg) -> int | None:
    if cli_owner is not None:
        return cli_owner
    raw = str(getattr(cfg.scraper, "telegram_chat_id", "") or "").strip()
    return int(raw) if raw.isdigit() else None


async def run(*, owner_chat_id: int | None) -> str:
    from src.collector.db import PortfolioDatabase
    from src.core.config import get_config

    cfg = get_config()
    owner = _ledger_owner(owner_chat_id, cfg)
    db = PortfolioDatabase(cfg.database.url)
    await db.connect()
    try:
        pool = await db.get_pool()
        version, picks = await load_weekly_picks(pool, owner_chat_id=owner)
        if not picks and owner is not None:
            version, picks = await load_weekly_picks(pool, owner_chat_id=None)
        return render_scorecard(build_scorecard(picks, scoring_version=version))
    finally:
        await db.close()


def main() -> int:
    ap = argparse.ArgumentParser(description="Scorecard semanal del radar vs SPY (solo lectura)")
    ap.add_argument("--owner-chat-id", type=int, default=None)
    ap.add_argument("--no-telegram", action="store_true")
    args = ap.parse_args()
    report = asyncio.run(run(owner_chat_id=args.owner_chat_id))
    print(report)
    if not args.no_telegram:
        from src.collector.notifier import TelegramNotifier
        from src.core.config import get_config

        cfg = get_config()
        TelegramNotifier(cfg.scraper.telegram_bot_token, cfg.scraper.telegram_chat_id).send_raw(report)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
