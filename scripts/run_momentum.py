"""/momentum: momentum 12-1 diversificado (`momentum-a-v1`), shadow post mercado y backtest.

    python scripts/run_momentum.py --no-telegram                       # lista, papel; congela rebalanceos
    python scripts/run_momentum.py papel --solo-cambios               # job post mercado: avisa solo si rebalancea
    python scripts/run_momentum.py historia --no-telegram              # 10 años, fuera de muestra y visto
    python scripts/run_momentum.py backtest --ruedas 200 --capital 6m --no-telegram

No genera órdenes ni escribe en decision_log. Guarda los rebalanceos en papel en
`momentum_paper_rebalances` (aditiva) y los CSV del backtest en outputs/momentum/<fecha>/.
"""
from __future__ import annotations

import argparse
import asyncio
from datetime import datetime, timezone
import os
from pathlib import Path
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.analysis import momentum_shadow as M
from src.analysis.buy_triggers import align_panel, fetch_ohlcv_yfinance
from src.analysis.market_breadth import load_universe_assets
from src.analysis.relative_strength import RS_BENCHMARK, usd_symbol_for
from src.analysis.stock_scans import local_names

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def parse_amount(text: str) -> float:
    t = str(text).lower().replace(",", ".").strip()
    mult = 1_000_000 if t.endswith("m") else 1_000 if t.endswith("k") else 1
    value = float(t.rstrip("mk")) * mult
    if not 100_000 <= value <= 1_000_000_000:
        raise ValueError("capital entre 100k y 1000m")
    return value


def _ledger_owner(cli_owner, cfg):
    if cli_owner is not None:
        return cli_owner
    raw = str(getattr(cfg.scraper, "telegram_chat_id", "") or "").strip()
    return int(raw) if raw.isdigit() else None


def _export(bt: M.BacktestResult) -> str:
    import csv

    stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M")
    dest = PROJECT_ROOT / "outputs" / "momentum" / f"backtest-{stamp}"
    dest.mkdir(parents=True, exist_ok=True)
    bt.run.nav.rename("nav").to_frame().assign(exposicion=bt.run.exposure).to_csv(dest / "nav.csv")
    with (dest / "operaciones.csv").open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=["date", "symbol", "side", "value", "reason"])
        w.writeheader()
        w.writerows(bt.run.trades)
    with (dest / "rebalanceos.csv").open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["signal", "names"])
        w.writerows([[r["signal"], " ".join(r["names"])] for r in bt.run.rebalances])
    return f"outputs/momentum/{dest.name}"


async def run(mode: str, *, owner_chat_id: int | None, save: bool = True, only_changes: bool = False,
              sessions: int = 200, capital: float = 6_000_000.0, export: bool = True) -> str:
    from src.collector.db import PortfolioDatabase
    from src.core.config import get_config

    cfg = get_config()
    owner = _ledger_owner(owner_chat_id, cfg)
    db = PortfolioDatabase(cfg.database.url)
    await db.connect()
    try:
        pool = await db.get_pool()
        assets = await load_universe_assets(db, pool, owner_chat_id=owner)
        names = local_names(assets)
        symbols = {s for a in assets for s in [usd_symbol_for(a.get("ticker"), a.get("asset_type"))[0]] if s}
        if mode == "historia":
            close = align_panel(fetch_ohlcv_yfinance(symbols | {RS_BENCHMARK}, "10y"))["Close"]
            return M.render_history(M.run_history(close))
        if mode == "backtest":
            period = "5y" if sessions + M.LOOKBACK + 30 > 480 else "2y"
            close = align_panel(fetch_ohlcv_yfinance(symbols | {RS_BENCHMARK}, period))["Close"]
            bt = M.run_backtest(close, sessions=sessions, capital=capital)
            return M.render_backtest(bt, names=names, export_dir=_export(bt) if export else None)
        close = align_panel(fetch_ohlcv_yfinance(symbols | {RS_BENCHMARK}, "2y"))["Close"]
        store = M.PaperStore(pool)
        view = M.paper_view(close, frozen=await store.load(owner))
        if save and view.run is not None:
            await store.save(owner, view.run)
        if only_changes and not view.rebalance_today:
            return ""
        return M.render_paper(view, names=names)
    finally:
        await db.close()


def main() -> int:
    ap = argparse.ArgumentParser(description="Momentum 12-1 shadow y backtest")
    ap.add_argument("modo", nargs="?", default="papel", choices=("papel", "historia", "backtest"))
    ap.add_argument("--owner-chat-id", type=int, default=None)
    ap.add_argument("--ruedas", type=int, default=200)
    ap.add_argument("--capital", default="6m")
    ap.add_argument("--solo-cambios", action="store_true", help="papel: solo imprime/avisa si hoy hay rebalanceo")
    ap.add_argument("--no-save", action="store_true")
    ap.add_argument("--no-telegram", action="store_true")
    args = ap.parse_args()
    if not 20 <= args.ruedas <= 1000:
        ap.error("ruedas entre 20 y 1000")
    try:
        capital = parse_amount(args.capital)
    except ValueError as exc:
        ap.error(str(exc))
    report = asyncio.run(run(args.modo, owner_chat_id=args.owner_chat_id, save=not args.no_save,
                             only_changes=args.solo_cambios, sessions=args.ruedas, capital=capital))
    if report:
        print(report)
    if report and not args.no_telegram:
        from src.collector.notifier import TelegramNotifier
        from src.core.config import get_config

        cfg = get_config()
        TelegramNotifier(cfg.scraper.telegram_bot_token, cfg.scraper.telegram_chat_id).send_raw(report)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
