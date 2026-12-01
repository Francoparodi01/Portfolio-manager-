"""v5 · P0: congela el radar para LEAN y corre la regla A de Quantia en la misma ventana.

    python scripts/v5_quantia_radar.py                       # radar desde la DB → lean/radar.py + corrida Quantia
    python scripts/v5_quantia_radar.py --radar-file research/v5_momentum/lean/radar.py   # reusa el radar congelado

Salida en outputs/v5/quantia_radar/: rebalanceos.csv (señal, NAV MOM, nombres), nav.csv y resumen.json.
Misma ventana y capital que el algoritmo LEAN (2017-01-03 → 2026-11-30, 1.000.000). No escribe en la DB.
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import importlib.util
import json
import os
from pathlib import Path
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pandas as pd

from src.analysis import momentum_shadow as M
from src.analysis.buy_triggers import align_panel, fetch_ohlcv_yfinance
from src.analysis.relative_strength import RS_BENCHMARK, usd_symbol_for

ROOT = Path(__file__).resolve().parents[1]
LEAN_DIR = ROOT / "research" / "v5_momentum" / "lean"
OUT_DIR = ROOT / "outputs" / "v5" / "quantia_radar"
START, END, CAPITAL = "2017-01-03", "2026-11-30", 1_000_000.0


def _load_module(path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


async def radar_from_db(owner_chat_id: int | None) -> list[str]:
    from src.analysis.market_breadth import load_universe_assets
    from src.collector.db import PortfolioDatabase
    from src.core.config import get_config

    cfg = get_config()
    if owner_chat_id is None:
        raw = str(getattr(cfg.scraper, "telegram_chat_id", "") or "").strip()
        owner_chat_id = int(raw) if raw.isdigit() else None
    db = PortfolioDatabase(cfg.database.url)
    await db.connect()
    try:
        pool = await db.get_pool()
        assets = await load_universe_assets(db, pool, owner_chat_id=owner_chat_id)
    finally:
        await db.close()
    return sorted({s for a in assets for s in [usd_symbol_for(a.get("ticker"), a.get("asset_type"))[0]] if s})


def write_radar(tickers: list[str]) -> Path:
    path = LEAN_DIR / "radar.py"
    body = ",\n".join(f"    {t!r}" for t in tickers)
    path.write_text('"""Radar de Quantia congelado para v5 (generado por scripts/v5_quantia_radar.py; no editar).\n\n'
                    'Símbolos USD del subyacente tal como los usa yfinance. Universo con sesgo de supervivencia: control A.\n"""\n'
                    f"TICKERS = (\n{body},\n)\n", encoding="utf-8")
    return path


def main() -> int:
    ap = argparse.ArgumentParser(description="v5 P0: radar congelado + corrida Quantia")
    ap.add_argument("--radar-file", default=None, help="reusar un radar.py ya congelado")
    ap.add_argument("--owner-chat-id", type=int, default=None)
    args = ap.parse_args()

    if args.radar_file:
        tickers = list(_load_module(Path(args.radar_file), "radar").TICKERS)
    else:
        tickers = asyncio.run(radar_from_db(args.owner_chat_id))
        print(f"radar congelado: {write_radar(tickers).relative_to(ROOT)} ({len(tickers)} símbolos)")

    close = align_panel(fetch_ohlcv_yfinance(set(tickers) | {RS_BENCHMARK}, "max"))["Close"]
    close = close.loc["2015-06-01":END]
    start = int(close.index.searchsorted(pd.Timestamp(START)))
    run = M.simulate(close, start, len(close) - 1, capital=CAPITAL)

    stats = _load_module(LEAN_DIR / "stats.py", "v5_stats")
    dates = [d.date() for d in run.nav.index]
    spy = close[RS_BENCHMARK].iloc[start:].ffill()
    summary = stats.summarize(dates, {"MOM": run.nav.values, "SPY": spy.values})

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    with (OUT_DIR / "rebalanceos.csv").open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["signal", "nav_mom", "names"])
        for r in run.rebalances:
            w.writerow([r["signal"], f"{float(run.nav.loc[pd.Timestamp(r['signal'])]):.2f}", " ".join(r["names"])])
    run.nav.rename("nav_mom").to_frame().to_csv(OUT_DIR / "nav.csv")
    missing = sorted(t for t in tickers if t.upper() not in close.columns or close[t.upper()].dropna().empty)
    (OUT_DIR / "resumen.json").write_text(json.dumps({
        "version": M.MOMENTUM_VERSION, "radar": len(tickers), "sin_datos_yfinance": missing,
        "rebalanceos": len(run.rebalances), "summary": summary}, indent=2, default=str), encoding="utf-8")
    f = summary["full"]["MOM"]
    print(f"Quantia radar {START}→{END}: CAGR {f['cagr']:.1%}, caída {f['max_dd']:.1%}, "
          f"{len(run.rebalances)} rebalanceos, {len(missing)} sin datos → {OUT_DIR.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
