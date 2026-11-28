#!/usr/bin/env python
"""Backtest PIT del PM de REGLAS contra SPY (cartera ficticia, mismos depósitos).

  python scripts/backtest_fund_shadow_rules.py --universe etf --start 2023-01-03
  python scripts/backtest_fund_shadow_rules.py --universe growth22 --start 2023-01-03   # sesgado, ver reporte

Salidas en output/fund-shadow-backtests/<id>/: report.md, summary.json, nav_daily.csv, trades.csv, backtest.sqlite3.
El PM con LLM no se backtestea (leakage): sólo se mide hacia adelante.
"""
from __future__ import annotations

import argparse
import sys
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.fund_shadow.backtest import UNIVERSES, Params, preload, replay, run_variants  # noqa: E402
from src.fund_shadow.prices import CsvPriceProvider, YFinanceProvider  # noqa: E402


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--universe", choices=sorted(UNIVERSES), default="etf")
    ap.add_argument("--symbols", help="lista manual separada por comas (reemplaza --universe)")
    ap.add_argument("--start", type=date.fromisoformat, default=date(2023, 1, 3))
    ap.add_argument("--end", type=date.fromisoformat, default=date.today() - timedelta(days=1))
    ap.add_argument("--risk", type=Decimal, default=Decimal("1"))
    ap.add_argument("--max-new", type=int, default=2)
    ap.add_argument("--stop-atr", type=Decimal, default=Decimal("2"))
    ap.add_argument("--trail-atr", type=Decimal, default=Decimal("2.5"))
    ap.add_argument("--slippage", type=Decimal, default=Decimal("0.15"))
    ap.add_argument("--prices-csv", type=Path, help="precios offline en vez de yfinance")
    ap.add_argument("--out", type=Path)
    ap.add_argument("--variants", action="store_true", help="variantes fijas con validación fuera de muestra")
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--no-park", action="store_true", help="efectivo ocioso en cash (como antes)")
    a = ap.parse_args(argv)

    syms = [s.strip().upper() for s in a.symbols.split(",")] if a.symbols else None
    p = Params(start=a.start, end=a.end, universe=a.universe, symbols=syms, risk_pct=a.risk, max_new=a.max_new,
               stop_atr=a.stop_atr, trail_atr=a.trail_atr, slippage_pct=a.slippage, park=not a.no_park)
    run_id = datetime.now().strftime("%Y%m%d-%H%M%S") + f"-{'custom' if syms else a.universe}"
    out = a.out or ROOT / "output" / "fund-shadow-backtests" / run_id
    universe = (syms or UNIVERSES[a.universe]) + ["SPY"]
    print(f"descargando {len(universe)} tickers...", flush=True)
    src = CsvPriceProvider(a.prices_csv) if a.prices_csv else YFinanceProvider()
    prov = preload(src, universe, a.start, a.end)
    empty = [s for s in universe if not prov.bars(s, a.start - timedelta(days=400), a.end)]
    if empty:
        print("sin precios:", ", ".join(empty))
    if a.variants:
        print(f"corriendo variantes en paralelo ({a.workers} procesos)...", flush=True)
        rows = run_variants(p, prov, out, a.workers)
        print((out / "variants.md").read_text(encoding="utf-8"))
        print(f"\nsalidas: {out}")
        return 3 if any(r.get("blocked") for r in rows) else 0
    summary = replay(p, prov, out, progress=lambda d, i, n: print(f"  {d} ({i}/{n})", flush=True))
    print((out / "report.md").read_text(encoding="utf-8"))
    print(f"\nsalidas: {out}")
    return 3 if summary.get("blocked") else 0


if __name__ == "__main__":
    raise SystemExit(main())
