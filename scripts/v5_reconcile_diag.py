"""v5 · P0 (reconciliación original): ¿por qué el diagnóstico daba +188% y /momentum historia +162%?

Las dos implementaciones de la regla A, sobre EL MISMO panel, ventana y costo (0,75% por lado), con
puentes de a una diferencia por vez:

  D0  buy_triggers.momentum_backtest tal cual (por períodos; exige precio en t+1+21 = mira el futuro;
      costo = fracción de nombres que cambian × lados)
  D1  D0 sin mirar el futuro (un papel sin precio al cierre del período se valúa a su último precio)
  D2  D1 con costo sobre el notional realmente operado (reset completo a igual peso)
  E1  motor diario (engine.py) sin banda: NAV diario, compras limitadas por el efectivo
  E2  motor diario con banda 25% = momentum_shadow.simulate (la versión en papel)

    python scripts/v5_reconcile_diag.py --radar-file research/v5_momentum/lean/radar.py
    python scripts/v5_reconcile_diag.py --radar-file ... --desde 2017-12-01 --hasta 2022-12-01

No reproduce el universo de cada fecha original (el radar cambió: n=382 contra 393); eso queda como
diferencia no explicada si los puentes no cierran.
"""
from __future__ import annotations

import argparse
import importlib.util
import json
import math
import os
from pathlib import Path
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
LEAN_DIR = ROOT / "research" / "v5_momentum" / "lean"


def _load(path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


E = _load(LEAN_DIR / "engine.py", "v5_engine_rec")


def period_variant(close: pd.DataFrame, *, lookahead: bool, notional_cost: bool, cost_side: float,
                   benchmark: str = "SPY", exclude=None) -> dict:
    """Misma mecánica por períodos que momentum_backtest, con dos interruptores."""
    from src.analysis.buy_triggers import NON_EQUITY

    exclude = NON_EQUITY if exclude is None else exclude
    syms = [c for c in close.columns if c != benchmark and c not in exclude]
    px = close[syms].to_numpy(dtype=float)
    ff = close[syms].ffill().to_numpy(dtype=float)
    n = len(close)
    t, nav, prev_w, periods, last_end = E.LOOKBACK, 1.0, {}, 0, None
    while t + 1 + E.HOLD < n:
        a, b, e, x = px[t - E.LOOKBACK], px[t - E.SKIP], px[t + 1], px[t + 1 + E.HOLD]
        ok = ~np.isnan(a) & ~np.isnan(b) & ~np.isnan(e) & (a > 0) & (e > 0)
        if lookahead:
            ok &= ~np.isnan(x)
        if ok.sum() >= max(E.MIN_NAMES * 2, E.MIN_UNIVERSE):
            score = np.where(ok, b / a - 1, -np.inf)
            k = max(E.MIN_NAMES, int(math.ceil(E.TOP * ok.sum())))
            pick = np.argsort(-score)[:k]
            x_eff = np.where(np.isnan(x[pick]), ff[t + 1 + E.HOLD][pick], x[pick])
            r = x_eff / e[pick] - 1
            gross = float(np.mean(r))
            chosen = {syms[j] for j in pick}
            w_new = {s: 1 / k for s in chosen}
            if notional_cost:
                traded = sum(abs(w_new.get(s, 0.0) - prev_w.get(s, 0.0)) for s in set(w_new) | set(prev_w))
                nav *= (1 - cost_side * traded) * (1 + gross)
            else:
                turnover = 1.0 if not prev_w else 1 - len(chosen & set(prev_w)) / len(chosen)
                sides = 1.0 if not prev_w else 2.0
                nav *= 1 + gross - turnover * sides * cost_side
            prev_w = {syms[j]: (1 / k) * (1 + rj) / (1 + gross) for j, rj in zip(pick, r)}
            periods += 1
            last_end = close.index[t + 1 + E.HOLD]
        t += E.HOLD
    return dict(total=nav - 1, periods=periods, last_end=last_end)


def daily_variant(close: pd.DataFrame, start: int, end: int, *, band: float, cost_side: float) -> dict:
    book = E.Book(1.0, cost_side=cost_side, band=band)
    runner = E.Runner({"m": book})
    px_all = close.ffill()
    syms = [c for c in close.columns if c != "SPY" and c not in E.NOT_LONGS]
    nav = None
    for i in range(start, end + 1):
        px = {s: float(v) for s, v in px_all.iloc[i].items() if not pd.isna(v)}

        def signal_fn(i=i):
            sc = {}
            for s in syms:
                vals = [close[s].iloc[j] if j >= 0 else np.nan for j in (i, i - E.SKIP, i - E.LOOKBACK)]
                sc[s] = E.momentum_score(*[None if pd.isna(v) else float(v) for v in vals])
            names = E.select_top(sc)
            return {"m": [(s, None) for s in names]} if names else {}

        nav = runner.step(px, signal_fn)["m"]
    return dict(total=nav - 1, trades=book.trades)


def reconcile(close: pd.DataFrame, desde: str, hasta: str, cost_side: float = 0.0075) -> list[tuple[str, dict]]:
    from src.analysis.buy_triggers import momentum_backtest

    # Ventana del diagnóstico: el panel arranca 252 ruedas antes de `desde`, así la primera señal cae en `desde`.
    i0 = int(close.index.searchsorted(pd.Timestamp(desde)))
    i1 = int(close.index.searchsorted(pd.Timestamp(hasta)))
    panel = close.iloc[max(i0 - E.LOOKBACK, 0): i1 + 1]
    d0 = momentum_backtest(panel, cost_side=cost_side, high_cost_side=cost_side, samples=200)
    check = period_variant(panel, lookahead=True, notional_cost=False, cost_side=cost_side)
    d1 = period_variant(panel, lookahead=False, notional_cost=False, cost_side=cost_side)
    d2 = period_variant(panel, lookahead=False, notional_cost=True, cost_side=cost_side)
    # Los motores diarios cubren exactamente los mismos períodos (mismo inicio y mismo último cierre).
    i_end = int(close.index.searchsorted(check["last_end"])) if check["last_end"] is not None else i1
    out = [("D0 diagnóstico tal cual", dict(total=d0.cum_net if d0 else None, periods=d0.periods if d0 else 0)),
           ("D0' reimplementación (control)", check),
           ("D1 sin mirar el futuro", d1),
           ("D2 + costo sobre notional", d2),
           ("E1 diario sin banda (+excluye QQQ)", daily_variant(close, i0, i_end, band=0.0, cost_side=cost_side)),
           ("E2 diario banda 25% (= papel)", daily_variant(close, i0, i_end, band=E.WEIGHT_BAND, cost_side=cost_side))]
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description="v5: reconciliación diagnóstico vs historia")
    ap.add_argument("--radar-file", default=str(LEAN_DIR / "radar.py"))
    ap.add_argument("--desde", default="2017-12-01")
    ap.add_argument("--hasta", default="2022-12-01")
    ap.add_argument("--costo", type=float, default=0.0075)
    args = ap.parse_args()

    from src.analysis.buy_triggers import align_panel, fetch_ohlcv_yfinance

    tickers = list(_load(Path(args.radar_file), "radar_rec").TICKERS)
    close = align_panel(fetch_ohlcv_yfinance(set(tickers) | {"SPY"}, "max"))["Close"].loc["2015-06-01":]
    rows = reconcile(close, args.desde, args.hasta, args.costo)
    print(f"Ventana {args.desde} → {args.hasta}, costo {args.costo:.2%} por lado, radar n={len(tickers)}")
    prev = None
    for name, r in rows:
        tot = r.get("total")
        step = "" if prev is None or tot is None else f"  (Δ {100 * (tot - prev):+.1f} pp)"
        print(f"  {name:38} {'—' if tot is None else f'{tot:+.1%}'}{step}")
        prev = tot if tot is not None else prev
    dest = ROOT / "outputs" / "v5" / "reconciliacion.json"
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(json.dumps({"desde": args.desde, "hasta": args.hasta, "costo": args.costo, "radar": len(tickers),
                                "puentes": rows}, indent=2, default=str), encoding="utf-8")
    print(f"→ {dest.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
