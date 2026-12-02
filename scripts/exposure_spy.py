"""Gestión de exposición sobre SPY. Pre-registro: research/exposure/PREREGISTRO.md

    python scripts/exposure_spy.py            # SPY 1994–2026 + ^GSPC 1950–1993 (fuera de muestra) + trayectorias nulas
    python scripts/exposure_spy.py --refresh  # vuelve a bajar SPY y ^GSPC

DYN (señal) contra CONST (misma exposición media, fija) y FULL (100% SPY). Evaluación cada 21 ruedas al
cierre t, operación al cierre t+1, 0,75% por lado sobre el notional operado, efectivo sin rendimiento.
"""
from __future__ import annotations

import argparse
from datetime import datetime
import importlib.util
import json
import os
from pathlib import Path
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "outputs" / "exposure"
MAIN = ("1994-01-03", "2026-11-30")
OOS = ("1950-01-03", "1993-01-28")
SPLIT, RECENT_FROM = "2010-01-01", "2017-01-03"
EVERY, SMA, VOL_WIN, VOL_TARGET = 21, 200, 21, 0.15
COSTS = (0.0075, 0.01)
SHARPE_MIN, P_MAX = 0.10, 0.025
NULL_REPS, NULL_BLOCK, SEED = 1000, 21, 7
SIGNALS = ("TREND", "VOLT")


def _timing():
    spec = importlib.util.spec_from_file_location("timing_spy_exp", ROOT / "scripts" / "timing_spy.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def load_gspc(refresh: bool = False) -> pd.Series:
    OUT.mkdir(parents=True, exist_ok=True)
    cache = OUT / "gspc.pkl"
    if cache.exists() and not refresh:
        return pd.read_pickle(cache)
    import yfinance as yf

    s = yf.download("^GSPC", period="max", interval="1d", auto_adjust=True, progress=False)["Close"]
    if isinstance(s, pd.DataFrame):
        s = s.iloc[:, 0]
    s.index = pd.to_datetime(s.index).tz_localize(None)
    s = s.dropna().loc[:OOS[1]].rename("GSPC")
    s.to_pickle(cache)
    return s


# --------------------------------------------------------------------------- señales (solo datos hasta t)


def targets(px: np.ndarray, signal: str) -> np.ndarray:
    """Exposición objetivo calculada con el cierre de cada día y los anteriores (NaN sin historia suficiente)."""
    s = pd.Series(px)
    if signal == "TREND":
        sma = s.rolling(SMA).mean()
        return np.where(sma.isna(), np.nan, (s > sma).astype(float)).astype(float)
    if signal == "VOLT":
        vol = np.log(s).diff().rolling(VOL_WIN).std() * np.sqrt(252)
        return np.minimum(1.0, VOL_TARGET / vol).to_numpy()
    raise ValueError(signal)


# --------------------------------------------------------------------------- simulación


def simulate(px: np.ndarray, i0: int, i1: int, target_at, cost: float) -> dict:
    """`target_at(t)` -> exposición decidida al cierre t (se opera al cierre t+1). Arranca en efectivo."""
    nav = np.empty(i1 - i0 + 1)
    held = np.zeros(i1 - i0 + 1)
    cash, units, traded = 1.0, 0.0, 0.0
    nav[:] = 1.0
    execs = list(range(i0 + 1, i1 + 1, EVERY))
    for n, e in enumerate(execs):
        stop = execs[n + 1] if n + 1 < len(execs) else i1 + 1
        w = target_at(e - 1)
        pre = cash + units * px[e]
        if w is not None and not np.isnan(w):
            cur = units * px[e]
            # Valor invertido V tal que, después de pagar el costo, el peso quede exacto en w (sin deuda).
            tgt = w * (pre + cost * cur) / (1 + w * cost)
            if tgt < cur:
                tgt = w * (pre - cost * cur) / (1 - w * cost)
            trade = abs(tgt - cur)
            units = tgt / px[e]
            cash = pre - tgt - trade * cost
            traded += trade / pre if pre > 0 else 0.0
        seg = slice(e - i0, stop - i0)
        val = units * px[e:stop]
        nav[seg] = cash + val
        held[seg] = val / nav[seg]
    return {"nav": nav, "held": held, "turnover": traded}


def stats(nav: np.ndarray) -> dict:
    n = max(len(nav) - 1, 1)
    r = nav[1:] / nav[:-1] - 1
    cagr = (nav[-1] / nav[0]) ** (252 / n) - 1
    dd = float(np.min(nav / np.maximum.accumulate(nav) - 1))
    sd = float(np.std(r, ddof=1))
    return {"cagr": float(cagr), "max_dd": dd, "sharpe": float(np.sqrt(252) * r.mean() / sd) if sd > 0 else 0.0,
            "calmar": float(cagr / -dd) if dd < 0 else None}


def run_window(px: np.ndarray, i0: int, i1: int, signal: str, cost: float) -> dict:
    tg = targets(px, signal)
    dyn = simulate(px, i0, i1, lambda t: tg[t], cost)
    w = float(dyn["held"].mean())
    const = simulate(px, i0, i1, lambda t: w, cost)
    full = simulate(px, i0, i1, lambda t: 1.0, cost)
    return {"DYN": dyn, "CONST": const, "FULL": full, "avg_exposure": w}


def slice_stats(run: dict, dates: pd.DatetimeIndex, a: str, b: str) -> dict:
    i = max(int(dates.searchsorted(pd.Timestamp(a))) - 1, 0)
    j = int(dates.searchsorted(pd.Timestamp(b), side="right")) - 1
    return {k: stats(run[k]["nav"][i:j + 1]) for k in ("DYN", "CONST", "FULL")}


def null_p(px: np.ndarray, i0: int, i1: int, signal: str, real_diff: float, cost: float,
           reps: int = NULL_REPS, block: int = NULL_BLOCK, seed: int = SEED) -> dict:
    r = np.diff(np.log(px))
    n = len(r)
    nb = int(np.ceil(n / block))
    rng = np.random.default_rng(seed)
    diffs = np.empty(reps)
    for k in range(reps):
        starts = rng.integers(0, n, size=nb)
        idx = ((starts[:, None] + np.arange(block)[None, :]) % n).ravel()[:n]
        path = px[0] * np.exp(np.concatenate([[0.0], np.cumsum(r[idx])]))
        run = run_window(path, i0, i1, signal, cost)
        diffs[k] = stats(run["DYN"]["nav"])["sharpe"] - stats(run["CONST"]["nav"])["sharpe"]
    return {"p": float((diffs >= real_diff).mean()), "null_mean": float(diffs.mean()),
            "null_p975": float(np.percentile(diffs, 97.5))}


def window_idx(dates: pd.DatetimeIndex, a: str, b: str) -> tuple[int, int]:
    return int(dates.searchsorted(pd.Timestamp(a))), int(dates.searchsorted(pd.Timestamp(b), side="right")) - 1


def evaluate(spy: pd.Series, gspc: pd.Series | None, null_reps: int = NULL_REPS) -> dict:
    px, dates = spy.to_numpy(dtype=float), spy.index
    i0, i1 = window_idx(dates, *MAIN)
    sub = dates[i0:i1 + 1]
    res = {"main": f"{sub[0].date()}→{sub[-1].date()}", "signals": {}}
    for sig in SIGNALS:
        out = {}
        for cost in COSTS:
            run = run_window(px, i0, i1, sig, cost)
            full = {k: stats(run[k]["nav"]) for k in ("DYN", "CONST", "FULL")}
            halves = {"94_09": slice_stats(run, sub, MAIN[0], "2009-12-31"),
                      "10_26": slice_stats(run, sub, SPLIT, MAIN[1]),
                      "17_26": slice_stats(run, sub, RECENT_FROM, MAIN[1])}
            years = len(sub) / 252
            out[f"cost_{cost}"] = {"full": full, "halves": halves, "avg_exposure": run["avg_exposure"],
                                   "turnover_per_year": run["DYN"]["turnover"] / years}
        base = out[f"cost_{COSTS[0]}"]
        d = base["full"]["DYN"]["sharpe"] - base["full"]["CONST"]["sharpe"]
        d1 = base["halves"]["94_09"]["DYN"]["sharpe"] - base["halves"]["94_09"]["CONST"]["sharpe"]
        d2 = base["halves"]["10_26"]["DYN"]["sharpe"] - base["halves"]["10_26"]["CONST"]["sharpe"]
        hi = out[f"cost_{COSTS[1]}"]
        d_hi = hi["full"]["DYN"]["sharpe"] - hi["full"]["CONST"]["sharpe"]
        d1_hi = hi["halves"]["94_09"]["DYN"]["sharpe"] - hi["halves"]["94_09"]["CONST"]["sharpe"]
        d2_hi = hi["halves"]["10_26"]["DYN"]["sharpe"] - hi["halves"]["10_26"]["CONST"]["sharpe"]
        ca_dyn, ca_const = base["full"]["DYN"]["calmar"], base["full"]["CONST"]["calmar"]
        null = null_p(px, i0, i1, sig, d, COSTS[0], reps=null_reps)
        oos = None
        if gspc is not None and len(gspc) > SMA + 50:
            g, gd = gspc.to_numpy(dtype=float), gspc.index
            j0, j1 = window_idx(gd, *OOS)
            grun = run_window(g, j0, j1, sig, COSTS[0])
            gs = {k: stats(grun[k]["nav"]) for k in ("DYN", "CONST", "FULL")}
            oos = {"window": f"{gd[j0].date()}→{gd[j1].date()}", "stats": gs,
                   "sharpe_diff": gs["DYN"]["sharpe"] - gs["CONST"]["sharpe"], "avg_exposure": grun["avg_exposure"]}
        crit = {"E1": bool(d >= SHARPE_MIN and d1 > 0 and d2 > 0),
                "E2": bool(ca_dyn is not None and ca_const is not None and ca_dyn >= ca_const),
                "E3": bool(null["p"] < P_MAX),
                "E4": bool(oos is not None and oos["sharpe_diff"] > 0),
                "E5": bool(d_hi >= SHARPE_MIN and d1_hi > 0 and d2_hi > 0)}
        res["signals"][sig] = {"runs": out, "sharpe_diff": d, "sharpe_diff_94_09": d1, "sharpe_diff_10_26": d2,
                               "sharpe_diff_cost1": d_hi, "null": null, "oos": oos, "criteria": crit}
    return res


def lookahead_check(px: np.ndarray, samples: int = 30) -> list[str]:
    rng = np.random.default_rng(SEED)
    bad = []
    for sig in SIGNALS:
        full = targets(px, sig)
        for t in rng.integers(SMA + 5, len(px) - 1, size=samples):
            a, b = full[t], targets(px[: t + 1], sig)[-1]
            if not (np.isnan(a) and np.isnan(b)) and not np.isclose(a, b, rtol=1e-12):
                bad.append(f"{sig}@{t}")
    return bad


def fmt(res: dict) -> list[str]:
    out = [f"SPY {res['main']} · evaluación cada {EVERY} ruedas · costo 0,75% (y 1%) · efectivo 0%"]
    for sig, s in res["signals"].items():
        b = s["runs"][f"cost_{COSTS[0]}"]
        out.append(f"\n== {sig} · exposición media {b['avg_exposure']:.0%} · rotación DYN {b['turnover_per_year']:.1f}×/año")
        for per, st in [("94–26", b["full"]), ("94–09", b["halves"]["94_09"]), ("10–26", b["halves"]["10_26"]),
                        ("17–26", b["halves"]["17_26"])]:
            out.append(f"   {per}  " + "  ".join(f"{k} {st[k]['cagr']:+.1%} dd {st[k]['max_dd']:+.1%} sh {st[k]['sharpe']:.2f} "
                                              f"ca {st[k]['calmar'] or 0:.2f}" for k in ("DYN", "CONST", "FULL")))
        o = s["oos"]
        oos_txt = (f"fuera de muestra ^GSPC {o['window']}: Sharpe DYN−CONST {o['sharpe_diff']:+.2f} "
                   f"(DYN {o['stats']['DYN']['sharpe']:.2f}, CONST {o['stats']['CONST']['sharpe']:.2f}, "
                   f"dd DYN {o['stats']['DYN']['max_dd']:+.1%} vs CONST {o['stats']['CONST']['max_dd']:+.1%})") if o else "sin ^GSPC"
        out.append(f"   Sharpe DYN−CONST {s['sharpe_diff']:+.2f} (94–09 {s['sharpe_diff_94_09']:+.2f}, 10–26 "
                   f"{s['sharpe_diff_10_26']:+.2f}, con 1% {s['sharpe_diff_cost1']:+.2f}) · nulo p={s['null']['p']:.3f} "
                   f"(p97,5 {s['null']['null_p975']:+.2f})")
        out.append(f"   {oos_txt}")
        c = s["criteria"]
        out.append("   " + " · ".join(f"{k} {'✅' if v else '❌'}" for k, v in c.items()))
        ok = all(c.values())
        out.append(f"   → {'✅ candidata a capa de riesgo: papel prospectivo (no capital)' if ok else '❌ no aporta información útil para gestionar exposición'}")
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description="Gestión de exposición sobre SPY")
    ap.add_argument("--refresh", action="store_true")
    args = ap.parse_args()
    spy = _timing().load_spy(args.refresh)
    try:
        gspc = load_gspc(args.refresh)
    except Exception as exc:  # noqa: BLE001
        print(f"⚠️ no se pudo bajar ^GSPC ({exc!r}): E4 queda sin evaluar (falla)")
        gspc = None
    bad = lookahead_check(spy.to_numpy(dtype=float))
    if bad:
        print(f"⛔ lookahead en {bad[:5]}: no se evalúa")
        return 2
    res = evaluate(spy, gspc)
    for line in fmt(res):
        print(line)
    dest = OUT / datetime.now().strftime("%Y%m%d-%H%M")
    dest.mkdir(parents=True, exist_ok=True)
    (dest / "resultado.json").write_text(json.dumps(res, indent=1, default=str), encoding="utf-8")
    print(f"→ {dest.relative_to(ROOT)}/resultado.json")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
