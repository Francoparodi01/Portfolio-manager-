"""Timing de entrada sobre SPY (activo fijo). Pre-registro: research/timing/PREREGISTRO.md

    python scripts/timing_spy.py              # baja SPY (max) una vez y lo guarda en outputs/timing/spy.pkl
    python scripts/timing_spy.py --refresh    # vuelve a bajarlo

Aportes cada 21 ruedas desde 1994; cada regla decide con el cierre del día y compra al cierre siguiente
(espera máxima de 126 ruedas). Ventaja por aporte = precio de la entrada inmediata / precio de la regla − 1.
"""
from __future__ import annotations

import argparse
from datetime import datetime
import json
import os
from pathlib import Path
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "outputs" / "timing"
FIRST_ARRIVAL, END, SPLIT, RECENT_FROM = "1994-01-03", "2026-11-30", "2010-01-01", "2017-01-03"
EVERY, CAP = 21, 126
DIP, DIP_WIN, SMA, RAND_MAX = 0.03, 20, 200, 63
MIN_ADV, P_MAX = 0.005, 0.05
PLACEBO_REPS, NULL_REPS, NULL_BLOCK, SEED = 1000, 1000, 21, 7


def load_spy(refresh: bool = False) -> pd.Series:
    OUT.mkdir(parents=True, exist_ok=True)
    cache = OUT / "spy.pkl"
    if cache.exists() and not refresh:
        return pd.read_pickle(cache)
    import yfinance as yf

    data = yf.download("SPY", period="max", interval="1d", auto_adjust=True, progress=False)
    s = data["Close"]
    if isinstance(s, pd.DataFrame):
        s = s.iloc[:, 0]
    s.index = pd.to_datetime(s.index).tz_localize(None)
    s = s.dropna().loc[:END].rename("SPY")
    s.to_pickle(cache)
    return s


# --------------------------------------------------------------------------- reglas


def conditions(close: np.ndarray) -> dict[str, np.ndarray]:
    """Condición evaluada con datos hasta cada cierre (incluido), sin mirar adelante."""
    s = pd.Series(close)
    dip = (s <= (1 - DIP) * s.rolling(DIP_WIN).max()).to_numpy()
    trend = (s > s.rolling(SMA).mean()).to_numpy()
    return {"R1_correccion": dip, "R2_confirmacion": trend}


def first_buy(cond: np.ndarray, a: int) -> int:
    """Primer d en [a, a+CAP−1] con condición → compra en d+1; si no, compra forzada en a+CAP."""
    window = cond[a:a + CAP]
    hit = np.flatnonzero(window)
    return a + int(hit[0]) + 1 if len(hit) else a + CAP


def arrivals(index: pd.DatetimeIndex) -> np.ndarray:
    i0 = int(index.searchsorted(pd.Timestamp(FIRST_ARRIVAL)))
    last = len(index) - 1 - CAP
    return np.arange(i0, last + 1, EVERY)


def buys(close: np.ndarray, arr: np.ndarray) -> dict[str, np.ndarray]:
    conds = conditions(close)
    out = {"R0_inmediata": arr + 1}
    for name, c in conds.items():
        out[name] = np.array([first_buy(c, a) for a in arr])
    rng = np.random.default_rng(SEED)
    out["R3_azar"] = arr + 1 + rng.integers(0, RAND_MAX + 1, size=len(arr))
    return out


def lookahead_check(close: np.ndarray, arr: np.ndarray, b: dict[str, np.ndarray], samples: int = 40) -> list[str]:
    """Recalcula cada regla con precios truncados al día anterior a la compra: tiene que dar la misma compra."""
    rng = np.random.default_rng(SEED)
    bad = []
    for name in ("R1_correccion", "R2_confirmacion"):
        for k in rng.choice(len(arr), size=min(samples, len(arr)), replace=False):
            a, buy = int(arr[k]), int(b[name][k])
            if buy == a + CAP:                       # forzada: no depende de precios
                continue
            trunc = conditions(close[:buy])[name]    # datos hasta buy−1 inclusive
            if first_buy(np.concatenate([trunc, np.zeros(CAP, bool)]), a) != buy:
                bad.append(f"{name}@{k}")
    return bad


# --------------------------------------------------------------------------- métricas


def rule_mean(px: np.ndarray, arr: np.ndarray, name: str) -> float:
    c = conditions(px)[name]
    b = np.array([first_buy(c, a) for a in arr])
    return float((px[arr + 1] / px[b] - 1).mean())


def null_test(px: np.ndarray, arr: np.ndarray, real: dict[str, float], reps: int = NULL_REPS,
              block: int = NULL_BLOCK, seed: int = SEED) -> dict[str, dict]:
    """Trayectorias alternativas de SPY reordenando bloques de 21 retornos diarios (Brock, Lakonishok y LeBaron 1992).

    Conservan deriva, volatilidad y dependencia de hasta un mes; destruyen tendencias más largas. Si la regla
    gana por información real del precio, su ventaja media tiene que superar la de casi todas las trayectorias.
    """
    r = np.diff(np.log(px))
    n = len(r)
    nb = int(np.ceil(n / block))
    rng = np.random.default_rng(seed)
    dist = {k: np.empty(reps) for k in real}
    for i in range(reps):
        starts = rng.integers(0, n, size=nb)
        idx = ((starts[:, None] + np.arange(block)[None, :]) % n).ravel()[:n]
        path = px[0] * np.exp(np.concatenate([[0.0], np.cumsum(r[idx])]))
        for k in real:
            dist[k][i] = rule_mean(path, arr, k)
    return {k: {"p": float((dist[k] >= real[k]).mean()), "null_mean": float(dist[k].mean()),
                "null_p95": float(np.percentile(dist[k], 95)), "null_p5": float(np.percentile(dist[k], 5))}
            for k in real}


def placebo_p(close: np.ndarray, arr: np.ndarray, buy0: np.ndarray, buy_rule: np.ndarray, reps: int = PLACEBO_REPS,
              seed: int = SEED) -> tuple[float, float]:
    """Mismas demoras que la regla, repartidas al azar entre aportes. Devuelve (media placebo, p)."""
    delays = buy_rule - (arr + 1)
    rng = np.random.default_rng(seed)
    draw = delays[rng.integers(0, len(delays), size=(reps, len(arr)))]
    pb = (arr + 1)[None, :] + draw
    means = (close[buy0][None, :] / close[pb] - 1).mean(axis=1)
    real = float((close[buy0] / close[buy_rule] - 1).mean())
    return float(means.mean()), float((means >= real).mean())


def evaluate(close: pd.Series, null_reps: int = NULL_REPS) -> dict:
    idx = close.index
    px = close.to_numpy(dtype=float)
    arr = arrivals(idx)
    b = buys(px, arr)
    bad = lookahead_check(px, arr, b)
    dates = idx[arr]
    first_half = dates < pd.Timestamp(SPLIT)
    recent = dates >= pd.Timestamp(RECENT_FROM)
    res = {"arrivals": int(len(arr)), "from": str(dates[0].date()), "to": str(dates[-1].date()),
           "lookahead_bad": bad, "rules": {}}
    for name, buy in b.items():
        adv = px[b["R0_inmediata"]] / px[buy] - 1
        delay = buy - (arr + 1)
        row = {"mean": float(adv.mean()), "median": float(np.median(adv)), "win": float((adv > 0).mean()),
               "mean_1994_2009": float(adv[first_half].mean()), "mean_2010_2026": float(adv[~first_half].mean()),
               "mean_2017_2026": float(adv[recent].mean()) if recent.any() else None,
               "worst": float(adv.min()), "best": float(adv.max()),
               "delay_mean": float(delay.mean()), "immediate_share": float((delay == 0).mean()),
               "forced_share": float((buy == arr + CAP).mean()) if name not in ("R0_inmediata", "R3_azar") else None}
        if name in ("R1_correccion", "R2_confirmacion"):
            pm, p = placebo_p(px, arr, b["R0_inmediata"], buy)
            row["placebo_mean"], row["placebo_p"] = pm, p          # descriptivo: misma espera, sin información
            row["T1"] = bool(row["mean"] >= MIN_ADV and row["mean_1994_2009"] > 0 and row["mean_2010_2026"] > 0)
        res["rules"][name] = row
    tested = ("R1_correccion", "R2_confirmacion")
    null = null_test(px, arr, {k: res["rules"][k]["mean"] for k in tested}, reps=null_reps)
    for k in tested:
        res["rules"][k]["null"] = null[k]
        res["rules"][k]["T2"] = bool(null[k]["p"] < P_MAX)
    return res


def verdict(res: dict) -> list[str]:
    if res["lookahead_bad"]:
        return [f"⛔ Sin veredicto: lookahead en {res['lookahead_bad'][:5]}"]
    out = []
    for name in ("R1_correccion", "R2_confirmacion"):
        r = res["rules"][name]
        if r["T1"] and r["T2"]:
            v = f"✅ {name}: aporta valor de entrada (T1 y T2)"
        elif r["T1"]:
            v = f"🟡 {name}: mejora la entrada, pero no más que en trayectorias sin estructura (falla T2)"
        else:
            v = f"❌ {name}: no mejora la entrada (falla T1)"
        out.append(v)
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description="Timing de entrada sobre SPY")
    ap.add_argument("--refresh", action="store_true")
    args = ap.parse_args()
    close = load_spy(args.refresh)
    res = evaluate(close)
    print(f"SPY {close.index[0].date()}→{close.index[-1].date()} · {res['arrivals']} aportes "
          f"({res['from']}→{res['to']}) · lookahead {'OK' if not res['lookahead_bad'] else 'FALLA'}")
    print(f"{'regla':17} {'media':>7} {'mediana':>8} {'gana':>5} {'94–09':>7} {'10–26':>7} {'17–26':>7} "
          f"{'espera':>7} {'inmed.':>6} {'forz.':>6}  nulo (T2) / placebo de demoras")
    for name, r in res["rules"].items():
        ci = (f"nulo media {r['null']['null_mean']:+.2%} p95 {r['null']['null_p95']:+.2%} p={r['null']['p']:.3f}"
              if "null" in r else "")
        pl = f" · placebo {r['placebo_mean']:+.2%}" if "placebo_mean" in r else ""
        forced = f"{r['forced_share']:.0%}" if r["forced_share"] is not None else "—"
        print(f"{name:17} {r['mean']:+7.2%} {r['median']:+8.2%} {r['win']:5.0%} {r['mean_1994_2009']:+7.2%} "
              f"{r['mean_2010_2026']:+7.2%} {r['mean_2017_2026']:+7.2%} {r['delay_mean']:7.1f} "
              f"{r['immediate_share']:6.0%} {forced:>6}  {ci}{pl}")
    print()
    for line in verdict(res):
        print(line)
    dest = OUT / datetime.now().strftime("%Y%m%d-%H%M")
    dest.mkdir(parents=True, exist_ok=True)
    (dest / "resultado.json").write_text(json.dumps(res, indent=1), encoding="utf-8")
    print(f"→ {dest.relative_to(ROOT)}/resultado.json")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
