"""Métricas y criterios pre-registrados de v5 (solo numpy). Corre igual en LEAN y en local.

Convenciones (pre-registro `claude/v5-momentum-preregistro-2026-12-01.md`):
- CAGR = (NAV final / NAV base)^(252/n) − 1, n = ruedas entre base y final (igual que momentum_shadow).
- Caída máxima sobre NAV diario. Calmar = CAGR / |caída|.
- Sharpe = √252 · media / desvío (ddof=1) de retornos diarios simples, tasa libre 0%.
- Subperíodos: la base es el último cierre anterior al inicio (no se pierde la primera rueda).
- Bootstrap circular por bloques de 63 ruedas sobre retornos diarios emparejados.
"""
from __future__ import annotations

import numpy as np

PERIODS = {"full": ("2017-01-03", "2026-11-30"), "p1": ("2017-01-03", "2021-12-31"), "p2": ("2022-01-03", "2026-11-30")}
C1_MIN_EXCESS = 0.02
BLOCK = 63


def _window(dates, a: str, b: str):
    ds = [str(d) for d in dates]
    first = next(i for i, d in enumerate(ds) if d >= a)
    last = max(i for i, d in enumerate(ds) if d <= b)
    return max(first - 1, 0), last


def path_stats(nav: np.ndarray) -> dict:
    nav = np.asarray(nav, dtype=float)
    n = max(len(nav) - 1, 1)
    tot = nav[-1] / nav[0] - 1
    cagr = (1 + tot) ** (252 / n) - 1 if tot > -1 else -1.0
    dd = float(np.min(nav / np.maximum.accumulate(nav) - 1))
    r = nav[1:] / nav[:-1] - 1
    sd = float(np.std(r, ddof=1)) if len(r) > 1 else 0.0
    sharpe = float(np.sqrt(252) * np.mean(r) / sd) if sd > 0 else None
    return dict(total=float(tot), cagr=float(cagr), max_dd=dd, calmar=(float(cagr / -dd) if dd < 0 else None),
                sharpe=sharpe, sessions=n)


def summarize(dates, series: dict) -> dict:
    """`series`: {"MOM": navs, "EW": navs, "MIX": navs, "SPY": closes} alineados con `dates`."""
    out = {}
    for name, (a, b) in PERIODS.items():
        i, j = _window(dates, a, b)
        out[name] = {"from": str(dates[i]), "to": str(dates[j]),
                     **{k: path_stats(np.asarray(v, dtype=float)[i:j + 1]) for k, v in series.items()}}
    return out


def _ge(a, b) -> bool:
    return a is not None and b is not None and a >= b


def _gt(a, b) -> bool:
    return a is not None and b is not None and a > b


def criteria(summary: dict) -> dict:
    f, p1, p2 = summary["full"], summary["p1"], summary["p2"]
    exc = f["MOM"]["cagr"] - f["EW"]["cagr"]
    c1 = exc >= C1_MIN_EXCESS and p1["MOM"]["cagr"] > p1["EW"]["cagr"] and p2["MOM"]["cagr"] > p2["EW"]["cagr"]
    c2 = _ge(f["MOM"]["sharpe"], f["SPY"]["sharpe"]) and _ge(f["MOM"]["calmar"], f["SPY"]["calmar"])
    c2b = _gt(f["MIX"]["sharpe"], f["SPY"]["sharpe"]) and _gt(f["MIX"]["calmar"], f["SPY"]["calmar"])
    return dict(excess_vs_ew=exc, excess_p1=p1["MOM"]["cagr"] - p1["EW"]["cagr"],
                excess_p2=p2["MOM"]["cagr"] - p2["EW"]["cagr"], C1=bool(c1), C2=bool(c2), C2b=bool(c2b))


def _paths_stats(r: np.ndarray):
    """r: (reps, n) retornos diarios. Devuelve CAGR, Sharpe y Calmar por réplica."""
    nav = np.cumprod(1 + r, axis=1)
    n = r.shape[1]
    cagr = nav[:, -1] ** (252 / n) - 1
    peak = np.maximum.accumulate(np.concatenate([np.ones((r.shape[0], 1)), nav], axis=1), axis=1)[:, 1:]
    dd = np.min(nav / peak - 1, axis=1)
    sd = np.std(r, axis=1, ddof=1)
    sharpe = np.where(sd > 0, np.sqrt(252) * r.mean(axis=1) / np.where(sd > 0, sd, 1), np.nan)
    calmar = np.where(dd < 0, cagr / -np.where(dd < 0, dd, -1), np.nan)
    return cagr, sharpe, calmar


def bootstrap(series: dict, reps: int = 10_000, block: int = BLOCK, seed: int = 7, chunk: int = 500) -> dict:
    """IC 95% del exceso de CAGR y de Sharpe (MOM−EW), y de las diferencias de Sharpe y Calmar contra SPY (MOM y MIX)."""
    navs = {k: np.asarray(v, dtype=float) for k, v in series.items()}
    rets = {k: v[1:] / v[:-1] - 1 for k, v in navs.items()}
    n = len(next(iter(rets.values())))
    rng = np.random.default_rng(seed)
    nb = int(np.ceil(n / block))
    acc = {k: [] for k in ("cagr_mom_ew", "sharpe_mom_ew", "sharpe_mom_spy", "calmar_mom_spy", "sharpe_mix_spy",
                           "calmar_mix_spy")}
    done = 0
    while done < reps:
        m = min(chunk, reps - done)
        starts = rng.integers(0, n, size=(m, nb))
        idx = ((starts[:, :, None] + np.arange(block)[None, None, :]) % n).reshape(m, -1)[:, :n]
        st = {k: _paths_stats(v[idx]) for k, v in rets.items()}
        acc["cagr_mom_ew"].append(st["MOM"][0] - st["EW"][0])
        acc["sharpe_mom_ew"].append(st["MOM"][1] - st["EW"][1])
        acc["sharpe_mom_spy"].append(st["MOM"][1] - st["SPY"][1])
        acc["calmar_mom_spy"].append(st["MOM"][2] - st["SPY"][2])
        acc["sharpe_mix_spy"].append(st["MIX"][1] - st["SPY"][1])
        acc["calmar_mix_spy"].append(st["MIX"][2] - st["SPY"][2])
        done += m
    out = {}
    for k, parts in acc.items():
        x = np.concatenate(parts)
        x = x[~np.isnan(x)]
        out[k] = dict(lo=float(np.percentile(x, 2.5)), hi=float(np.percentile(x, 97.5)),
                      median=float(np.median(x)), p_pos=float(np.mean(x > 0)), reps=int(len(x)))
    return out
