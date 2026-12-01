"""Banco de pruebas estándar de hipótesis de compra (Quantia).

Lo único que cambia entre hipótesis es la función de puntaje y sus parámetros (archivo en `hypotheses/`).
Todo lo demás está fijo y es igual para todas:

- Universo: S&P 500 histórico de fja05680 congelado (`research/v5_momentum/lean/sp500_pit.py`), precios de
  yfinance (caché compartida con v5 en outputs/v5/local/close.pkl), renombres y exclusión de tickers reutilizados.
- Motor: `engine.py` de v5 (paridad 100% con momentum_shadow), modo estricto (nada a precio viejo),
  señal al cierre t, ejecución al cierre t+1, igual peso, banda de 25%, costo sobre el notional operado.
- Carteras: STRAT (la hipótesis), EW (igual peso del universo del día), MIX (50% SPY exacto + 50% STRAT), SPY.
- Ventana 03/01/2017 → 30/11/2026; subperíodos 2017–21 y 2022–26.
- Control de lookahead obligatorio: el puntaje de cada fecha tiene que ser el mismo calculado con datos
  hasta esa fecha (truncando el panel). Muestra rápida antes de correr y TODAS las fechas de señal después;
  si falla, no hay veredicto.
- Rotación por año = Σ (operado / patrimonio del día anterior) / años.
- Compuerta de cobertura (mediana ≥ 85%, mínima ≥ 75%), bootstrap por bloques de 63 ruedas.
- Criterios según el tipo de hipótesis (pre-registrado en su archivo):
  * retorno: C1 = CAGR STRAT − EW ≥ 2 pp en el período completo y > 0 en cada subperíodo.
  * riesgo:  C1 = Sharpe STRAT − EW ≥ 0,10 en el período completo y > 0 en cada subperíodo.
  * C2 = Sharpe y Calmar de STRAT ≥ SPY; C2b = Sharpe y Calmar de MIX > SPY.
  * C3 = la misma variante sostiene C1 y su criterio de riesgo con 1% por lado.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import importlib.util
import inspect
import math
from pathlib import Path
import subprocess
import sys
from typing import Callable

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
LEAN_DIR = ROOT / "research" / "v5_momentum" / "lean"
HYP_DIR = Path(__file__).resolve().parent / "hypotheses"
START, END = "2017-01-03", "2026-11-30"
CAPITAL = 1_000_000.0
COSTS = (0.0075, 0.01)
SHARPE_MIN_EXCESS = 0.10


def _load(path: Path, name: str):
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


E = _load(LEAN_DIR / "engine.py", "bench_engine")
S = _load(LEAN_DIR / "stats.py", "bench_stats")
DATA = _load(ROOT / "scripts" / "v5_local.py", "bench_v5_local")    # membresía, renombres, precios, cobertura


@dataclass(frozen=True)
class Hypothesis:
    name: str
    version: str
    kind: str                      # "retorno" | "riesgo"
    hold: int                      # ruedas entre rebalanceos
    top: float                     # fracción del universo elegible que se compra
    ascending: bool                # True = se compran los puntajes más bajos
    score: Callable[[pd.DataFrame], pd.DataFrame]
    min_names: int = 5
    min_universe: int = 20
    path: str = ""
    sha256: str = ""


def load_hypothesis(name: str) -> Hypothesis:
    path = HYP_DIR / f"{name}.py"
    if not path.exists():
        raise SystemExit(f"no existe la hipótesis {name} ({path.relative_to(ROOT)})")
    mod = _load(path, f"bench_hyp_{name}")
    kind = getattr(mod, "KIND")
    if kind not in ("retorno", "riesgo"):
        raise SystemExit(f"KIND inválido en {name}: {kind}")
    return Hypothesis(name=mod.NAME, version=mod.VERSION, kind=kind, hold=int(mod.HOLD), top=float(mod.TOP),
                      ascending=bool(mod.ASCENDING), score=mod.score,
                      min_names=int(getattr(mod, "MIN_NAMES", 5)), min_universe=int(getattr(mod, "MIN_UNIVERSE", 20)),
                      path=str(path.relative_to(ROOT)), sha256=hashlib.sha256(path.read_bytes()).hexdigest())


def select(scores: dict, h: Hypothesis) -> list:
    """Misma regla que engine.select_top, con fracción, mínimos y dirección de la hipótesis."""
    s = [(k, v) for k, v in scores.items() if v is not None and not (isinstance(v, float) and math.isnan(v))]
    if len(s) < h.min_universe:
        return []
    k = max(h.min_names, int(math.ceil(h.top * len(s))))
    sign = 1 if h.ascending else -1
    s.sort(key=lambda kv: (sign * kv[1], str(kv[0])))
    return [kv[0] for kv in s[:k]]


def lookahead_check(close: pd.DataFrame, h: Hypothesis, samples: int = 12, seed: int = 7,
                    dates=None) -> list[str]:
    """Compara el puntaje del panel completo con el del panel truncado en cada fecha.

    Sin `dates`: muestra rápida (corte temprano antes de correr). Con `dates`: TODAS las fechas de señal
    que usó la corrida (control obligatorio después de correr; si falla, no hay veredicto).
    """
    full = h.score(close)
    idx = close.index
    if dates is not None:
        picks = sorted({int(idx.searchsorted(pd.Timestamp(d))) for d in dates})
    else:
        i0 = int(idx.searchsorted(pd.Timestamp(START)))
        rng = np.random.default_rng(seed)
        picks = sorted(set(rng.integers(i0, len(idx) - 1, size=samples).tolist()) | {len(idx) - 2})
    bad = []
    for i in picks:
        part = h.score(close.iloc[: i + 1]).iloc[-1]
        a, b = full.iloc[i].reindex(part.index), part
        if not np.allclose(a.to_numpy(dtype=float), b.to_numpy(dtype=float), equal_nan=True, rtol=1e-10, atol=1e-12):
            bad.append(str(idx[i].date()))
    return bad


def run(close: pd.DataFrame, members_fn, h: Hypothesis, *, cost_side: float, reps: int = 10_000,
        label: str = "SP500_PIT", strict: bool = True) -> dict:
    idx = close.index
    arr, ff = close.to_numpy(dtype=float), close.ffill().to_numpy(dtype=float)
    score_arr = h.score(close).reindex(columns=close.columns).to_numpy(dtype=float)
    cols = list(close.columns)
    col = {k: j for j, k in enumerate(cols)}
    spy = col["SPY"]
    i0 = int(idx.searchsorted(pd.Timestamp(START)))
    i1 = int(idx.searchsorted(pd.Timestamp(END), side="right")) - 1
    books = {"STRAT": E.Book(CAPITAL, cost_side), "MIX": E.Book(CAPITAL, cost_side), "EW": E.Book(CAPITAL, cost_side)}
    runner = E.Runner(books, hold=h.hold)
    dates, navs, spy_px, coverage, unmatched, rebal = [], {k: [] for k in books}, [], [], {}, []
    scored_cov, turn = [], {k: 0.0 for k in books}
    for i in range(i0, i1 + 1):
        row, frow = arr[i], ff[i]
        px = {cols[j]: frow[j] for j in np.flatnonzero(~np.isnan(frow))}
        today = {cols[j] for j in np.flatnonzero(~np.isnan(row))}
        d = idx[i].date()

        def signal_fn(i=i, d=d, today=today):
            members = members_fn(d)
            cands = [k for k in members if k in today and k != "SPY" and k not in E.NOT_LONGS]
            if members:
                coverage.append(len(cands) / len(members))
                for k in members - set(cands):
                    unmatched[k] = unmatched.get(k, 0) + 1
            scores = {k: float(score_arr[i, col[k]]) for k in cands}
            if members:
                scored_cov.append(sum(1 for v in scores.values() if not math.isnan(v)) / len(members))
            if len(cands) < h.min_universe:
                return {}
            names = select(scores, h)
            if not names:
                return {}
            rebal.append((str(d), books["STRAT"].equity(px), names))
            n = len(names)
            return {"STRAT": [(s, None) for s in names],
                    "MIX": [("SPY", 0.5, 0.0)] + [(s, 0.5 / n) for s in names],
                    "EW": [(s, None) for s in sorted(cands)]}

        before = {k: (b.traded, navs[k][-1] if navs[k] else CAPITAL) for k, b in books.items()}
        out = runner.step(px, signal_fn, fresh=today if strict else None)
        for k, b in books.items():
            turn[k] += (b.traded - before[k][0]) / before[k][1]      # operado / patrimonio del día anterior
        dates.append(d)
        for k, v in out.items():
            navs[k].append(v)
        spy_px.append(frow[spy])
    # stats.py espera la clave MOM para la cartera candidata.
    series = {"MOM": navs["STRAT"], "EW": navs["EW"], "MIX": navs["MIX"], "SPY": spy_px}
    summary = S.summarize(dates, series)
    res = {"hypothesis": h.name, "version": h.version, "kind": h.kind, "hyp_sha256": h.sha256,
           "universe": label, "cost_side": cost_side, "strict_prices": strict, "start": START, "end": END,
           "sessions": len(dates), "rebalances": len(rebal),
           "avg_names": float(np.mean([len(r[2]) for r in rebal])) if rebal else 0.0,
           "turnover_per_year": {k: v / max(len(dates) / 252, 1e-9) for k, v in turn.items()},
           "deferred": {k: b.deferred for k, b in books.items()},
           "summary": summary, "criteria": criteria(summary, h.kind)}
    if coverage:
        cv = sorted(coverage)
        res["coverage"] = {"min": cv[0], "median": cv[len(cv) // 2], "signals": len(cv)}
        res["unmatched_top"] = sorted(unmatched.items(), key=lambda kv: -kv[1])[:40]
    if scored_cov:
        sc = sorted(scored_cov)
        res["coverage_scored"] = {"min": sc[0], "median": sc[len(sc) // 2]}   # informativo: con historia para el puntaje
    if reps > 0:
        res["bootstrap"] = S.bootstrap(series, reps=reps)
    res["recent"] = recent(dates, series)
    if rebal:
        res["last_list"] = {"signal": rebal[-1][0], "names": rebal[-1][2]}
    res["_rebalances"] = rebal
    return res


RECENT = (("1m", 21), ("3m", 63), ("6m", 126), ("12m", 252))


def recent(dates, series: dict) -> dict:
    """Cómo viene cada cartera al último cierre (informativo: ventanas cortas, no decide nada)."""
    n = len(dates)
    out = {}
    last_year = dates[-1].year
    ytd_base = max((i for i, d in enumerate(dates) if d.year < last_year), default=None)
    for k, v in series.items():
        v = np.asarray(v, dtype=float)
        row = {lbl: float(v[-1] / v[n - 1 - w] - 1) for lbl, w in RECENT if n - 1 - w >= 0}
        if ytd_base is not None:
            row["ytd"] = float(v[-1] / v[ytd_base] - 1)
        out["STRAT" if k == "MOM" else k] = row
    out["as_of"] = str(dates[-1])
    return out


def criteria(summary: dict, kind: str) -> dict:
    base = S.criteria(summary)       # C1 de retorno, C2, C2b
    if kind == "retorno":
        return base
    f, p1, p2 = summary["full"], summary["p1"], summary["p2"]

    def sh(p, k):
        return p[k]["sharpe"] if p[k]["sharpe"] is not None else float("-inf")

    exc = sh(f, "MOM") - sh(f, "EW")
    c1 = exc >= SHARPE_MIN_EXCESS and sh(p1, "MOM") > sh(p1, "EW") and sh(p2, "MOM") > sh(p2, "EW")
    return base | {"C1": bool(c1), "sharpe_excess_vs_ew": exc,
                   "sharpe_excess_p1": sh(p1, "MOM") - sh(p1, "EW"), "sharpe_excess_p2": sh(p2, "MOM") - sh(p2, "EW")}


def decide(primary: dict, c3: dict | None, kind: str = "retorno") -> str:
    cv = primary.get("coverage") or {}
    if not cv or cv["median"] < DATA.COVERAGE_MEDIAN or cv["min"] < DATA.COVERAGE_MIN:
        return f"⛔ Sin veredicto: cobertura insuficiente {cv}"
    c = primary["criteria"]
    if not c["C1"]:
        return "❌ Falla C1 → se rechaza la hipótesis."
    if not (c["C2"] or c["C2b"]):
        return "🟡 Pasa C1, fallan C2 y C2b → no paga su riesgo contra SPY: se rechaza como BUY."
    variant, risk = ("STRAT", "C2") if c["C2"] else ("MIX", "C2b")
    if c3 is None:
        return f"⏳ Pasan C1 y {risk} ({variant}); falta C3 (1% por lado)."
    if c3["criteria"]["C1"] and c3["criteria"][risk]:
        out = f"✅ {variant} pasa C1, {risk} y C3 → papel prospectivo, no capital."
    else:
        return f"❌ {variant} no sostiene C1 y {risk} con 1% por lado → se rechaza."
    weak = (primary.get("bootstrap") or {}).get("cagr_mom_ew" if kind == "retorno" else "sharpe_mom_ew", {})
    if weak and weak.get("lo", 0) <= 0:
        out += " Evidencia estadística débil (IC del exceso incluye 0)."
    return out


def git_commit() -> str:
    try:
        return subprocess.run(["git", "-C", str(ROOT), "rev-parse", "--short", "HEAD"], capture_output=True,
                              text=True).stdout.strip() or "?"
    except OSError:
        return "?"


def source_of(h: Hypothesis) -> str:
    return inspect.getsource(h.score)
