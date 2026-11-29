"""Tendencia de mercado al decidir vs. resultado de la decisión (solo lectura).

Uso (cmd): docker exec -i cocos_scheduler python - < tools\\trend_vs_outcomes.py

Población y métrica = las del holdout: decisiones bot_only de la auditoría de viabilidad,
exceso neto contra SPY CEDEAR ARS (75 pb), horizontes 5/10/20/40d. Tendencia = retorno de
SPY CEDEAR en las últimas L ruedas, con el último cierre ANTERIOR al día de la decisión.

PRUEBA PRIMARIA, fijada antes de correr (29/11/2026 14:05 ART): compras (BUY), horizonte
5d, L = 20 ruedas. Hipótesis: comprar con SPY a 20 ruedas en alza rinde más que en baja.
Si UP - DOWN > 0 con IC95 por bloques de fecha > 0, se propone el candidato 8 "sin compras
nuevas si SPY a 20 ruedas <= 0" para el A/B. Todo lo demás es exploratorio (48 celdas:
se esperan ~2 falsos positivos al 95%).
"""
import asyncio
import os
import sys
from bisect import bisect_left
from datetime import datetime

import numpy as np
import pandas as pd

sys.path.insert(0, "/app")
from src.analysis.audit_inference import DEFAULT_POLICY, decision_dates, horizon_block_length, mean_interval
from src.analysis.date_block_statistics import date_draws
from src.analysis.holdout_contract import _side
from src.analysis.viability_audit import (
    SELL_ACTIONS, ViabilityAuditConfig, _attach_benchmark_returns, _prepare_frame, _scope_mask,
    load_benchmark_candles, load_viability_decision_log,
)

LOOKBACKS = (5, 10, 20, 40)
COST = 0.0075


def spy_trend(days, closes, decided, lookback):
    out = []
    for day in decided:
        i = bisect_left(days, day) - 1          # último cierre anterior al día de la decisión
        out.append(closes[i] / closes[i - lookback] - 1.0 if i - lookback >= 0 else np.nan)
    return np.array(out)


def diff_interval(dates, values, up, horizon, policy=DEFAULT_POLICY):
    """UP - DOWN con bootstrap por bloques de fecha dentro de cada grupo."""
    block = horizon_block_length(horizon)
    groups = []
    for mask in (up, ~up):
        frame = pd.DataFrame({"d": dates[mask], "v": values[mask]}).dropna()
        by = frame.groupby("d")["v"].agg(["sum", "count"]).sort_index()
        groups.append((by["sum"].to_numpy(), by["count"].to_numpy()))
    if any(len(s) < 2 * block for s, _ in groups):
        return None, None, None
    est = groups[0][0].sum() / groups[0][1].sum() - groups[1][0].sum() / groups[1][1].sum()
    draws = []
    gens = [date_draws(len(s), block, policy.bootstrap_resamples, policy.bootstrap_seed + k)
            for k, (s, _) in enumerate(groups)]
    for ia, ib in zip(*gens):
        (sa, ca), (sb, cb) = groups
        draws.append(sa[ia].sum() / ca[ia].sum() - sb[ib].sum() / cb[ib].sum())
    lo, hi = np.percentile(draws, [2.5, 97.5])
    return est, lo, hi


def pct(x):
    return "   —  " if x is None or pd.isna(x) else f"{x * 100:+6.2f}"


async def main():
    cfg = ViabilityAuditConfig(database_url=os.environ["DATABASE_URL"], days=365)
    frame = await load_viability_decision_log(cfg)
    candles = sorted(await load_benchmark_candles(cfg))
    df = _prepare_frame(frame, cfg.horizons)
    _attach_benchmark_returns(df, candles, cfg.horizons)
    df = df[_scope_mask(df, "bot_only")].copy()
    days = [d for d, _ in candles]
    closes = [c for _, c in candles]
    decided = pd.to_datetime(df["decided_at"], utc=True).dt.tz_convert("America/Argentina/Buenos_Aires").dt.date
    dates = decision_dates(df["decided_at"]).to_numpy()
    side = _side(df["decision"])
    action = df["decision"].astype(str).str.upper().str.strip()
    is_sell = action.isin(SELL_ACTIONS).to_numpy()
    is_buy = (action == "BUY").to_numpy()
    rows = []
    print(f"bot_only: {len(df)} decisiones ({int(is_buy.sum())} compras, {int(is_sell.sum())} ventas), "
          f"{len(set(dates))} fechas, SPY {len(candles)} cierres hasta {days[-1] if days else '-'}")
    print("exceso neto vs SPY (%), UP = SPY en alza en las L ruedas previas; IC95 por bloques de fecha")
    print(f"{'lado':5} {'L':>3} {'h':>4} | {'n_up':>5} {'UP':>7} | {'n_dn':>5} {'DOWN':>7} | {'UP-DOWN':>8} [IC95]")
    for lookback in LOOKBACKS:
        trend = spy_trend(days, closes, decided, lookback)
        for horizon in cfg.horizons:
            gross = pd.to_numeric(df[f"effective_outcome_{horizon}"], errors="coerce").to_numpy()
            bench = pd.to_numeric(df[f"benchmark_return_{horizon}"], errors="coerce").to_numpy()
            excess = (gross - COST) - side * bench
            for label, sel in (("ALL", is_buy | is_sell), ("BUY", is_buy), ("SELL", is_sell)):
                ok = sel & np.isfinite(excess) & np.isfinite(trend)
                up = trend[ok] > 0
                est, lo, hi = diff_interval(dates[ok], excess[ok], up, horizon)
                m_up = mean_interval(dates[ok][up], excess[ok][up], horizon)["estimate"] if up.any() else None
                m_dn = mean_interval(dates[ok][~up], excess[ok][~up], horizon)["estimate"] if (~up).any() else None
                primary = label == "BUY" and lookback == 20 and horizon == "5d"
                rows.append(dict(side=label, lookback=lookback, horizon=horizon, n_up=int(up.sum()),
                                 n_down=int((~up).sum()), up=m_up, down=m_dn, diff=est, lower=lo, upper=hi,
                                 primary=primary))
                ci = "" if est is None else f"[{pct(lo)}; {pct(hi)}]"
                flag = " <- PRIMARIA" if primary else (" *" if lo is not None and (lo > 0 or hi < 0) else "")
                print(f"{label:5} {lookback:>3} {horizon:>4} | {int(up.sum()):5} {pct(m_up)} | "
                      f"{int((~up).sum()):5} {pct(m_dn)} | {pct(est):>8} {ci}{flag}")
    out = f"/app/logs/trend_vs_outcomes_{datetime.now():%Y%m%d_%H%M}.csv"
    pd.DataFrame(rows).to_csv(out, index=False)
    p = next(r for r in rows if r["primary"])
    verdict = ("PROPONER CANDIDATO 8" if p["lower"] is not None and p["lower"] > 0 else
               "NO CONCLUYENTE: sin candidato 8 en v4" if p["diff"] is not None else
               "SIN MUESTRA SUFICIENTE: sin candidato 8 en v4")
    print(f"\nPRUEBA PRIMARIA (BUY, L=20, 5d): {pct(p['diff'])} [{pct(p['lower'])}; {pct(p['upper'])}] "
          f"n_up={p['n_up']} n_down={p['n_down']} -> {verdict}")
    print(f"* = IC95 sin cruzar 0 (exploratorio). CSV: {out} (en logs\\ del repo)")


asyncio.run(main())
