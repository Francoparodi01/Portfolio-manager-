"""Auditoría de SELL y veto (pre-registro: research/sell_veto/PREREGISTRO.md, contrato: research/sell_veto/contract.json).

    python scripts/sell_veto_audit.py                 # últimos 180 días + cohorte prospectiva
    python scripts/sell_veto_audit.py --days 365

Solo lectura: decision_log, positions y portfolio_snapshots (DB) + precios USD de yfinance. No escribe en la DB.
Necesita DATABASE_URL apuntando a la base (desde el host: el host real, no "db").

Por cada venta del bot compara cuatro carteras, en relación con mantener (HOLD):
  SELL + efectivo  = −r_X − c          SELL + SPY = r_SPY − r_X − 2c
  selectividad     = r_otras − r_X      (vender X frente a vender otra posición del mismo día)
Veto: discriminación = retorno de los planes permitidos − retorno de los bloqueados, por lado y motivo.
"""
from __future__ import annotations

import argparse
import asyncio
from bisect import bisect_left, bisect_right
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sys
from typing import Callable, Optional

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
CONTRACT = json.loads((ROOT / "research" / "sell_veto" / "contract.json").read_text(encoding="utf-8"))
REGISTERED_AT = pd.Timestamp(CONTRACT["registered_at"])
HORIZONS = ("5d", "20d")
COST = float(CONTRACT["cost_per_operation"])
COST_HI = float(CONTRACT["sensitivity_cost_per_operation"])
MIN_N = int(CONTRACT["decision_rule"]["min_n"])
MIN_DATES = int(CONTRACT["decision_rule"]["min_dates"])
MAX_AGE = timedelta(days=int(CONTRACT["holdings_max_age_days"]))
SELL_ACTIONS = ("SELL", "SELL_PARTIAL", "SELL_FULL")
MIN_PLACEBO_SHARE = float(CONTRACT["decision_rule"]["min_placebo_share"])
# Categorías canónicas de learning_shadow.classify_block_reason.
JUDGMENT = {"SCORE_GUARD", "RISK_REWARD", "EVENT_RISK", "RISK_GATE"}
MECHANICAL = {"MIN_TRADE_OR_NOMINAL", "MIN_WEIGHT_DELTA", "FUNDING", "PRICE_INTEGRITY"}
EXCLUDED = {"SPY", "TQQQ", "SQQQ", "SPXL", "SPXS", "UPRO", "SPXU", "SOXL", "SOXS", "QLD", "QID", "SSO", "SDS", "SH",
            "PSQ", "TECL", "TECS", "VXX", "UVXY", "SVXY", "VIXY", "TNA", "TZA", "FAS", "FAZ", "NUGT", "DUST", "LABU",
            "LABD", "TMF", "TBT"}


def span(h: str) -> int:
    return int(h.rstrip("d"))


# --------------------------------------------------------------------------- precios


class Prices:
    """Cierres diarios por símbolo; retorno con la convención de update_outcomes (días calendario)."""

    def __init__(self, series: dict[str, pd.Series]):
        self.data = {}
        for sym, s in series.items():
            s = s.dropna()
            if len(s):
                self.data[sym] = ([d.date() if hasattr(d, "date") else d for d in s.index], s.to_numpy(dtype=float))

    def ret(self, sym: Optional[str], day: date, days: int) -> Optional[float]:
        if not sym or sym not in self.data:
            return None
        ds, cs = self.data[sym]
        i = bisect_right(ds, day) - 1
        j = bisect_left(ds, day + timedelta(days=days))
        if i < 0 or j >= len(ds) or cs[i] <= 0:
            return None
        return float(cs[j] / cs[i] - 1)


# --------------------------------------------------------------------------- cartera del día


class Holdings:
    """Último snapshot de positions ≤ instante, con antigüedad máxima. {ticker: asset_type}."""

    def __init__(self, frame: pd.DataFrame):
        self.times, self.sets = [], []
        if frame.empty:
            return
        f = frame.copy()
        f["scraped_at"] = pd.to_datetime(f["scraped_at"], utc=True)
        for ts, g in f.groupby("scraped_at", sort=True):
            self.times.append(ts)
            self.sets.append({str(t).upper(): (str(a).upper() if a is not None else None)
                              for t, a in zip(g["ticker"], g["asset_type"])})

    def at(self, ts) -> Optional[dict]:
        ts = pd.Timestamp(ts)
        ts = ts.tz_localize("UTC") if ts.tzinfo is None else ts
        k = bisect_right(self.times, ts) - 1
        if k < 0 or ts - self.times[k] > MAX_AGE:
            return None
        return self.sets[k]


# --------------------------------------------------------------------------- ventas


def sell_events(sells: pd.DataFrame, holdings: Holdings, usd: Callable[[str, Optional[str]], Optional[str]],
                prices: Prices, horizons=HORIZONS) -> pd.DataFrame:
    """Una fila por venta: r_X, r_SPY y r medio de las otras posiciones del día (placebo), por horizonte."""
    sold_by_day: dict[str, set] = {}
    for d, t in zip(sells["date"], sells["ticker"]):
        sold_by_day.setdefault(d, set()).add(str(t).upper())
    rows = []
    for r in sells.itertuples(index=False):
        ticker = str(r.ticker).upper()
        day = date.fromisoformat(r.date)
        held = holdings.at(r.decided_at)
        sym = usd(ticker, (held or {}).get(ticker) or "CEDEAR")
        others = []
        if held:
            for t, at in held.items():
                if t == ticker or t in sold_by_day.get(r.date, set()):
                    continue
                s = usd(t, at)
                if s and s not in EXCLUDED and s != sym:
                    others.append(s)
        row = {"id": r.id, "decided_at": r.decided_at, "date": r.date, "ticker": ticker, "sym": sym,
               "decision_type": getattr(r, "decision_type", None), "has_holdings": held is not None,
               "amount_ars": getattr(r, "amount_ars", None),
               "n_others": len(set(others))}
        for h in horizons:
            n = span(h)
            row[f"r_x_{h}"] = prices.ret(sym, day, n)
            row[f"r_spy_{h}"] = prices.ret("SPY", day, n)
            vals = [v for v in (prices.ret(s, day, n) for s in sorted(set(others))) if v is not None]
            row[f"r_others_{h}"] = float(np.mean(vals)) if vals else None
        rows.append(row)
    return pd.DataFrame(rows)


def portfolio_values(ev: pd.DataFrame, h: str, cost: float) -> dict[str, pd.Series]:
    """Resultado de cada cartera relativo a HOLD, por venta."""
    rx = pd.to_numeric(ev[f"r_x_{h}"], errors="coerce")
    rs = pd.to_numeric(ev[f"r_spy_{h}"], errors="coerce")
    ro = pd.to_numeric(ev[f"r_others_{h}"], errors="coerce")
    return {"hold_r_x": rx, "sell_cash": -rx - cost, "sell_spy": rs - rx - 2 * cost, "select": ro - rx}


def weighted_mean(values: pd.Series, weights: pd.Series) -> Optional[float]:
    """Media ponderada por el monto vendido (informativa, sin inferencia)."""
    w = pd.to_numeric(weights, errors="coerce")
    ok = values.notna() & w.notna() & (w > 0)
    return float((values[ok] * w[ok]).sum() / w[ok].sum()) if ok.any() else None


def summarize(dates: pd.Series, values: pd.Series, h: str, interval) -> dict:
    ok = values.notna()
    v, d = values[ok].astype(float), dates[ok]
    if not len(v):
        return {"n": 0, "n_dates": 0, "mean": None, "lower": None, "upper": None}
    ci = interval(d, v, h)
    return {"n": int(len(v)), "n_dates": int(d.nunique()), "mean": float(v.mean()),
            "lower": ci.get("lower"), "upper": ci.get("upper")}


def contract_sample(ev: pd.DataFrame, min_n: int = MIN_N, min_dates: int = MIN_DATES) -> tuple[Optional[pd.DataFrame], dict]:
    """Primeras k ventas maduras (con r_X y r_SPY a 5d), el menor k con min_n ventas en min_dates fechas."""
    ok = ev[pd.to_numeric(ev["r_x_5d"], errors="coerce").notna() & pd.to_numeric(ev["r_spy_5d"], errors="coerce").notna()]
    ok = ok.sort_values("decided_at", kind="stable")
    seen = set()
    for k, d in enumerate(ok["date"], start=1):
        seen.add(d)
        if k >= min_n and len(seen) >= min_dates:
            return ok.iloc[:k], {"n": k, "dates": len(seen), "reached": True}
    return None, {"n": int(len(ok)), "dates": int(ok["date"].nunique()), "reached": False}


def contract_verdict(sample: pd.DataFrame, interval, cost: float = COST, freeze_ok: Optional[bool] = True) -> dict:
    """Veredicto del contrato. Sin freeze verificado OK o con ventas sin madurar a 20d, no hay veredicto."""
    matured_20 = int((pd.to_numeric(sample["r_x_20d"], errors="coerce").notna()
                      & pd.to_numeric(sample["r_spy_20d"], errors="coerce").notna()).sum())
    placebo = int(pd.to_numeric(sample["r_others_5d"], errors="coerce").notna().sum())
    base = {"n": len(sample), "matured_20d": matured_20, "with_placebo": placebo}
    if freeze_ok is not True:
        return base | {"verdict": "SIN_VEREDICTO_FREEZE"}
    if matured_20 < len(sample):
        return base | {"verdict": "ESPERANDO_20D"}
    p1 = summarize(sample["date"], portfolio_values(sample, "5d", cost)["sell_spy"], "5d", interval)
    p2 = summarize(sample["date"], portfolio_values(sample, "5d", cost)["select"], "5d", interval)
    d = summarize(sample["date"], portfolio_values(sample, "20d", cost)["sell_spy"], "20d", interval)
    ok1 = p1["lower"] is not None and p1["lower"] > 0
    ok2 = placebo >= MIN_PLACEBO_SHARE * len(sample) and p2["lower"] is not None and p2["lower"] > 0
    okd = d["mean"] is not None and d["mean"] > 0
    base |= {"P1": p1, "P2": p2, "D": d, "P1_ok": ok1, "P2_ok": ok2, "D_ok": okd,
             "placebo_ok": placebo >= MIN_PLACEBO_SHARE * len(sample)}
    if ok1 and ok2 and okd:
        verdict = "APRUEBA"
    elif p1["upper"] is not None and p1["upper"] < 0:
        verdict = "RECHAZA"
    else:
        verdict = "NO_CONCLUYENTE"
    return base | {"verdict": verdict}


# --------------------------------------------------------------------------- veto


def classify(reason) -> str:
    from src.analysis.learning_shadow import classify_block_reason

    return classify_block_reason(None if reason is None or (isinstance(reason, float) and np.isnan(reason)) else str(reason))


def veto_frame(plans: pd.DataFrame, holdings: Holdings, usd, prices: Prices, horizons=HORIZONS) -> pd.DataFrame:
    rows = []
    for r in plans.itertuples(index=False):
        ticker = str(r.ticker).upper()
        held = holdings.at(r.decided_at) or {}
        sym = usd(ticker, held.get(ticker) or "CEDEAR")
        day = date.fromisoformat(r.date)
        reason = getattr(r, "block_reason", None)
        blocked = str(r.status).upper() == "BLOCKED"
        row = {"id": r.id, "date": r.date, "ticker": ticker, "sym": sym, "side": "SELL" if r.decision in SELL_ACTIONS else "BUY",
               "blocked": blocked, "block_reason": reason,
               "block_category": classify(reason) if blocked else None}
        for h in horizons:
            row[f"r_x_{h}"] = prices.ret(sym, day, span(h))
            row[f"r_spy_{h}"] = prices.ret("SPY", day, span(h))
        rows.append(row)
    return pd.DataFrame(rows)


def veto_metrics(vf: pd.DataFrame, h: str, cost: float, interval, diff_interval, scope: str = "juicio") -> dict:
    """Por lado. Resultado direccional: compra = r_X; venta = −r_X (ganar por no tener el papel).

    `scope="juicio"` (principal): solo bloqueos por juicio (score, riesgo/retorno, evento, riesgo de mercado);
    los mecánicos (fondos, monto mínimo, delta de peso, integridad de precio) y OTHER quedan afuera.
    `scope="todos"`: todos los bloqueos (secundario).
    """
    out = {}
    if scope == "juicio" and len(vf):
        vf = vf[~vf["blocked"] | vf["block_category"].isin(JUDGMENT)]
    for side in ("BUY", "SELL"):
        f = vf[vf["side"] == side]
        rx = pd.to_numeric(f[f"r_x_{h}"], errors="coerce")
        rs = pd.to_numeric(f[f"r_spy_{h}"], errors="coerce")
        directional = rx if side == "BUY" else -rx
        a, b = ~f["blocked"], f["blocked"]
        disc = diff_interval(f["date"][a & directional.notna()], directional[a & directional.notna()],
                             f["date"][b & directional.notna()], directional[b & directional.notna()], h)
        blk = b & rx.notna() & rs.notna()
        if side == "BUY":
            avoided_vs_spy = (rs - rx)[blk]                   # lo que ganó comprar SPY en vez del vetado
            missed = (rx - rs)[blk] > 2 * cost                # vetados que le habrían ganado a SPY con costos
        else:
            avoided_vs_spy = (rx - rs)[blk]                   # venta vetada = siguió en el papel en vez de pasar a SPY
            missed = (rs - rx)[blk] > 2 * cost                # vetos que impidieron una venta rentable
        reasons = (f[b].assign(dir=directional[b]).groupby(f[b]["block_category"].fillna("OTHER"))["dir"]
                   .agg(["count", "mean"]).sort_values("count", ascending=False).head(8))
        out[side] = {
            "allowed": int((a & directional.notna()).sum()), "blocked": int((b & directional.notna()).sum()),
            "allowed_mean": float(directional[a].mean()) if directional[a].notna().any() else None,
            "blocked_mean": float(directional[b].mean()) if directional[b].notna().any() else None,
            "discrimination": {"estimate": disc.get("estimate"), "lower": disc.get("lower"), "upper": disc.get("upper")},
            "avoided_vs_spy": float(avoided_vs_spy.mean()) if len(avoided_vs_spy) else None,
            "missed_share": float(missed.mean()) if len(missed) else None,
            "missed_n": int(missed.sum()) if len(missed) else 0,
            "by_reason": [(str(k), int(v["count"]), None if pd.isna(v["mean"]) else float(v["mean"]))
                          for k, v in reasons.iterrows()],
        }
    return out


# --------------------------------------------------------------------------- carga (DB solo lectura)


def split_intentions(plan_rows: pd.DataFrame, dedupe) -> pd.DataFrame:
    """Permitidos (APPROVED ∪ EXECUTED) se deduplican juntos; bloqueados aparte. Una intención (ticker, lado, día)
    que aparece en los dos grupos es ambigua: se excluye de ambos y se cuenta en `ambiguous`."""
    status = plan_rows["status"].fillna("").astype(str).str.upper()
    allowed = dedupe(plan_rows[status.isin(["APPROVED", "EXECUTED"])])
    blocked = dedupe(plan_rows[status.eq("BLOCKED")])

    def key(f):
        return f["ticker"].astype(str).str.upper() + "|" + f["decision"].astype(str) + "|" + f["date"].astype(str)

    both = set(key(allowed)) & set(key(blocked))
    out = pd.concat([allowed[~key(allowed).isin(both)], blocked[~key(blocked).isin(both)]], ignore_index=True)
    out.attrs["ambiguous"] = len(both)
    return out


@dataclass
class Loaded:
    sells: pd.DataFrame
    plans: pd.DataFrame
    holdings: pd.DataFrame
    canonical: dict = field(default_factory=dict)
    freeze_ok: Optional[bool] = None


async def load(database_url: str, days: int, owner: Optional[int]) -> Loaded:
    import asyncpg

    from src.analysis.audit_inference import decision_dates
    from src.analysis.rules_freeze import check_manifest, load_manifest
    from src.analysis.unified_audit import dedupe_intentions
    from src.analysis.viability_audit import (ViabilityAuditConfig, _attach_benchmark_returns, _compute_horizon_metrics,
                                              _prepare_frame, _scope_mask, load_benchmark_candles,
                                              load_viability_decision_log)

    # La ventana nunca deja afuera ventas prospectivas: cubre desde el registro aunque pasen más de `days`.
    since_reg = (pd.Timestamp.now(tz="UTC") - REGISTERED_AT).days + 2
    vcfg = ViabilityAuditConfig(database_url=database_url, days=max(days, since_reg))
    frame = await load_viability_decision_log(vcfg)
    df = _prepare_frame(frame, HORIZONS)
    df["date"] = decision_dates(df["decided_at"]).values
    canonical = {}
    try:
        _attach_benchmark_returns(df, await load_benchmark_candles(vcfg), HORIZONS)
        bot = df[_scope_mask(df, "bot_only")]
        m = _compute_horizon_metrics(bot[bot["decision"].isin(SELL_ACTIONS)], scope="bot_only", horizon="5d",
                                     cost=vcfg.cost_bps / 10_000)
        canonical = {"n": m.n_excess, "excess": m.excess_ev, "interval": m.excess_interval}
    except Exception as exc:  # noqa: BLE001 - el control canónico es informativo
        canonical = {"error": repr(exc)[:160]}

    sells = df[_scope_mask(df, "bot_only") & df["decision"].isin(SELL_ACTIONS)].copy()
    plan_rows = df[df["source"].fillna("").str.lower().eq("execution_plan")
                   & df["status"].fillna("").str.upper().isin(["APPROVED", "EXECUTED", "BLOCKED"])]
    plans = split_intentions(plan_rows, dedupe_intentions)

    dsn = database_url.replace("postgresql+asyncpg://", "postgresql://")
    conn = await asyncpg.connect(dsn)
    try:
        cols = {r["column_name"] for r in await conn.fetch(
            "SELECT column_name FROM information_schema.columns WHERE table_name = 'decision_log'")}
        want = [c for c in ("block_reason", "decision_type", "executed_amount_ars") if c in cols]
        ids = [int(i) for i in pd.concat([plans["id"], sells["id"]]).dropna().unique()]
        if want and ids:
            sel = ", ".join("decision_type AS dt" if c == "decision_type" else c for c in want)
            extra = await conn.fetch(f"SELECT id, {sel} FROM decision_log WHERE id = ANY($1::bigint[])", ids)
            ex = pd.DataFrame([dict(r) for r in extra])
            if len(ex):
                if "block_reason" in ex:
                    plans = plans.merge(ex[["id", "block_reason"]], on="id", how="left")
                keep = [c for c in ("dt", "executed_amount_ars") if c in ex]
                sells = sells.merge(ex[["id"] + keep], on="id", how="left")
                if "dt" in sells:
                    sells["decision_type"] = sells.get("decision_type", pd.Series(index=sells.index)).fillna(sells["dt"])
                if "executed_amount_ars" in sells:
                    sells["amount_ars"] = pd.to_numeric(sells["executed_amount_ars"], errors="coerce")
        since = (pd.to_datetime(df["decided_at"], utc=True).min() - MAX_AGE - timedelta(days=1)) if len(df) else None
        snap_cols = {r["column_name"] for r in await conn.fetch(
            "SELECT column_name FROM information_schema.columns WHERE table_name = 'portfolio_snapshots'")}
        owner_sql = " AND ps.owner_chat_id = $2" if owner is not None and "owner_chat_id" in snap_cols else ""
        params = [since.to_pydatetime() if since is not None else datetime(2000, 1, 1, tzinfo=timezone.utc)]
        if owner_sql:
            params.append(owner)
        hrows = await conn.fetch(
            "SELECT ps.scraped_at, p.ticker, p.asset_type FROM positions p "
            "JOIN portfolio_snapshots ps ON ps.snapshot_id = p.snapshot_id "
            f"WHERE ps.scraped_at >= $1 AND COALESCE(p.market_value, 0) > 0{owner_sql}", *params)
        holdings = pd.DataFrame([dict(r) for r in hrows], columns=["scraped_at", "ticker", "asset_type"])
    finally:
        await conn.close()

    freeze_ok = None
    manifest = load_manifest()
    if manifest is not None:
        freeze_ok = check_manifest(manifest)["status"] == "FROZEN_OK"
    for f in (sells, plans):
        for c in ("block_reason", "decision_type", "amount_ars"):
            if c not in f.columns:
                f[c] = None
    return Loaded(sells=sells, plans=plans, holdings=holdings, canonical=canonical, freeze_ok=freeze_ok)


def fetch_usd(symbols, start: date) -> Prices:
    import yfinance as yf

    syms = sorted({s for s in symbols if s} | {"SPY"})
    series = {}
    for i in range(0, len(syms), 100):
        chunk = syms[i:i + 100]
        data = yf.download(chunk, start=start.isoformat(), interval="1d", auto_adjust=True, progress=False, threads=True)
        close = data["Close"] if isinstance(data.columns, pd.MultiIndex) else data[["Close"]].set_axis(chunk, axis=1)
        for c in close.columns:
            series[str(c).upper()] = close[c]
    return Prices(series)


# --------------------------------------------------------------------------- salida


def _p(x) -> str:
    return "—" if x is None else f"{x:+.2%}"


def _ci(s: dict) -> str:
    return f"{_p(s['mean'])} [{_p(s['lower'])}; {_p(s['upper'])}] n={s['n']} fechas={s['n_dates']}"


def report(ld: Loaded, ev: pd.DataFrame, vf: pd.DataFrame, interval, diff_interval) -> tuple[list[str], dict]:
    out, dump = [], {"contract": CONTRACT["version"], "freeze_ok": ld.freeze_ok, "canonical": ld.canonical}
    c = ld.canonical
    if "excess" in c:
        iv = c.get("interval") or {}
        out.append(f"Control canónico (/auditoria, CEDEAR ARS): ventas del bot a 5d, exceso neto contra SPY "
                   f"{_p(c['excess'])} [{_p(iv.get('lower'))}; {_p(iv.get('upper'))}] n={c['n']}")
    else:
        out.append(f"Control canónico no disponible: {c.get('error')}")

    retro = ev[pd.to_datetime(ev["decided_at"], utc=True) < REGISTERED_AT] if len(ev) else ev
    pros = ev[pd.to_datetime(ev["decided_at"], utc=True) >= REGISTERED_AT] if len(ev) else ev
    out.append(f"\n== Ventas, retrospectivo EXPLORATORIO (antes de {REGISTERED_AT.date()}): {len(retro)} ventas · "
               f"con cartera del día {int(retro['has_holdings'].sum()) if len(retro) else 0} · "
               f"con precio USD {int(retro['r_x_5d'].notna().sum()) if len(retro) else 0}")
    dump["retro"] = {}
    for h in HORIZONS:
        if not len(retro):
            break
        vals = portfolio_values(retro, h, COST)
        res = {k: summarize(retro["date"], v, h, interval) for k, v in vals.items()}
        dump["retro"][h] = res
        out.append(f"   {h}: HOLD r_X {_ci(res['hold_r_x'])}")
        out.append(f"        SELL+efectivo {_ci(res['sell_cash'])}")
        out.append(f"        SELL+SPY      {_ci(res['sell_spy'])}")
        out.append(f"        selectividad  {_ci(res['select'])}")
    if len(retro):
        w = retro.get("amount_ars")
        if w is not None and pd.to_numeric(w, errors="coerce").notna().any():
            v5 = portfolio_values(retro, "5d", COST)
            out.append(f"   ponderado por monto vendido (informativo): SELL+SPY 5d {_p(weighted_mean(v5['sell_spy'], w))} · "
                       f"selectividad 5d {_p(weighted_mean(v5['select'], w))}")
        out.append(f"   con placebo válido: {int(retro['r_others_5d'].notna().sum())}/{len(retro)}")
    if len(retro) and retro["decision_type"].notna().any():
        for dt, g in retro.groupby(retro["decision_type"].fillna("(sin tipo)")):
            v = portfolio_values(g, "5d", COST)
            out.append(f"   {dt}: SELL+SPY 5d {_p(v['sell_spy'].mean())} · selectividad 5d {_p(v['select'].mean())} · n={len(g)}")

    sample, prog = contract_sample(pros) if len(pros) else (None, {"n": 0, "dates": 0, "reached": False})
    dump["prospective_progress"] = prog
    out.append(f"\n== Ventas, PROSPECTIVO (contrato {CONTRACT['version']}, desde {REGISTERED_AT}): "
               f"{prog['n']}/{MIN_N} ventas maduras en {prog['dates']}/{MIN_DATES} fechas · freeze "
               f"{'OK' if ld.freeze_ok else 'NO OK' if ld.freeze_ok is False else 'sin verificar'}")
    if len(pros):
        out.append(f"   con placebo válido: {int(pros['r_others_5d'].notna().sum())}/{len(pros)} "
                   f"(el contrato exige ≥ {MIN_PLACEBO_SHARE:.0%} de la muestra)")
    if sample is not None:
        v = contract_verdict(sample, interval, COST, ld.freeze_ok)
        v_hi = contract_verdict(sample, interval, COST_HI, ld.freeze_ok)
        dump["verdict"], dump["verdict_cost_hi"] = v, v_hi
        if v["verdict"] == "SIN_VEREDICTO_FREEZE":
            out.append("   ⛔ Sin veredicto: el freeze de producción no está verificado como OK.")
        elif v["verdict"] == "ESPERANDO_20D":
            out.append(f"   Muestra completa a 5d; esperando maduración a 20d ({v['matured_20d']}/{v['n']}).")
        else:
            out.append(f"   P1 SELL+SPY 5d {_ci(v['P1'])} {'✅' if v['P1_ok'] else '❌'}")
            out.append(f"   P2 selectividad 5d {_ci(v['P2'])} {'✅' if v['P2_ok'] else '❌'}"
                       + ("" if v["placebo_ok"] else " (placebo insuficiente)"))
            out.append(f"   D  SELL+SPY 20d {_ci(v['D'])} {'✅' if v['D_ok'] else '❌'}")
            out.append(f"   → {v['verdict']} (con 1% por operación: {v_hi['verdict']})")
    else:
        out.append("   en curso: no evaluable")

    dump["veto"] = {}
    blocked = vf[vf["blocked"]] if len(vf) else vf
    cats = blocked["block_category"].fillna("OTHER").value_counts().to_dict() if len(blocked) else {}
    out.append(f"\n== Veto, retrospectivo DESCRIPTIVO: {int((~vf['blocked']).sum()) if len(vf) else 0} intenciones permitidas · "
               f"{len(blocked)} bloqueadas · {vf.attrs.get('ambiguous', ld.plans.attrs.get('ambiguous', 0))} ambiguas "
               f"excluidas (deduplicadas por ticker, lado y día)")
    out.append("   bloqueos por categoría: " + (" · ".join(f"{k} {v}" for k, v in cats.items()) or "—")
               + f" · juicio = {', '.join(sorted(JUDGMENT))}")
    for scope in ("juicio", "todos"):
        dump["veto"][scope] = {}
        for h in HORIZONS:
            if not len(vf):
                break
            m = veto_metrics(vf, h, COST, interval, diff_interval, scope=scope)
            dump["veto"][scope][h] = m
            for side, s in m.items():
                if not s["allowed"] and not s["blocked"]:
                    continue
                d = s["discrimination"]
                out.append(f"   [{scope}] {h} {side}: permitidos {_p(s['allowed_mean'])} (n={s['allowed']}) · bloqueados "
                           f"{_p(s['blocked_mean'])} (n={s['blocked']}) · discriminación {_p(d['estimate'])} "
                           f"[{_p(d['lower'])}; {_p(d['upper'])}] · bloqueados contra SPY {_p(s['avoided_vs_spy'])} · "
                           f"oportunidades perdidas {s['missed_n']} ({_p(s['missed_share'])})")
                if h == "5d" and scope == "todos" and s["by_reason"]:
                    out.append("      por categoría: " + " · ".join(f"{k} n={n} {_p(mu)}" for k, n, mu in s["by_reason"]))
    return out, dump


def main() -> int:
    ap = argparse.ArgumentParser(description="Auditoría de SELL y veto (solo lectura)")
    ap.add_argument("--days", type=int, default=180)
    ap.add_argument("--owner-chat-id", type=int, default=None)
    args = ap.parse_args()

    from src.analysis.audit_inference import difference_interval, mean_interval
    from src.analysis.relative_strength import usd_symbol_for
    from src.core.config import get_config

    cfg = get_config()
    url = os.environ.get("DATABASE_URL") or cfg.database.url
    if "@db:" in url:
        print("⚠️ DATABASE_URL apunta al host 'db' (solo existe dentro de Docker). Desde el host usá localhost o el host real.")
    owner = args.owner_chat_id
    if owner is None:
        raw = str(getattr(cfg.scraper, "telegram_chat_id", "") or "").strip()
        owner = int(raw) if raw.isdigit() else None
    ld = asyncio.run(load(url, args.days, owner))

    def usd(t, at):
        return usd_symbol_for(t, at)[0]

    holdings = Holdings(ld.holdings)
    tickers = set(ld.sells["ticker"].astype(str).str.upper()) | set(ld.plans["ticker"].astype(str).str.upper())
    syms = {usd(t, "CEDEAR") for t in tickers} | {usd(t, a) for t, a in zip(ld.holdings["ticker"], ld.holdings["asset_type"])}
    dates = pd.to_datetime(pd.concat([ld.sells["decided_at"], ld.plans["decided_at"]]), utc=True)
    start = (dates.min() - timedelta(days=15)).date() if len(dates) else date.today() - timedelta(days=200)
    print(f"Ventas {len(ld.sells)} · planes {len(ld.plans)} · snapshots de cartera {ld.holdings['scraped_at'].nunique()} · "
          f"bajando {len(syms)} símbolos USD desde {start}...")
    prices = fetch_usd(syms, start)
    ev = sell_events(ld.sells, holdings, usd, prices) if len(ld.sells) else pd.DataFrame(
        columns=["decided_at", "date", "has_holdings", "decision_type"] + [f"{p}_{h}" for p in ("r_x", "r_spy", "r_others") for h in HORIZONS])
    vf = veto_frame(ld.plans, holdings, usd, prices) if len(ld.plans) else pd.DataFrame(columns=["blocked", "side"])
    lines, dump = report(ld, ev, vf, mean_interval, difference_interval)
    for line in lines:
        print(line)
    dest = ROOT / "outputs" / "sell_veto" / datetime.now().strftime("%Y%m%d-%H%M")
    dest.mkdir(parents=True, exist_ok=True)
    (dest / "resultado.json").write_text(json.dumps(dump, indent=1, default=str), encoding="utf-8")
    ev.to_csv(dest / "ventas.csv", index=False)
    vf.to_csv(dest / "planes.csv", index=False)
    print(f"→ {dest.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
