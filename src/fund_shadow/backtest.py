"""Backtest PIT del PM de REGLAS contra SPY con los mismos depósitos.

Sólo el PM de reglas: es código fijo y no conoce el futuro. El PM con LLM no se backtestea
porque el modelo ya conoce lo que pasó (leakage); a ese sólo se lo mide hacia adelante.

Reutiliza el motor real: mismas reglas, mismos fills, mismos stops y costos. Los precios se
precargan una vez y el reloj simulado avanza rueda por rueda, así la caché sólo ve velas finales.
"""
from __future__ import annotations

import csv
import hashlib
import json
import math
import random
import statistics
from dataclasses import dataclass
from itertools import pairwise
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path

from . import ENGINE_VERSION
from .config import DEFAULT_UNIVERSE, FundConfig
from .cronista import fmt_pct, fmt_usd
from .engine import FundEngine
from .models import NY, D, iso_week_key
from .pm import run_pm
from .prices import StaticPriceProvider
from .store import Store

# Universo sin sesgo de selección evidente: ETFs sectoriales y temáticos amplios, todos vigentes antes de 2023.
ETF_UNIVERSE = ["XLK", "XLF", "XLE", "XLV", "XLI", "XLY", "XLP", "XLU", "XLB", "XLRE", "XLC", "SMH", "IGV",
                "XBI", "ITA", "XOP", "KRE", "GDX", "URA", "GLD"]
UNIVERSES = {"etf": ETF_UNIVERSE, "growth22": list(DEFAULT_UNIVERSE)}
BIASED = {"growth22": "los 22 tickers se eligieron en 2026 sabiendo que subieron: el resultado sale inflado"}
ACCOUNTS = [("BENCH_SPY", "100"), ("RULES_100", "0"), ("CORE_SAT_RULES", "70")]


@dataclass
class Params:
    start: date
    end: date
    universe: str = "etf"
    symbols: list[str] | None = None
    risk_pct: Decimal = Decimal("1")
    max_new: int = 2
    stop_atr: Decimal = Decimal("2")
    trail_atr: Decimal = Decimal("2.5")
    slippage_pct: Decimal = Decimal("0.15")
    fee_usd: Decimal = Decimal("0")
    deposit: Decimal = Decimal("100")
    bootstrap: int = 2000
    block_weeks: int = 4
    seed: int = 17
    park: bool = True


def build_config(p: Params, db_path: str) -> FundConfig:
    syms = p.symbols or UNIVERSES[p.universe]
    return FundConfig.model_validate({
        "db_path": db_path, "start_date": p.start.isoformat(), "deposit_usd": str(p.deposit),
        "risk_per_position_pct": str(p.risk_pct), "slippage_pct": str(p.slippage_pct), "fee_usd": str(p.fee_usd),
        "plan_max_backdate_minutes": 60, "park_idle_cash": p.park,
        "accounts": [{"account_id": a, "core_pct": c} for a, c in ACCOUNTS],
        "pm": {"universe": syms, "assignments": {"RULES_100": "rules", "CORE_SAT_RULES": "rules"},
               "max_new_positions_per_week": p.max_new, "stop_atr_mult": str(p.stop_atr),
               "trailing_atr_mult": str(p.trail_atr)},
    })


def preload(provider, symbols: list[str], start: date, end: date, lookback_days: int = 220) -> StaticPriceProvider:
    """Baja todo una sola vez (p. ej. de yfinance) y devuelve un proveedor en memoria."""
    bars, acts, info = {}, {}, {}
    s0 = start - timedelta(days=lookback_days)
    for s in sorted(set(symbols)):
        bars[s] = provider.bars(s, s0, end)
        acts[s] = provider.actions(s, s0, end)
        i = provider.asset_info(s)
        if i:
            info[s] = i
    return StaticPriceProvider(bars, acts, info)


def replay(p: Params, provider, out_dir: Path, progress=None) -> dict:
    out_dir.mkdir(parents=True, exist_ok=True)
    db = out_dir / "backtest.sqlite3"
    if db.exists():
        raise FileExistsError(f"ya existe {db}: usar otra carpeta para no mezclar corridas")
    cfg = build_config(p, str(db))
    now = [datetime.combine(p.start, time(7, 0), tzinfo=NY)]
    eng = FundEngine(cfg, Store(cfg.db_path), provider, lambda: now[0])
    eng.init_accounts()
    eng.sync([cfg.core_symbol] + cfg.pm.universe, p.end)
    calendar = sorted({b.session_date for b in provider.bars(cfg.core_symbol, p.start, p.end)})
    pm_weeks, blocked = set(), None
    for i, d in enumerate(calendar):
        now[0] = datetime.combine(d, time(19, 0), tzinfo=NY)
        out = eng.run(until=d)
        if out.get("blocked"):
            blocked = out["blocked"]
            break
        wk = iso_week_key(d)
        if wk not in pm_weeks:
            pm_weeks.add(wk)
            now[0] = datetime.combine(d, time(19, 15), tzinfo=NY)
            for acc in cfg.pm.assignments:
                run_pm(eng, acc)
        if progress and i % 50 == 0:
            progress(d, i, len(calendar))
    summary = summarize(eng, p, blocked)
    write_outputs(eng, p, summary, out_dir)
    return summary


# ---------------------------------------------------------------- métricas
def _series(store, acc):
    rows = store.nav_series(acc)
    return [(date.fromisoformat(r["session_date"]), D(r["nav"]), D(r["cash"]), D(r["twr_index"])) for r in rows]


def _weekly(series) -> dict[str, float]:
    last = {}
    for d, _, _, idx in series:
        last[iso_week_key(d)] = float(idx)
    keys = sorted(last)
    return {k: last[k] / last[p] - 1 for p, k in pairwise(keys)}


def block_bootstrap(x: list[float], block: int, n: int, seed: int) -> list[float]:
    if len(x) < block * 2:
        return []
    rnd = random.Random(seed)
    means = []
    for _ in range(n):
        sample = []
        while len(sample) < len(x):
            s = rnd.randrange(len(x))
            sample += [x[(s + j) % len(x)] for j in range(block)]
        means.append(sum(sample[:len(x)]) / len(x))
    return sorted(means)


def _trades(store, acc) -> list[dict]:
    out = []
    for pos in store.positions(acc).values():
        if pos.sleeve != "SAT" or not pos.closed:
            continue
        cost = sum((D(f["gross"]) + D(f["fee"]) for f in pos.fills if f["side"] == "BUY"), Decimal(0))
        sells = [f for f in pos.fills if f["side"] == "SELL"]
        exit_rule = sells[-1]["fill_rule"].split("@")[0] if sells else ""
        if exit_rule in ("MARKET_OPEN", "LIMIT_OPEN", "LIMIT"):
            exit_rule = "VENTA_PM"
        out.append({"account": acc, "symbol": pos.symbol, "opened": pos.opened, "closed": pos.closed,
                    "days": (date.fromisoformat(pos.closed) - date.fromisoformat(pos.opened)).days,
                    "cost": float(cost), "realized": float(pos.realized),
                    "ret": float(pos.realized / cost) if cost > 0 else 0.0, "exit": exit_rule})
    return out


def account_stats(store, acc: str, bench_weekly: dict | None, p: Params) -> dict:
    s = _series(store, acc)
    if len(s) < 2:
        return {"account": acc, "sessions": len(s)}
    idx = [float(x[3]) for x in s]
    daily = [b / a - 1 for a, b in pairwise(idx)]
    n = len(s)
    peak, mdd = 0.0, 0.0
    for v in idx:
        peak = max(peak, v)
        mdd = min(mdd, v / peak - 1)
    nav, dep = s[-1][1], store.total_deposits(acc)
    st = {"account": acc, "sessions": n, "first": s[0][0].isoformat(), "last": s[-1][0].isoformat(),
          "nav": float(nav), "deposits": float(dep), "pnl": float(nav - dep), "twr": idx[-1] - 1,
          "cagr": idx[-1] ** (252 / max(n - 1, 1)) - 1, "vol": statistics.pstdev(daily) * math.sqrt(252),
          "max_dd": mdd, "exposure": statistics.mean(float(1 - c / v) if v > 0 else 0.0 for _, v, c, _ in s)}
    st["sharpe0"] = (statistics.mean(daily) * 252) / st["vol"] if st["vol"] > 0 else None
    days = [x[0] for x in s[1:]]
    worst = sorted(zip(daily, days, strict=True))[:3]
    best = sorted(zip(daily, days, strict=True), reverse=True)[:3]
    st["extreme_days"] = {"worst": [(d.isoformat(), r) for r, d in worst], "best": [(d.isoformat(), r) for r, d in best]}
    tr = _trades(store, acc)
    if tr:
        wins = [t for t in tr if t["realized"] > 0]
        loss = [t for t in tr if t["realized"] <= 0]
        exits = {}
        for t in tr:
            exits[t["exit"]] = exits.get(t["exit"], 0) + 1
        st["trades"] = {"n": len(tr), "win_rate": len(wins) / len(tr),
                        "avg_win": statistics.mean(t["ret"] for t in wins) if wins else None,
                        "avg_loss": statistics.mean(t["ret"] for t in loss) if loss else None,
                        "profit_factor": (sum(t["realized"] for t in wins) / -sum(t["realized"] for t in loss))
                        if loss and sum(t["realized"] for t in loss) < 0 else None,
                        "avg_days": statistics.mean(t["days"] for t in tr), "exits": exits}
    if bench_weekly is not None and acc != "BENCH_SPY":
        w = _weekly(s)
        common = sorted(set(w) & set(bench_weekly))
        ex = [w[k] - bench_weekly[k] for k in common]
        bs = block_bootstrap(ex, p.block_weeks, p.bootstrap, p.seed)
        st["excess"] = {"weeks": len(ex), "mean_weekly": statistics.mean(ex) if ex else None,
                        "annualized": statistics.mean(ex) * 52 if ex else None,
                        "ci95_annualized": [bs[int(0.025 * len(bs))] * 52, bs[int(0.975 * len(bs)) - 1] * 52]
                        if bs else None,
                        "p_gt_0": sum(1 for m in bs if m > 0) / len(bs) if bs else None,
                        "twr_minus_bench": None}
    return st


def summarize(eng, p: Params, blocked) -> dict:
    st = eng.store
    bench_w = _weekly(_series(st, "BENCH_SPY"))
    accs = {a: account_stats(st, a, bench_w, p) for a, _ in ACCOUNTS}
    for a, s in accs.items():
        if a != "BENCH_SPY" and "excess" in s and "twr" in accs["BENCH_SPY"]:
            s["excess"]["twr_minus_bench"] = s["twr"] - accs["BENCH_SPY"]["twr"]
    runs = st.q("SELECT account_id, status, COUNT(*) n FROM agent_runs GROUP BY 1,2")
    rej = st.q("SELECT gate_reasons, COUNT(*) n FROM orders WHERE gate_result='REJECTED' GROUP BY 1 ORDER BY 2 DESC")
    code = hashlib.sha256()
    for f in sorted(Path(__file__).parent.glob("*.py")):
        code.update(f.read_bytes())
    return {"engine": ENGINE_VERSION, "code_hash": code.hexdigest()[:16], "params": {
        k: (str(v) if isinstance(v, (Decimal, date)) else v) for k, v in p.__dict__.items()},
        "universe": p.symbols or UNIVERSES[p.universe], "bias_warning": BIASED.get(p.universe) if not p.symbols else
        "universo manual: revisar si se eligió mirando resultados", "blocked": blocked, "accounts": accs,
        "pm_runs": [dict(r) for r in runs], "gate_rejections": [dict(r) for r in rej][:10]}


# ---------------------------------------------------------------- salidas
def write_outputs(eng, p: Params, summary: dict, out_dir: Path):
    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False, default=str),
                                          encoding="utf-8")
    with (out_dir / "nav_daily.csv").open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["account", "date", "nav", "cash", "twr_index", "deposits_to_date"])
        for a, _ in ACCOUNTS:
            dep = Decimal(0)
            for r in eng.store.nav_series(a):
                dep += D(r["flows"])
                w.writerow([a, r["session_date"], r["nav"], r["cash"], r["twr_index"], dep])
    with (out_dir / "trades.csv").open("w", newline="", encoding="utf-8") as fh:
        rows = [t for a, _ in ACCOUNTS for t in _trades(eng.store, a)]
        w = csv.DictWriter(fh, fieldnames=["account", "symbol", "opened", "closed", "days", "cost", "realized", "ret",
                                           "exit"])
        w.writeheader()
        w.writerows(rows)
    (out_dir / "report.md").write_text(report_md(summary), encoding="utf-8")


def report_md(s: dict) -> str:
    a = s["accounts"]
    pr = s["params"]
    L = ["# BACKTEST — PM de reglas vs SPY (simulación con dinero ficticio)", "",
         f"Período {pr['start']} → {pr['end']} · universo `{pr['universe']}` ({len(s['universe'])} tickers) · "
         f"riesgo {pr['risk_pct']}% · máx. {pr['max_new']} nuevas/semana · stop {pr['stop_atr']} ATR · "
         f"trailing {pr['trail_atr']} ATR · slippage {pr['slippage_pct']}% · aporte USD {pr['deposit']}/semana", ""]
    if s.get("bias_warning"):
        L += [f"> ⚠️ Sesgo de selección: {s['bias_warning']}.", ""]
    if s.get("blocked"):
        L += [f"> ⚠️ Corrida frenada en {s['blocked']['session']}: faltan velas {s['blocked']['missing']}.", ""]
    L += ["| Cuenta | NAV | Depositado | Resultado | TWR | CAGR | Vol. | Máx. caída | Invertido prom. |",
          "|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for k, x in a.items():
        if x.get("sessions", 0) < 2:
            continue
        L.append(f"| {k} | {fmt_usd(D(x['nav']))} | {fmt_usd(D(x['deposits']))} | {fmt_usd(D(x['pnl']))} | "
                 f"{fmt_pct(x['twr'])} | {fmt_pct(x['cagr'])} | {fmt_pct(x['vol'], False)} | {fmt_pct(x['max_dd'])} | "
                 f"{fmt_pct(x['exposure'], False)} |")
    L += ["", "## Días extremos (para detectar datos malos)", ""]
    for k, x in a.items():
        e = x.get("extreme_days")
        if e:
            L.append(f"- {k}: peores " + ", ".join(f"{d} {fmt_pct(r)}" for d, r in e["worst"]) +
                     " · mejores " + ", ".join(f"{d} {fmt_pct(r)}" for d, r in e["best"]))
    L += ["", "## Exceso semanal contra BENCH_SPY (bootstrap por bloques de 4 semanas)", "",
          "| Cuenta | Semanas | Exceso anualizado | IC 95% | P(exceso > 0) | TWR − TWR SPY |", "|---|---:|---:|---|---:|---:|"]
    for k, x in a.items():
        e = x.get("excess")
        if not e or e["mean_weekly"] is None:
            continue
        ci = f"[{fmt_pct(e['ci95_annualized'][0])}; {fmt_pct(e['ci95_annualized'][1])}]" if e["ci95_annualized"] else "n/d"
        L.append(f"| {k} | {e['weeks']} | {fmt_pct(e['annualized'])} | {ci} | "
                 f"{fmt_pct(e['p_gt_0'], False) if e['p_gt_0'] is not None else 'n/d'} | "
                 f"{fmt_pct(e['twr_minus_bench'])} |")
    L += ["", "## Operaciones del satélite (posiciones cerradas)", "",
          "| Cuenta | n | Aciertos | Ganancia prom. | Pérdida prom. | Profit factor | Días prom. | Salidas |",
          "|---|---:|---:|---:|---:|---:|---:|---|"]
    for k, x in a.items():
        t = x.get("trades")
        if not t:
            continue
        pf = f"{t['profit_factor']:.2f}".replace(".", ",") if t["profit_factor"] else "n/d"
        ex = ", ".join(f"{r or 'otro'} {n}" for r, n in sorted(t["exits"].items(), key=lambda z: -z[1]))
        L.append(f"| {k} | {t['n']} | {fmt_pct(t['win_rate'], False)} | {fmt_pct(t['avg_win'])} | "
                 f"{fmt_pct(t['avg_loss'])} | {pf} | {t['avg_days']:.0f} | {ex} |")
    L += ["", "## Cómo leerlo", "",
          "- Es un solo camino histórico. Si el IC 95% del exceso cruza cero, no hay evidencia de que la regla le gane a SPY.",
          "- El TWR mide la estrategia sin el efecto de los depósitos; el resultado en USD sí lo incluye.",
          "- Mucho efectivo ocioso (columna Invertido) baja el resultado en mercados alcistas, aunque la selección sea buena.",
          "- Probar muchas combinaciones de parámetros y quedarse con la mejor es sobreajuste: los parámetros se fijan antes.",
          "- No aplica al PM con LLM: el modelo conoce el período (leakage); a ese se lo mide sólo hacia adelante.",
          "", f"<sub>{s['engine']} · código {s['code_hash']}</sub>", ""]
    return "\n".join(L)


# ---------------------------------------------------------------- variantes con validación fuera de muestra
# Fijadas ANTES de mirar resultados. No agregar variantes después de ver el reporte: eso es sobreajuste.
VARIANTS = {
    "sin_estacionar": {"park": False},                       # cómo estaba: efectivo ocioso en cash
    "base": {},                                              # estacionando en SPY, stop 2 ATR, 2 nuevas/semana
    "stop3": {"stop_atr": Decimal("3"), "trail_atr": Decimal("3.5")},
    "max4": {"max_new": 4},
    "stop3_max4": {"stop_atr": Decimal("3"), "trail_atr": Decimal("3.5"), "max_new": 4},
}
IN_SAMPLE_END = date(2024, 12, 31)
OUT_OF_SAMPLE_START = date(2025, 1, 2)


def _run_one(args):
    name, split, p, provider, out = args
    s = replay(p, provider, out)
    r, b = s["accounts"]["RULES_100"], s["accounts"]["BENCH_SPY"]
    e = r.get("excess") or {}
    return {"variant": name, "split": split, "start": p.start.isoformat(), "end": p.end.isoformat(),
            "twr": r.get("twr"), "bench_twr": b.get("twr"), "max_dd": r.get("max_dd"), "bench_dd": b.get("max_dd"),
            "exposure": r.get("exposure"), "excess": e.get("annualized"), "ci": e.get("ci95_annualized"),
            "p_gt_0": e.get("p_gt_0"), "trades": (r.get("trades") or {}).get("n"),
            "win_rate": (r.get("trades") or {}).get("win_rate"),
            "extreme": r.get("extreme_days"), "blocked": s.get("blocked")}


def run_variants(base: Params, provider, out_dir: Path, workers: int = 4) -> list[dict]:
    from concurrent.futures import ProcessPoolExecutor
    out_dir.mkdir(parents=True, exist_ok=True)
    tasks = []
    for name, over in VARIANTS.items():
        for split, (a, b) in {"in_sample": (base.start, IN_SAMPLE_END),
                              "out_of_sample": (OUT_OF_SAMPLE_START, base.end)}.items():
            p = Params(**{**base.__dict__, **over, "start": a, "end": b})
            tasks.append((name, split, p, provider, out_dir / name / split))
    with ProcessPoolExecutor(max_workers=max(1, workers)) as ex:
        rows = list(ex.map(_run_one, tasks))
    (out_dir / "variants.json").write_text(json.dumps(rows, indent=2, default=str), encoding="utf-8")
    (out_dir / "variants.md").write_text(variants_md(rows, base), encoding="utf-8")
    return rows


def variants_md(rows: list[dict], base: Params) -> str:
    by = {(r["variant"], r["split"]): r for r in rows}
    bi, bo = by.get(("base", "in_sample")), by.get(("base", "out_of_sample"))
    L = ["# Variantes del PM de reglas — validación fuera de muestra (simulación con dinero ficticio)", "",
         f"Universo `{base.universe}`. Se elige con {base.start} → {IN_SAMPLE_END} y se valida con "
         f"{OUT_OF_SAMPLE_START} → {base.end}. Las variantes se fijaron antes de ver resultados.", "",
         "| Variante | Exceso vs SPY (elección) | Exceso vs SPY (validación) | IC 95% validación | TWR validación "
         "| TWR SPY | Máx. caída | Invertido | Op. | Veredicto |",
         "|---|---:|---:|---|---:|---:|---:|---:|---:|---|"]
    for name in VARIANTS:
        i, o = by.get((name, "in_sample")), by.get((name, "out_of_sample"))
        if not i or not o:
            continue
        ci = f"[{fmt_pct(o['ci'][0])}; {fmt_pct(o['ci'][1])}]" if o.get("ci") else "n/d"
        if name in ("base", "sin_estacionar"):
            verdict = "referencia"
        else:
            better = (i["excess"] or -9) > (bi["excess"] or -9) and (o["excess"] or -9) > (bo["excess"] or -9)
            beats = bool(o.get("ci")) and o["ci"][0] > 0
            verdict = ("le gana a SPY con evidencia" if beats else
                       "mejora a la base en ambos tramos (sin evidencia vs SPY)" if better else "rechazada")
        L.append(f"| {name} | {fmt_pct(i['excess'])} | {fmt_pct(o['excess'])} | {ci} | {fmt_pct(o['twr'])} | "
                 f"{fmt_pct(o['bench_twr'])} | {fmt_pct(o['max_dd'])} | {fmt_pct(o['exposure'], False)} | "
                 f"{o['trades'] or 0} | {verdict} |")
    L += ["", "## Días extremos (validación)", ""]
    for name in VARIANTS:
        o = by.get((name, "out_of_sample"))
        if o and o.get("extreme"):
            L.append(f"- {name}: peores " + ", ".join(f"{d} {fmt_pct(r)}" for d, r in o["extreme"]["worst"]))
    L += ["", "Una variante sólo se adopta si mejora a la base en los dos tramos. 'Le gana a SPY' exige además que "
          "el IC 95% del tramo de validación no cruce cero.", ""]
    return "\n".join(L)
