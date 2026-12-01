"""v5 local (sin QuantConnect ni cuentas): momentum A sobre el S&P 500 histórico con precios de yfinance.

    python scripts/v5_local.py                 # corre todo: PIT, actuales, costo 1%, radar (si hay radar.py) y Ken French
    python scripts/v5_local.py --refresh       # vuelve a bajar precios (si no, usa outputs/v5/local/close.pkl)
    python scripts/v5_local.py --reps 2000     # bootstrap más corto

Mismo motor (`research/v5_momentum/lean/engine.py`, paridad 100% con momentum_shadow) en modo estricto,
mismas métricas y criterios (`stats.py`). Membresía: fja05680 congelada (`sp500_pit.py`).

Limitación (enmienda 2): yfinance no tiene precios de empresas deslistadas (casi todas adquiridas). Esos
papeles faltan de MOM y de EW por igual; la cobertura por fecha se mide y es compuerta. Ken French
(CRSP, sin sesgo de supervivencia) queda como ancla externa.
"""
from __future__ import annotations

import argparse
import importlib.util
import io
import json
import os
from pathlib import Path
import sys
import zipfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
LEAN_DIR = ROOT / "research" / "v5_momentum" / "lean"
OUT = ROOT / "outputs" / "v5" / "local"
START, END, PRICES_FROM = "2017-01-03", "2026-11-30", "2015-06-01"
CAPITAL = 1_000_000.0
COVERAGE_MEDIAN, COVERAGE_MIN = 0.85, 0.75      # enmienda 2, fijado antes de correr
REUSE_GAP = 60      # un hueco de más de 60 ruedas dentro de la serie = posible ticker reutilizado: se excluye
FRENCH_URL = ("https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/"
              "6_Portfolios_ME_Prior_12_2_Daily_CSV.zip")
FRENCH_FF_URL = "https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/F-F_Research_Data_Factors_daily_CSV.zip"

# Renombres de integrantes del S&P 500 desde 2015: ticker de la fecha → ticker actual en yfinance.
# yfinance guarda la historia bajo el ticker nuevo (META trae la de FB). No incluye fusiones con
# cambio de empresa ni deslistadas: esas faltan y se reportan como "sin precio".
RENAMES = {
    "FB": "META", "ANTM": "ELV", "WLTW": "WTW", "FISV": "FI", "ABC": "COR", "PKI": "RVTY", "CDAY": "DAY",
    "FLT": "CPAY", "HFC": "DINO", "RE": "EG", "BLL": "BALL", "CBS": "PARA", "VIAC": "PARA", "DISCA": "WBD",
    "CTL": "LUMN", "HRS": "LHX", "UTX": "RTX", "PCLN": "BKNG", "KORS": "CPRI", "JEC": "J", "COG": "CTRA",
    "HCP": "DOC", "PEAK": "DOC", "SYMC": "GEN", "NLOK": "GEN", "FBHS": "FBIN", "DWDP": "DD", "MYL": "VTRS",
    "ARNC": "HWM", "BBT": "TFC", "TMK": "GL", "DPS": "KDP", "BHGE": "BKR", "Q": "IQV", "ADS": "BFH",
    "GPS": "GAP", "LB": "BBWI", "SQ": "XYZ",
    "BRK.B": "BRK-B", "BF.B": "BF-B",
}


def _load(path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


E = _load(LEAN_DIR / "engine.py", "v5_engine_local")
S = _load(LEAN_DIR / "stats.py", "v5_stats_local")
PIT = _load(LEAN_DIR / "sp500_pit.py", "v5_pit_local")


def price_key(ticker: str) -> str:
    t = str(ticker).upper().strip()
    return RENAMES.get(t, t).replace(".", "-")


class Membership:
    def __init__(self):
        cur = set(PIT.BASE)
        self.dates, self.sets = [PIT.BASE_DATE], [frozenset(cur)]
        for d, add, rem in PIT.CHANGES:
            cur = (cur - set(rem)) | set(add)
            self.dates.append(d)
            self.sets.append(frozenset(cur))

    def at(self, d) -> frozenset:
        import bisect
        k = bisect.bisect_right(self.dates, str(d)[:10]) - 1
        return self.sets[max(k, 0)]

    def ever(self) -> set:
        out = set()
        for s in self.sets:
            out |= s
        return out


# --------------------------------------------------------------------------- precios


def download_close(keys, refresh: bool = False) -> pd.DataFrame:
    OUT.mkdir(parents=True, exist_ok=True)
    cache = OUT / "close.pkl"
    keys = sorted(set(keys) | {"SPY"})
    if cache.exists() and not refresh:
        close = pd.read_pickle(cache)
        if set(keys) <= set(close.columns) | set(json.loads((OUT / "sin_precio.json").read_text())):
            return close
    import yfinance as yf

    frames, missing = [], []
    for i in range(0, len(keys), 120):
        chunk = keys[i:i + 120]
        data = yf.download(chunk, start=PRICES_FROM, interval="1d", auto_adjust=True, progress=False, threads=True)
        c = data["Close"] if isinstance(data.columns, pd.MultiIndex) else data[["Close"]].set_axis(chunk, axis=1)
        c.columns = [str(x).upper() for x in c.columns]
        frames.append(c)
        print(f"  precios {min(i + 120, len(keys))}/{len(keys)}", flush=True)
    close = pd.concat(frames, axis=1)
    close.index = pd.to_datetime(close.index).tz_localize(None)
    close = close.loc[:, ~close.columns.duplicated()].dropna(axis=1, how="all")
    missing = sorted(set(keys) - set(close.columns))
    spy_days = close["SPY"].dropna().index
    close = close.reindex(spy_days).loc[:END].sort_index()
    close.to_pickle(cache)
    (OUT / "sin_precio.json").write_text(json.dumps(missing), encoding="utf-8")
    return close


def reused_tickers(close: pd.DataFrame) -> list[str]:
    """Series con un hueco interno largo: otra empresa tomó el ticker (p. ej. una adquirida y una nueva)."""
    out = []
    for c in close.columns:
        s = close[c]
        v = s.notna().to_numpy()
        if not v.any():
            continue
        a, b = int(np.argmax(v)), len(v) - int(np.argmax(v[::-1]))
        gaps = np.diff(np.flatnonzero(v[a:b]))
        if len(gaps) and gaps.max() > REUSE_GAP:
            out.append(c)
    return sorted(out)


# --------------------------------------------------------------------------- corrida


def run(close: pd.DataFrame, members_fn, *, cost_side: float = E.COST_SIDE, reps: int = 10_000,
        label: str = "", strict: bool = True) -> dict:
    """`members_fn(fecha) -> set de claves de precio` (universo del día). Devuelve el mismo resumen que LEAN."""
    idx = close.index
    arr, ff = close.to_numpy(dtype=float), close.ffill().to_numpy(dtype=float)
    cols = list(close.columns)
    col = {k: j for j, k in enumerate(cols)}
    spy = col["SPY"]
    i0 = int(idx.searchsorted(pd.Timestamp(START)))
    i1 = int(idx.searchsorted(pd.Timestamp(END), side="right")) - 1
    books = {"MOM": E.Book(CAPITAL, cost_side), "MIX": E.Book(CAPITAL, cost_side), "EW": E.Book(CAPITAL, cost_side)}
    runner = E.Runner(books)
    dates, navs, spy_px, coverage, unmatched, rebal = [], {k: [] for k in books}, [], [], {}, []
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
            if len(cands) < E.MIN_UNIVERSE:
                return {}
            scores = {}
            for k in cands:
                j = col[k]
                scores[k] = E.momentum_score(arr[i, j], arr[i - E.SKIP, j] if i >= E.SKIP else None,
                                             arr[i - E.LOOKBACK, j] if i >= E.LOOKBACK else None)
            names = E.select_top(scores)
            if not names:
                return {}
            rebal.append((str(d), books["MOM"].equity(px), names))
            k = len(names)
            return {"MOM": [(s, None) for s in names],
                    "MIX": [("SPY", 0.5, 0.0)] + [(s, 0.5 / k) for s in names],
                    "EW": [(s, None) for s in sorted(cands)]}

        out = runner.step(px, signal_fn, fresh=today if strict else None)
        dates.append(d)
        for k, v in out.items():
            navs[k].append(v)
        spy_px.append(frow[spy])
    series = {"MOM": navs["MOM"], "EW": navs["EW"], "MIX": navs["MIX"], "SPY": spy_px}
    summary = S.summarize(dates, series)
    res = {"universe": label, "cost_side": cost_side, "start": START, "end": END, "strict_prices": strict,
           "sessions": len(dates), "first": str(dates[0]), "last": str(dates[-1]),
           "turnover": {k: b.traded / CAPITAL for k, b in books.items()},
           "deferred": {k: b.deferred for k, b in books.items()},
           "summary": summary, "criteria": S.criteria(summary)}
    if coverage:
        cv = sorted(coverage)
        res["coverage"] = {"min": cv[0], "median": cv[len(cv) // 2], "signals": len(cv)}
        res["unmatched_top"] = sorted(unmatched.items(), key=lambda kv: -kv[1])[:80]
    if reps > 0:
        res["bootstrap"] = S.bootstrap(series, reps=reps)
    res["_rebalances"] = rebal
    return res


# --------------------------------------------------------------------------- Ken French


def french_block(lines, needle: str) -> pd.DataFrame:
    """Primer bloque de datos diarios de un CSV de Ken French (retornos en %, fechas AAAAMMDD)."""
    h = next(k for k, ln in enumerate(lines) if needle in ln.upper())
    head = [c.strip() for c in lines[h].split(",")]
    rows = []
    for ln in lines[h + 1:]:
        parts = [p.strip() for p in ln.split(",")]
        if not parts[0].isdigit() or len(parts[0]) != 8:
            break
        rows.append(parts)
    df = pd.DataFrame(rows, columns=["date"] + head[1:]).set_index("date").astype(float) / 100
    df.index = pd.to_datetime(df.index, format="%Y%m%d")
    return df


def french() -> dict | None:
    """CAGR 2017→último dato de las carteras grandes por momentum (CRSP, ponderadas por capitalización)."""
    import urllib.request

    def fetch(url):
        with urllib.request.urlopen(url, timeout=60) as r:
            z = zipfile.ZipFile(io.BytesIO(r.read()))
            return z.read(z.namelist()[0]).decode("latin-1").splitlines()

    try:
        six = french_block(fetch(FRENCH_URL), "HIPRIOR")
        ff = french_block(fetch(FRENCH_FF_URL), "MKT-RF")
    except Exception as exc:  # noqa: BLE001
        return {"error": repr(exc)}
    six, ff = six.loc[START:END], ff.loc[START:END]
    mkt = ff["Mkt-RF"] + ff["RF"]
    big = [c for c in six.columns if c.upper().startswith("BIG") or c.upper().startswith("ME2")]

    def cagr(r):
        nav = (1 + r).cumprod()
        return float(nav.iloc[-1] ** (252 / len(r)) - 1)

    def dd(r):
        nav = (1 + r).cumprod()
        return float((nav / nav.cummax() - 1).min())

    out = {"from": str(six.index[0].date()), "to": str(six.index[-1].date()), "mercado": cagr(mkt), "mercado_dd": dd(mkt)}
    for c in big:
        out[c] = cagr(six[c])
        out[c + "_dd"] = dd(six[c])
    out["big_promedio"] = cagr(six[big].mean(axis=1))
    return out


# --------------------------------------------------------------------------- decisión


def decide(results: dict) -> str:
    p = results.get(("SP500_PIT", 0.0075))
    if p is None:
        return "Falta la corrida principal."
    lines = []
    cur = results.get(("SP500_CURRENT", 0.0075))
    if cur:
        lines.append("C − B (sesgo de usar los integrantes actuales): "
                     f"{cur['summary']['full']['MOM']['cagr'] - p['summary']['full']['MOM']['cagr']:+.1%} anual en MOM")
    radar = results.get(("RADAR", 0.0075))
    if radar and cur:
        lines.append("A − C (efecto del radar): "
                     f"{radar['summary']['full']['MOM']['cagr'] - cur['summary']['full']['MOM']['cagr']:+.1%} anual en MOM")
    cv = p.get("coverage") or {}
    if not cv or cv["median"] < COVERAGE_MEDIAN or cv["min"] < COVERAGE_MIN:
        return "\n".join(lines + [f"⛔ Sin veredicto: cobertura insuficiente {cv} (mín. exigido mediana "
                                  f"{COVERAGE_MEDIAN:.0%}, mínima {COVERAGE_MIN:.0%})"])
    c = p["criteria"]
    if not c["C1"]:
        verdict = "❌ Falla C1 → se rechaza v5."
    elif not (c["C2"] or c["C2b"]):
        verdict = "🟡 Pasa C1, fallan C2 y C2b → la señal no paga su riesgo: BUY por defecto = SPY."
    else:
        variant, risk = ("MOM", "C2") if c["C2"] else ("MIX", "C2b")
        c3 = results.get(("SP500_PIT", 0.01))
        if c3 is None:
            verdict = f"⏳ Pasan C1 y {risk} ({variant}); falta C3 (costo 1%)."
        elif c3["criteria"]["C1"] and c3["criteria"][risk]:
            verdict = f"✅ {variant} pasa C1, {risk} y C3 (costo) → papel prospectivo, no capital."
        else:
            verdict = f"❌ {variant} no sostiene C1 y {risk} con 1% por lado → se rechaza v5."
    weak = (p.get("bootstrap") or {}).get("cagr_mom_ew", {})
    if c["C1"] and weak and weak.get("lo", 0) <= 0:
        verdict += " Evidencia estadística débil (IC del exceso incluye 0)."
    verdict += " Corrección parcial: faltan las deslistadas (ver cobertura) y no hay estrés de deslistamiento."
    return "\n".join(lines + [verdict])


def _fmt(res: dict) -> str:
    out = [f"\n== {res['universe']} · costo {res['cost_side']:.2%} · {res['first']}→{res['last']} "
           f"· postergadas sin precio {res['deferred']}"]
    if res.get("coverage"):
        cv = res["coverage"]
        out.append(f"   cobertura: mínima {cv['min']:.1%}, mediana {cv['median']:.1%} · sin precio más frecuentes "
                   f"{[k for k, _ in res['unmatched_top'][:15]]}")
    for per in ("full", "p1", "p2"):
        p = res["summary"][per]
        out.append(f"   {per:4} {p['from']}→{p['to']}  " + "  ".join(
            f"{k} {p[k]['cagr']:+.1%} dd {p[k]['max_dd']:+.1%} sh {p[k]['sharpe'] or 0:.2f} ca {p[k]['calmar'] or 0:.2f}"
            for k in ("MOM", "EW", "MIX", "SPY")))
    c = res["criteria"]
    out.append(f"   C1 {'✅' if c['C1'] else '❌'} (exceso {c['excess_vs_ew']:+.1%}; p1 {c['excess_p1']:+.1%}, "
               f"p2 {c['excess_p2']:+.1%}) · C2 {'✅' if c['C2'] else '❌'} · C2b {'✅' if c['C2b'] else '❌'}")
    if res.get("bootstrap"):
        out.append("   IC95 " + " · ".join(f"{k} [{v['lo']:+.3f}; {v['hi']:+.3f}] p>0 {v['p_pos']:.0%}"
                                          for k, v in res["bootstrap"].items()))
    return "\n".join(out)


def main() -> int:
    ap = argparse.ArgumentParser(description="v5 local: momentum en S&P 500 histórico con yfinance")
    ap.add_argument("--refresh", action="store_true")
    ap.add_argument("--reps", type=int, default=10_000)
    ap.add_argument("--sin-french", action="store_true")
    args = ap.parse_args()

    m = Membership()
    radar_file = LEAN_DIR / "radar.py"
    radar = [k.upper() for k in _load(radar_file, "radar_local").TICKERS] if radar_file.exists() else None
    keys = {price_key(t) for t in m.ever()} | {price_key(t) for t in PIT.CURRENT} | set(radar or [])
    print(f"Bajando precios de {len(keys)} símbolos (yfinance, desde {PRICES_FROM})...")
    close = download_close(keys, refresh=args.refresh)
    no_px = json.loads((OUT / "sin_precio.json").read_text())
    reused = [c for c in reused_tickers(close) if c != "SPY"]
    close = close.drop(columns=reused)
    print(f"Con precio: {close.shape[1] - 1} · sin precio en yfinance: {len(no_px)} · "
          f"excluidos por posible ticker reutilizado: {reused}")

    pit_cache, current = {}, {price_key(t) for t in PIT.CURRENT}

    def pit_members(d):
        if d not in pit_cache:
            pit_cache[d] = {price_key(t) for t in m.at(d)}
        return pit_cache[d]

    plan = [("SP500_PIT", pit_members, 0.0075), ("SP500_CURRENT", lambda d: current, 0.0075),
            ("SP500_PIT", pit_members, 0.01)]
    if radar:
        rset = set(radar)
        plan.append(("RADAR", lambda d: rset, 0.0075))
    results = {}
    for label, fn, cost in plan:
        print(f"Corriendo {label} con costo {cost:.2%}...", flush=True)
        res = run(close, fn, cost_side=cost, reps=args.reps, label=label)
        results[(label, cost)] = res
        print(_fmt(res), flush=True)
    fr = None if args.sin_french else french()
    if fr:
        print("\n== Ken French (CRSP, sin supervivencia, ponderado por capitalización)")
        print("   " + json.dumps({k: (round(v, 4) if isinstance(v, float) else v) for k, v in fr.items()}))
    print("\n" + decide(results))

    OUT.mkdir(parents=True, exist_ok=True)
    dump = {f"{k[0]}_{k[1]}": {kk: vv for kk, vv in v.items() if kk != "_rebalances"} for k, v in results.items()}
    dump["french"] = fr
    dump["sin_precio_yfinance"] = no_px
    dump["excluidos_reutilizados"] = reused
    dump["renames"] = RENAMES
    (OUT / "resultados.json").write_text(json.dumps(dump, indent=1, default=str), encoding="utf-8")
    for (label, cost), res in results.items():
        with (OUT / f"rebalanceos_{label}_{cost}.csv").open("w", encoding="utf-8") as fh:
            fh.write("signal,nav_mom,names\n")
            for d, nav, names in res["_rebalances"]:
                fh.write(f"{d},{nav:.2f},{' '.join(names)}\n")
    print(f"\n→ {OUT.relative_to(ROOT)}/resultados.json (+ rebalanceos_*.csv)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
