"""Evaluación offline de /rotacion v3 antes de llevarla a prod. Solo lectura, no toca DB ni bot.

Mide, con precios diarios ajustados en USD (yfinance):
  A. Líderes contra su ETF sectorial: ¿partir "fuerte vs SPY" según fuerza vs el sector agrega
     información sobre el exceso futuro vs SPY?
  B. Reacción a días fuertes del Nasdaq (QQQ ±2%): ¿la captura a la baja de cada sector
     persiste y protege en el período siguiente?
  C. QQQ en el RRG vs SPY: ¿el cuadrante anticipa el exceso de QQQ vs SPY y el retorno de TQQQ?

Uso:
    python research/rotacion_v3_eval.py                  # baja precios con yfinance
    python research/rotacion_v3_eval.py --closes x.csv   # usa un CSV de cierres (index=fecha)
Salida: stdout + research/output/rotacion_v3_eval.md (+ el CSV de precios usado).

Todo es observacional. Las ventanas futuras se solapan y los nombres están correlacionados:
los IC se calculan con bootstrap por bloques de mes (A, C) o de año (B).
Sesgo de supervivencia en A: la lista de líderes es la de hoy (config/sector_rotation.json).
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
sector_rotation = __import__("src.analysis.sector_rotation", fromlist=["*"])
compute_rrg = sector_rotation.compute_rrg
fetch_closes_yfinance = sector_rotation.fetch_closes_yfinance
load_config = sector_rotation.load_config
quadrant = sector_rotation.quadrant
resample_closes = sector_rotation.resample_closes

RNG = np.random.default_rng(20261130)
N_BOOT = 2000
STRONG_DAY = 0.02
MIN_DAYS = 8
CAPTURE_WINDOW = 252


# ----------------------------------------------------------------------------- utilidades


def block_bootstrap_mean(values: pd.Series, blocks: pd.Series, n_boot: int = N_BOOT) -> tuple[float, float]:
    """IC95 de la media remuestreando bloques enteros (con reposición)."""
    df = pd.DataFrame({"v": values.to_numpy(), "b": blocks.to_numpy()}).dropna()
    if df.empty or df["b"].nunique() < 5:
        return (np.nan, np.nan)
    sums = df.groupby("b")["v"].agg(["sum", "count"])
    s, c = sums["sum"].to_numpy(), sums["count"].to_numpy()
    k = len(s)
    idx = RNG.integers(0, k, size=(n_boot, k))
    means = s[idx].sum(axis=1) / c[idx].sum(axis=1)
    lo, hi = np.percentile(means, [2.5, 97.5])
    return float(lo), float(hi)


def pct(v: float) -> str:
    return "—" if v is None or not np.isfinite(v) else f"{v * 100:+.2f}%".replace(".", ",")


def num(v: float, d: int = 2) -> str:
    return "—" if v is None or not np.isfinite(v) else f"{v:.{d}f}".replace(".", ",")


def ci(lo: float, hi: float) -> str:
    if not (np.isfinite(lo) and np.isfinite(hi)):
        return "—"
    flag = " *" if lo > 0 or hi < 0 else ""
    return f"[{pct(lo)}; {pct(hi)}]{flag}"


def table(headers: list[str], rows: list[list[str]]) -> str:
    out = ["| " + " | ".join(headers) + " |", "|" + "|".join("---" for _ in headers) + "|"]
    out += ["| " + " | ".join(r) + " |" for r in rows]
    return "\n".join(out)


def summarize(values: pd.Series, blocks: pd.Series) -> dict:
    v = values.dropna()
    lo, hi = block_bootstrap_mean(values, blocks)
    return {
        "n": len(v),
        "mean": float(v.mean()) if len(v) else np.nan,
        "median": float(v.median()) if len(v) else np.nan,
        "hit": float((v > 0).mean()) if len(v) else np.nan,
        "lo": lo,
        "hi": hi,
    }


def row(label: str, s: dict) -> list[str]:
    return [label, str(s["n"]), pct(s["mean"]), pct(s["median"]), num(s["hit"] * 100, 0) + "%", ci(s["lo"], s["hi"])]


STAT_HEADERS = ["Grupo", "n", "Media", "Mediana", "Positivos", "IC95 (bloques)"]


# ----------------------------------------------------------------------------- A. líderes vs sector

LEADER_CLASSES = {
    (True, True): "Líder real",
    (True, False): "Arrastre del sector",
    (False, True): "Mejor de sector flojo",
    (False, False): "Débil",
}


def eval_leaders(daily: pd.DataFrame, cfg, horizons=(4, 8)) -> tuple[str, pd.DataFrame]:
    prm = cfg.params
    weekly = resample_closes(daily, prm.frequency)
    frames = []
    for sector, names in cfg.leaders.items():
        names = [n for n in names if n in weekly.columns]
        if sector not in weekly.columns or "SPY" not in weekly.columns or not names:
            continue
        x_spy, _ = compute_rrg(weekly[["SPY", *names]], "SPY", prm)
        x_sec, _ = compute_rrg(weekly[[sector, *names]], sector, prm)
        for name in names:
            df = pd.DataFrame({"x_spy": x_spy[name], "x_sec": x_sec[name]})
            for h in horizons:
                fwd = weekly[name].shift(-h) / weekly[name] - 1
                df[f"ex_spy_{h}"] = fwd - (weekly["SPY"].shift(-h) / weekly["SPY"] - 1)
                df[f"ex_sec_{h}"] = fwd - (weekly[sector].shift(-h) / weekly[sector] - 1)
            df["ticker"], df["sector"] = name, sector
            frames.append(df.dropna(subset=["x_spy", "x_sec"]))
    if not frames:
        return "## A. Líderes vs su ETF sectorial\n\nSin datos suficientes.\n", pd.DataFrame()
    obs = pd.concat(frames)
    obs["clase"] = [LEADER_CLASSES[(a >= 0, b >= 0)] for a, b in zip(obs["x_spy"], obs["x_sec"])]
    obs["mes"] = obs.index.to_period("M").astype(str)

    md = [
        "## A. Líderes contra su ETF sectorial",
        (f"Semanal, {obs.index.min().date()} → {obs.index.max().date()}, {obs['ticker'].nunique()} nombres. "
         "Exceso futuro del líder vs SPY según la clase de la semana t."),
        ("**Sesgo de supervivencia:** la lista de líderes es la de hoy; los niveles absolutos están inflados. "
         "Lo informativo es la diferencia entre clases."),
    ]
    for h in horizons:
        rows = [row(c, summarize(obs.loc[obs["clase"] == c, f"ex_spy_{h}"], obs.loc[obs["clase"] == c, "mes"]))
                for c in LEADER_CLASSES.values()]
        rows.append(row("Todos", summarize(obs[f"ex_spy_{h}"], obs["mes"])))
        md += [f"\n### Exceso vs SPY a {h} semanas", table(STAT_HEADERS, rows)]

        # Contraste pareado por semana: dentro de "fuerte vs SPY", ¿fuerte vs sector suma?
        for pos, (a, b) in {"fuerte vs SPY": ("Líder real", "Arrastre del sector"),
                            "débil vs SPY": ("Mejor de sector flojo", "Débil")}.items():
            wk = obs.groupby([obs.index, "clase"])[f"ex_spy_{h}"].mean().unstack()
            if a in wk and b in wk:
                diff = (wk[a] - wk[b]).dropna()
                s = summarize(diff, diff.index.to_period("M").astype(str))
                md.append(f"- {h}s, {pos}: {a} − {b}, misma semana: media {pct(s['mean'])}, "
                          f"semanas a favor {num(s['hit'] * 100, 0)}% (n={s['n']}), IC95 {ci(s['lo'], s['hi'])}")
    return "\n".join(md) + "\n", obs


# ----------------------------------------------------------------------------- B. reacción a días fuertes


def _capture(sec: pd.Series, qqq: pd.Series, mask: pd.Series) -> tuple[float, int]:
    m = mask & sec.notna() & qqq.notna()
    n = int(m.sum())
    if n < MIN_DAYS:
        return np.nan, n
    denom = qqq[m].mean()
    return (float(sec[m].mean() / denom) if denom != 0 else np.nan), n


def capture_panel(rets: pd.DataFrame, sectors: list[str], dates: pd.DatetimeIndex) -> pd.DataFrame:
    """Captura alza/baja y beta en las 252 ruedas que terminan en cada fecha (incluida)."""
    rows = []
    for t in dates:
        win = rets.loc[:t].tail(CAPTURE_WINDOW)
        if len(win) < CAPTURE_WINDOW:
            continue
        q = win["QQQ"]
        up, dn = q >= STRONG_DAY, q <= -STRONG_DAY
        tail = win.tail(63)
        var_q = tail["QQQ"].var()
        for s in sectors:
            if win[s].notna().sum() < CAPTURE_WINDOW * 0.9:
                continue
            cu, nu = _capture(win[s], q, up)
            cd, nd = _capture(win[s], q, dn)
            beta = float(tail[s].cov(tail["QQQ"]) / var_q) if var_q and var_q > 0 else np.nan
            rows.append({"date": t, "sector": s, "cap_up": cu, "n_up": nu, "cap_dn": cd, "n_dn": nd, "beta63": beta})
    return pd.DataFrame(rows)


def eval_reactions(daily: pd.DataFrame, cfg) -> str:
    sectors = [s for s in cfg.sectors if s in daily.columns]
    rets = daily[["SPY", "QQQ", *sectors]].pct_change(fill_method=None)
    month_ends = rets.groupby(rets.index.to_period("M")).tail(1).index
    month_ends = month_ends[month_ends >= rets.index[0] + pd.Timedelta(days=380)]
    panel = capture_panel(rets, sectors, month_ends)
    if panel.empty:
        return "## B. Reacción a días fuertes del Nasdaq\n\nSin datos suficientes.\n"

    # Captura a la baja futura: las 252 ruedas siguientes (sin solape con la ventana pasada).
    fut = []
    for t in panel["date"].unique():
        nxt = rets.loc[rets.index > t].head(CAPTURE_WINDOW)
        if len(nxt) < CAPTURE_WINDOW:
            continue
        dn = nxt["QQQ"] <= -STRONG_DAY
        for s in sectors:
            cd, nd = _capture(nxt[s], nxt["QQQ"], dn)
            fut.append({"date": t, "sector": s, "cap_dn_fwd": cd, "n_dn_fwd": nd})
    panel = panel.merge(pd.DataFrame(fut), on=["date", "sector"], how="left")

    # Exceso futuro vs SPY a 21 y 63 ruedas, y caída de QQQ en ese período.
    px = daily
    for h in (21, 63):
        fwd = {}
        for t in panel["date"].unique():
            i = px.index.get_loc(t)
            if i + h >= len(px):
                continue
            a, b = px.iloc[i], px.iloc[i + h]
            for s in sectors:
                fwd[(t, s)] = ((b[s] / a[s] - 1) - (b["SPY"] / a["SPY"] - 1), b["QQQ"] / a["QQQ"] - 1)
        panel[f"ex_{h}"] = [fwd.get((d, s), (np.nan, np.nan))[0] for d, s in zip(panel["date"], panel["sector"])]
        panel[f"qqq_{h}"] = [fwd.get((d, s), (np.nan, np.nan))[1] for d, s in zip(panel["date"], panel["sector"])]

    panel["anio"] = pd.to_datetime(panel["date"]).dt.year.astype(str)
    md = [
        "## B. Reacción de cada sector a días fuertes del Nasdaq",
        (f"Fin de mes, {pd.to_datetime(panel['date']).min().date()} → {pd.to_datetime(panel['date']).max().date()}. "
         f"Día fuerte: QQQ ≥ +{STRONG_DAY:.0%} o ≤ −{STRONG_DAY:.0%}; ventana de {CAPTURE_WINDOW} ruedas; "
         f"captura con n < {MIN_DAYS} se descarta."),
    ]

    # B1. Persistencia: Spearman transversal entre captura a la baja pasada y la de las 252 ruedas siguientes.
    md.append("\n### B1. ¿Persiste la captura a la baja? ¿Dice más que la beta?\n"
              "Spearman entre sectores contra la captura a la baja de las 252 ruedas siguientes:")
    for col, label in (("cap_dn", "captura ↓ pasada"), ("beta63", "beta 63r pasada")):
        rho = []
        for t, g in panel.dropna(subset=[col, "cap_dn_fwd"]).groupby("date"):
            if len(g) >= 6:
                rho.append({"date": t, "rho": g[col].rank().corr(g["cap_dn_fwd"].rank())})
        rho = pd.DataFrame(rho)
        if rho.empty:
            continue
        rho["anio"] = pd.to_datetime(rho["date"]).dt.year.astype(str)
        s = summarize(rho["rho"], rho["anio"])
        md.append(f"- {label}: media ρ {num(s['mean'])}, meses con ρ > 0 {num(s['hit'] * 100, 0)}% "
                  f"(n={s['n']} meses), IC95 por años [{num(s['lo'])}; {num(s['hi'])}]")

    # B2. Tercil de captura a la baja (bajo = aguanta mejor) vs exceso futuro.
    usable = panel.dropna(subset=["cap_dn"]).copy()
    usable["tercil"] = usable.groupby("date")["cap_dn"].transform(
        lambda x: pd.qcut(x.rank(method="first"), 3, labels=["Aguanta (bajo)", "Medio", "Sufre (alto)"])
        if len(x) >= 6 else np.nan
    )
    for h in (21, 63):
        md.append(f"\n### B2. Exceso vs SPY a {h} ruedas por tercil de captura a la baja")
        for title, cond in (("Todos los meses", usable[f"qqq_{h}"].notna()),
                            ("Solo si QQQ cae ≥ 5% en el período", usable[f"qqq_{h}"] <= -0.05)):
            sub = usable[cond]
            rows = [row(str(tc), summarize(sub.loc[sub["tercil"] == tc, f"ex_{h}"], sub.loc[sub["tercil"] == tc, "anio"]))
                    for tc in ["Aguanta (bajo)", "Medio", "Sufre (alto)"]]
            md += [f"*{title}*", table(STAT_HEADERS, rows)]
            by_date = sub.groupby(["date", "tercil"], observed=True)[f"ex_{h}"].mean().unstack()
            if {"Aguanta (bajo)", "Sufre (alto)"} <= set(by_date.columns):
                d = (by_date["Aguanta (bajo)"] - by_date["Sufre (alto)"]).dropna()
                s = summarize(d, pd.Series(pd.to_datetime(d.index).year.astype(str), index=d.index))
                md.append(f"- Aguanta − Sufre, mismo mes: media {pct(s['mean'])}, a favor {num(s['hit'] * 100, 0)}% "
                          f"(n={s['n']}), IC95 {ci(s['lo'], s['hi'])}")

    last = panel[panel["date"] == panel["date"].max()].sort_values("cap_dn")
    rows = [[r.sector, num(r.beta63), num(r.cap_up), num(r.cap_dn), f"{r.n_up}/{r.n_dn}"] for r in last.itertuples()]
    md += [f"\n### Foto actual ({pd.to_datetime(panel['date'].max()).date()}), como se vería en el bot",
           table(["Sector", "Beta 63r", "Captura ↑", "Captura ↓", "n↑/n↓"], rows)]
    return "\n".join(md) + "\n"


# ----------------------------------------------------------------------------- C. QQQ en el RRG


def eval_qqq(daily: pd.DataFrame, cfg, horizons=(4, 8)) -> str:
    prm = cfg.params
    weekly = resample_closes(daily[["SPY", "QQQ", "TQQQ"]].dropna(subset=["SPY", "QQQ"]), prm.frequency)
    x, y = compute_rrg(weekly[["SPY", "QQQ"]], "SPY", prm)
    df = pd.DataFrame({"x": x["QQQ"], "y": y["QQQ"]}).dropna()
    df["q"] = [quadrant(a, b) for a, b in zip(df["x"], df["y"])]
    df["mes"] = df.index.to_period("M").astype(str)
    md = ["## C. QQQ en el RRG contra SPY",
          f"Semanal, {df.index.min().date()} → {df.index.max().date()}. Cuadrante actual: **{df['q'].iloc[-1]}**."]
    for h in horizons:
        ex = (weekly["QQQ"].shift(-h) / weekly["QQQ"] - 1) - (weekly["SPY"].shift(-h) / weekly["SPY"] - 1)
        tq = weekly["TQQQ"].shift(-h) / weekly["TQQQ"] - 1 if "TQQQ" in weekly else pd.Series(dtype=float)
        df[f"ex_{h}"], df[f"tqqq_{h}"] = ex.reindex(df.index), tq.reindex(df.index)
        order = ["Líderes", "Debilitándose", "Rezagados", "Mejorando"]
        qs = [q for q in order if q in set(df["q"])] or sorted(df["q"].unique())
        rows = [row(q, summarize(df.loc[df["q"] == q, f"ex_{h}"], df.loc[df["q"] == q, "mes"])) for q in qs]
        rows.append(row("Todos", summarize(df[f"ex_{h}"], df["mes"])))
        md += [f"\n### Exceso de QQQ vs SPY a {h} semanas", table(STAT_HEADERS, rows)]
        if df[f"tqqq_{h}"].notna().any():
            rows = [row(q, summarize(df.loc[df["q"] == q, f"tqqq_{h}"], df.loc[df["q"] == q, "mes"])) for q in qs]
            rows.append(row("Todos", summarize(df[f"tqqq_{h}"], df["mes"])))
            md += [f"\n### Retorno de TQQQ a {h} semanas (desde {daily['TQQQ'].first_valid_index().date()})",
                   table(STAT_HEADERS, rows)]
    return "\n".join(md) + "\n"


# ----------------------------------------------------------------------------- main


def load_prices(args, cfg) -> pd.DataFrame:
    if args.closes:
        df = pd.read_csv(args.closes, index_col=0, parse_dates=True)
        return df.sort_index()
    tickers = {"SPY", "QQQ", "TQQQ", *cfg.sectors}
    for names in cfg.leaders.values():
        tickers.update(names)
    return fetch_closes_yfinance(tickers, "max").loc["2000-01-01":]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--closes", help="CSV de cierres diarios (index fecha, una columna por ticker)")
    ap.add_argument("--out", default=str(ROOT / "research" / "output"))
    args = ap.parse_args(argv)

    cfg = load_config()
    daily = load_prices(args, cfg)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    if not args.closes:
        daily.to_csv(out / "rotacion_v3_closes.csv")

    parts = [
        "# /rotacion v3 — evaluación offline",
        (f"Precios: {daily.index.min().date()} → {daily.index.max().date()}, {daily.shape[1]} tickers. "
         "IC marcados con * no cruzan 0. Observacional, no causal."),
    ]
    for fn in (eval_leaders, eval_reactions, eval_qqq):
        try:
            res = fn(daily, cfg)
            parts.append(res[0] if isinstance(res, tuple) else res)
        except Exception as exc:  # noqa: BLE001 — una sección rota no tapa las otras
            parts.append(f"## {fn.__name__}: ERROR {type(exc).__name__}: {exc}\n")
    report = "\n\n".join(parts)
    (out / "rotacion_v3_eval.md").write_text(report, encoding="utf-8")
    print(report)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
