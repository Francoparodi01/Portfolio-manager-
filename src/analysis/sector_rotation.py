"""Rotación sectorial (RRG) de los ETF SPDR contra SPY.

Solo lectura y descriptivo: no toca planner, órdenes ni decision_log.

Método (aproximación abierta al RRG de JdK, cuya fórmula exacta es propietaria):
    rs        = precio_sector / precio_benchmark          (frecuencia semanal por defecto)
    rs_s      = EMA(rs, smooth_span)
    rs_ratio  = zscore(rs_s, ratio_window)                 -> eje X (0 = en línea con su media)
    roc       = rs_ratio - rs_ratio.shift(momentum_lag)
    rs_mom    = zscore(roc, momentum_window)               -> eje Y
Todas las ventanas son móviles hacia atrás: el valor de la semana t solo usa datos <= t,
así que las estadísticas históricas por cuadrante no tienen look-ahead.

Cuadrantes: Líderes (x>0, y>0) · Debilitándose (x>0, y<0) · Rezagados (x<0, y<0) · Mejorando (x<0, y>0).
"""

from __future__ import annotations

import io
import json
import math
from dataclasses import dataclass, field, replace
from datetime import date, datetime
from pathlib import Path
from typing import Callable, Iterable, Optional

import numpy as np
import pandas as pd

DEFAULT_CONFIG_PATH = Path(__file__).resolve().parents[2] / "config" / "sector_rotation.json"

LEADING = "Líderes"
WEAKENING = "Debilitándose"
LAGGING = "Rezagados"
IMPROVING = "Mejorando"
QUADRANT_ORDER = (LEADING, WEAKENING, LAGGING, IMPROVING)

DISCLAIMER = "Describe la rotación pasada; no es una señal de compra ni de venta."


# --------------------------------------------------------------------------- config


@dataclass(frozen=True)
class RRGParams:
    frequency: str = "W-FRI"
    smooth_span: int = 3
    ratio_window: int = 26
    momentum_lag: int = 4
    momentum_window: int = 26
    tail_length: int = 5
    history_period: str = "10y"
    forward_weeks: tuple[int, ...] = (4, 8)

    @property
    def min_periods(self) -> int:
        return self.ratio_window + self.momentum_lag + self.momentum_window


@dataclass(frozen=True)
class RotationConfig:
    benchmark: str
    sectors: dict[str, str]
    leaders: dict[str, list[str]]
    params: RRGParams


def load_config(path: Path | str | None = None) -> RotationConfig:
    raw = json.loads(Path(path or DEFAULT_CONFIG_PATH).read_text(encoding="utf-8"))
    leaders = {k: list(v) for k, v in raw.get("leaders", {}).items() if not k.startswith("_")}
    params_raw = dict(raw.get("params", {}))
    if "forward_weeks" in params_raw:
        params_raw["forward_weeks"] = tuple(params_raw["forward_weeks"])
    return RotationConfig(
        benchmark=raw.get("benchmark", "SPY"),
        sectors=dict(raw["sectors"]),
        leaders=leaders,
        params=RRGParams(**params_raw),
    )


# --------------------------------------------------------------------------- datos


def fetch_closes_yfinance(tickers: Iterable[str], period: str) -> pd.DataFrame:
    """Cierres diarios ajustados en USD (regla del proyecto: performance en USD vía yfinance)."""
    import yfinance as yf

    tickers = sorted(set(tickers))
    data = yf.download(
        tickers, period=period, interval="1d", auto_adjust=True, progress=False, threads=True
    )
    if data is None or data.empty:
        raise RuntimeError("yfinance no devolvió datos")
    closes = data["Close"] if isinstance(data.columns, pd.MultiIndex) else data[["Close"]]
    if not isinstance(data.columns, pd.MultiIndex):
        closes.columns = tickers
    closes.index = pd.to_datetime(closes.index).tz_localize(None)
    return closes.dropna(axis=1, how="all").sort_index()


def resample_closes(daily: pd.DataFrame, frequency: str) -> pd.DataFrame:
    if frequency.upper() in ("D", "1D", "B"):
        return daily.dropna(how="all")
    return daily.resample(frequency).last().dropna(how="all")


# --------------------------------------------------------------------------- RRG


def _zscore(df: pd.DataFrame, window: int) -> pd.DataFrame:
    mean = df.rolling(window, min_periods=window).mean()
    std = df.rolling(window, min_periods=window).std(ddof=0)
    return (df - mean) / std.replace(0.0, np.nan)


def compute_rrg(
    closes: pd.DataFrame, benchmark: str, params: RRGParams
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Devuelve (rs_ratio, rs_momentum), mismas columnas que `closes` sin el benchmark."""
    if benchmark not in closes.columns:
        raise KeyError(f"Falta el benchmark {benchmark} en los precios")
    bench = closes[benchmark]
    others = closes.drop(columns=[benchmark])
    rs = others.div(bench, axis=0)
    rs_s = rs.ewm(span=params.smooth_span, adjust=False).mean()
    ratio = _zscore(rs_s, params.ratio_window)
    roc = ratio - ratio.shift(params.momentum_lag)
    momentum = _zscore(roc, params.momentum_window)
    return ratio, momentum


def quadrant(x: float, y: float) -> str:
    if x >= 0:
        return LEADING if y >= 0 else WEAKENING
    return IMPROVING if y >= 0 else LAGGING


@dataclass
class RRGPoint:
    ticker: str
    name: str
    x: float
    y: float
    quadrant: str
    prev_quadrant: Optional[str]
    rs_up_streak: int  # períodos seguidos con rs_ratio subiendo
    tail: list[tuple[float, float]] = field(default_factory=list)  # del más viejo al actual
    rel_change: Optional[float] = None  # retorno del sector menos el del benchmark, últimos `momentum_lag` períodos


def _up_streak(series: pd.Series) -> int:
    diffs = series.dropna().diff().dropna().to_numpy()[::-1]
    streak = 0
    for d in diffs:
        if d > 0:
            streak += 1
        else:
            break
    return streak


def relative_change(closes: pd.DataFrame, benchmark: str, periods: int) -> dict[str, float]:
    """Exceso simple (sector - benchmark) de los últimos `periods` períodos, por ticker."""
    out: dict[str, float] = {}
    for t in closes.columns:
        if t == benchmark:
            continue
        pair = closes[[t, benchmark]].dropna()
        if len(pair) > periods:
            a, b = pair.iloc[-1 - periods], pair.iloc[-1]
            out[t] = float((b[t] / a[t] - 1) - (b[benchmark] / a[benchmark] - 1))
    return out


def snapshot(
    ratio: pd.DataFrame,
    momentum: pd.DataFrame,
    names: dict[str, str],
    tail_length: int,
    rel_changes: dict[str, float] | None = None,
) -> list[RRGPoint]:
    points: list[RRGPoint] = []
    for ticker in ratio.columns:
        pair = pd.concat([ratio[ticker], momentum[ticker]], axis=1, keys=["x", "y"]).dropna()
        if pair.empty:
            continue
        tail_df = pair.tail(tail_length)
        x, y = float(tail_df["x"].iloc[-1]), float(tail_df["y"].iloc[-1])
        prev_q = None
        if len(pair) >= 2:
            prev_q = quadrant(float(pair["x"].iloc[-2]), float(pair["y"].iloc[-2]))
        points.append(
            RRGPoint(
                ticker=ticker,
                name=names.get(ticker, ticker),
                x=x,
                y=y,
                quadrant=quadrant(x, y),
                prev_quadrant=prev_q,
                rs_up_streak=_up_streak(ratio[ticker]),
                tail=[(float(a), float(b)) for a, b in tail_df.to_numpy()],
                rel_change=(rel_changes or {}).get(ticker),
            )
        )
    return points


# --------------------------------------------------------------------------- histórico


@dataclass(frozen=True)
class ForwardStat:
    quadrant: str  # o "Todos"
    horizon: int
    n: int
    mean_excess: float
    hit_rate: float


def forward_excess_by_quadrant(
    closes: pd.DataFrame,
    benchmark: str,
    ratio: pd.DataFrame,
    momentum: pd.DataFrame,
    horizons: Iterable[int],
) -> list[ForwardStat]:
    """Exceso de retorno futuro (sector - benchmark) según el cuadrante del período t.

    Observacional: las ventanas se solapan y los sectores están correlacionados,
    así que n sobreestima la información independiente.
    """
    stats: list[ForwardStat] = []
    bench = closes[benchmark]
    sectors = [c for c in ratio.columns if c in closes.columns]
    for h in horizons:
        fwd_s = closes[sectors].shift(-h) / closes[sectors] - 1.0
        fwd_b = bench.shift(-h) / bench - 1.0
        excess = fwd_s.sub(fwd_b, axis=0)
        frames = []
        for t in sectors:
            df = pd.DataFrame({"x": ratio[t], "y": momentum[t], "ex": excess[t]}).dropna()
            frames.append(df)
        if not frames:
            continue
        allobs = pd.concat(frames, ignore_index=True)
        if allobs.empty:
            continue
        allobs["q"] = [quadrant(a, b) for a, b in zip(allobs["x"], allobs["y"])]
        for q in QUADRANT_ORDER:
            sub = allobs.loc[allobs["q"] == q, "ex"]
            if len(sub):
                stats.append(ForwardStat(q, h, int(len(sub)), float(sub.mean()), float((sub > 0).mean())))
        ex = allobs["ex"]
        stats.append(ForwardStat("Todos", h, int(len(ex)), float(ex.mean()), float((ex > 0).mean())))
    return stats


# --------------------------------------------------------------------------- lectura


def _fmt_pct(v: float) -> str:
    return f"{v * 100:+.1f}%".replace(".", ",")


def _fmt_num(v: float) -> str:
    return f"{v:+.1f}".replace(".", ",")


def build_reading(
    points: list[RRGPoint],
    as_of: date,
    benchmark: str,
    stats: list[ForwardStat] | None = None,
    leaders: dict[str, list[RRGPoint]] | None = None,
    frequency_label: str = "semanal",
    period_label: str = "sem",
    momentum_lag: int = 4,
    window_line: str | None = None,
    history_label: str | None = None,
) -> "Reading":
    by_q: dict[str, list[RRGPoint]] = {q: [] for q in QUADRANT_ORDER}
    for p in points:
        by_q[p.quadrant].append(p)
    for q in by_q:
        by_q[q].sort(key=lambda p: -p.x)

    lines = [f"Rotación sectorial vs {benchmark} · {frequency_label} · al {as_of:%d/%m/%Y}"]
    if window_line:
        lines.append(window_line)
    lines.append("")
    icons = {LEADING: "🟢", WEAKENING: "🟡", LAGGING: "🔴", IMPROVING: "🔵"}
    for q in QUADRANT_ORDER:
        tick = ", ".join(p.ticker for p in by_q[q]) or "—"
        lines.append(f"{icons[q]} {q} ({len(by_q[q])}): {tick}")
    summary = "\n".join(lines)

    lines = ["Lectura"]
    total = len(points)
    losing_mom = sum(1 for p in points if p.y < 0)
    if total:
        lines.append(f"• {losing_mom} de {total} sectores pierden momentum relativo contra {benchmark}.")

    def _rel(p: RRGPoint) -> str:
        if p.rel_change is None:
            return ""
        return f" Últimas {momentum_lag} {period_label}: {_fmt_pct(p.rel_change)} vs {benchmark}."

    for p in by_q[IMPROVING]:
        streak = (
            f"mejora hace {p.rs_up_streak} {period_label}"
            if p.rs_up_streak
            else "el momentum es positivo pero la fuerza relativa no mejoró en el último período"
        )
        lines.append(
            f"• {p.ticker} ({p.name}): sigue por debajo de {benchmark} en fuerza relativa (RS {_fmt_num(p.x)}), "
            f"pero {streak}.{_rel(p)}"
        )
    for p in by_q[LAGGING]:
        if p.rs_up_streak >= 2:
            lines.append(
                f"• {p.ticker}: rezagado, aunque mejora hace {p.rs_up_streak} {period_label} (posible giro, sin confirmar).{_rel(p)}"
            )

    changes = [p for p in points if p.prev_quadrant and p.prev_quadrant != p.quadrant]
    if changes:
        lines.append(
            "• Cambios de cuadrante: "
            + "; ".join(f"{p.ticker} {p.prev_quadrant} → {p.quadrant}" for p in changes)
            + "."
        )

    # Sesgo de composición: SPY está concentrado en tecnología.
    xlk = next((p for p in points if p.ticker == "XLK"), None)
    stronger = sum(1 for p in points if p.x > 0)
    if xlk and xlk.x < 0 and total and stronger / total >= 0.7:
        lines.append(
            f"• Ojo: {stronger} de {total} sectores están por encima de {benchmark} en fuerza relativa con tecnología "
            f"(el sector de mayor peso en {benchmark}) floja. Parte de esa fuerza es simplemente no ser tech."
        )

    if leaders:
        for sector, pts in leaders.items():
            if not pts:
                continue
            pts = sorted(pts, key=lambda p: QUADRANT_ORDER.index(p.quadrant))
            lines += ["", f"Líderes de {sector} vs {benchmark}"]
            for q in QUADRANT_ORDER:
                group = [p.ticker for p in pts if p.quadrant == q]
                if group:
                    lines.append(f"{icons[q]} {q}: {', '.join(group)}")
            improving_or_leading = sum(1 for p in pts if p.y >= 0)
            lines.append(f"• {improving_or_leading} de {len(pts)} con momentum relativo positivo.")
            ranked = sorted((p for p in pts if p.rel_change is not None), key=lambda p: -p.rel_change)
            if ranked:
                lines.append(
                    f"• Últimas {momentum_lag} {period_label} vs {benchmark}: "
                    + ", ".join(f"{p.ticker} {_fmt_pct(p.rel_change)}" for p in ranked)
                )

    if stats:
        lines += ["", f"Histórico del método ({history_label}, descriptivo)" if history_label else "Histórico del método (descriptivo)"]
        horizons = sorted({s.horizon for s in stats})
        for h in horizons:
            imp = next((s for s in stats if s.quadrant == IMPROVING and s.horizon == h), None)
            base = next((s for s in stats if s.quadrant == "Todos" and s.horizon == h), None)
            if imp and base:
                lines.append(
                    f"• Mejorando → exceso a {h} {period_label}: media {_fmt_pct(imp.mean_excess)}, "
                    f"positivo {imp.hit_rate:.0%} (n={imp.n}) · todos: {_fmt_pct(base.mean_excess)}, "
                    f"{base.hit_rate:.0%} (n={base.n})"
                )
        lines.append("• Ventanas solapadas y sectores correlacionados: el n efectivo es mucho menor.")

    lines += ["", DISCLAIMER]
    return Reading(summary=summary, detail="\n".join(lines))


@dataclass(frozen=True)
class Reading:
    summary: str  # título + cuadrantes (entra en el caption de la foto)
    detail: str   # lectura, líderes, histórico, disclaimer

    @property
    def full(self) -> str:
        return f"{self.summary}\n\n{self.detail}"


# --------------------------------------------------------------------------- gráfico

_COLORS = {LEADING: "#2fbf86", WEAKENING: "#e0a030", LAGGING: "#d9534f", IMPROVING: "#4a7fe0"}
_BG = "#0e131c"
_TINTS = {LEADING: "#11241f", WEAKENING: "#1c1a17", LAGGING: "#1a1517", IMPROVING: "#121b2b"}


def _spread_labels(xs: list[float], ys: list[float], span_x: float, span_y: float) -> list[tuple[float, float]]:
    """Separación simple de etiquetas para que no se pisen (repulsión iterativa)."""
    pos = [[x, y] for x, y in zip(xs, ys)]
    min_dx, min_dy = span_x * 0.045, span_y * 0.05
    for _ in range(60):
        moved = False
        for i in range(len(pos)):
            for j in range(i + 1, len(pos)):
                dx = pos[j][0] - pos[i][0]
                dy = pos[j][1] - pos[i][1]
                if abs(dx) < min_dx and abs(dy) < min_dy:
                    push = (min_dy - abs(dy)) / 2 + 1e-9
                    sign = 1 if dy >= 0 else -1
                    pos[i][1] -= sign * push
                    pos[j][1] += sign * push
                    moved = True
        if not moved:
            break
    return [(p[0], p[1]) for p in pos]


def render_chart(
    points: list[RRGPoint],
    as_of: date,
    benchmark: str,
    title: str | None = None,
    subtitle: str | None = None,
) -> bytes:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.patches import Rectangle

    allx = [c[0] for p in points for c in p.tail] or [0.0]
    ally = [c[1] for p in points for c in p.tail] or [0.0]
    lim_x = max(2.5, math.ceil(max(abs(v) for v in allx) * 1.15 * 2) / 2)
    lim_y = max(2.5, math.ceil(max(abs(v) for v in ally) * 1.15 * 2) / 2)

    fig, ax = plt.subplots(figsize=(12, 6.75), dpi=120)
    fig.patch.set_facecolor(_BG)
    ax.set_facecolor(_BG)
    for q, (x0, y0) in {
        LEADING: (0, 0),
        WEAKENING: (0, -lim_y),
        LAGGING: (-lim_x, -lim_y),
        IMPROVING: (-lim_x, 0),
    }.items():
        ax.add_patch(Rectangle((x0, y0), lim_x, lim_y, color=_TINTS[q], zorder=0, lw=0))
    ax.axhline(0, color="#3a4658", lw=0.8, ls="--", zorder=1)
    ax.axvline(0, color="#3a4658", lw=0.8, ls="--", zorder=1)

    corner = dict(color="#6b778a", fontsize=8, family="monospace")
    ax.text(-lim_x * 0.98, lim_y * 0.95, IMPROVING.upper(), ha="left", va="top", **corner)
    ax.text(lim_x * 0.98, lim_y * 0.95, LEADING.upper(), ha="right", va="top", **corner)
    ax.text(-lim_x * 0.98, -lim_y * 0.95, LAGGING.upper(), ha="left", va="bottom", **corner)
    ax.text(lim_x * 0.98, -lim_y * 0.95, WEAKENING.upper(), ha="right", va="bottom", **corner)

    for p in points:
        color = _COLORS[p.quadrant]
        tx, ty = zip(*p.tail)
        ax.plot(tx, ty, color=color, lw=1.8, alpha=0.85, zorder=2, solid_capstyle="round")
        if len(p.tail) > 1:
            ax.scatter(tx[:-1], ty[:-1], s=6, color=color, alpha=0.6, zorder=2)
        ax.scatter([p.x], [p.y], s=70, color=_BG, edgecolors=color, linewidths=2.2, zorder=3)
        ax.scatter([p.x], [p.y], s=14, color="white", zorder=4)

    label_pos = _spread_labels([p.x for p in points], [p.y for p in points], 2 * lim_x, 2 * lim_y)
    for p, (lx, ly) in zip(points, label_pos):
        ax.annotate(
            p.ticker,
            xy=(p.x, p.y),
            xytext=(lx + lim_x * 0.03, ly),
            color="white",
            fontsize=8.5,
            fontweight="bold",
            family="monospace",
            va="center",
            zorder=5,
            arrowprops=(
                dict(arrowstyle="-", color="#6b778a", lw=0.6, shrinkA=0, shrinkB=4)
                if abs(ly - p.y) > lim_y * 0.04
                else None
            ),
        )

    ax.set_xlim(-lim_x, lim_x)
    ax.set_ylim(-lim_y, lim_y)
    ax.set_xlabel(f"FUERZA RELATIVA vs {benchmark}", color="#c9d1dc", fontsize=9, family="monospace", fontweight="bold")
    ax.set_ylabel("MOMENTUM DE LA FUERZA RELATIVA", color="#c9d1dc", fontsize=9, family="monospace", fontweight="bold")
    ax.tick_params(colors="#6b778a", labelsize=8)
    for spine in ax.spines.values():
        spine.set_visible(False)
    ax.set_title(
        title or f"Rotación sectorial vs {benchmark} · al {as_of:%d/%m/%Y}",
        color="#e6ebf2",
        fontsize=11,
        family="monospace",
        loc="left",
        pad=18 if subtitle else 6,
    )
    if subtitle:
        ax.text(0, 1.012, subtitle, transform=ax.transAxes, color="#8b97a8", fontsize=8.5, family="monospace", va="bottom")
    fig.text(0.01, 0.01, f"◄ más débil que {benchmark}", color="#6b778a", fontsize=8, family="monospace")
    fig.text(0.99, 0.01, f"más fuerte que {benchmark} ►", color="#6b778a", fontsize=8, family="monospace", ha="right")
    fig.text(
        0.99,
        0.965,
        "Cola = últimos períodos · punto = actual",
        color="#6b778a",
        fontsize=7.5,
        family="monospace",
        ha="right",
    )
    fig.tight_layout(rect=(0, 0.03, 1, 1))
    buf = io.BytesIO()
    fig.savefig(buf, format="png", facecolor=_BG)
    plt.close(fig)
    return buf.getvalue()


# --------------------------------------------------------------------------- ventana de medición

DATE_FORMATS = ("%d/%m/%Y", "%Y-%m-%d")
MIN_RANGE_DAYS = 14
DAILY_MAX_RANGE_DAYS = 183  # hasta ~6 meses se mide en ruedas; más largo, en semanas
MIN_WINDOW_PERIODS = 8


def parse_date(value: str) -> date:
    for fmt in DATE_FORMATS:
        try:
            return datetime.strptime(value.strip(), fmt).date()
        except ValueError:
            continue
    raise ValueError(f"Fecha inválida: {value}. Usá DD/MM/AAAA.")


@dataclass(frozen=True)
class MeasurementWindow:
    start: date  # primera rueda de la ventana de fuerza relativa
    end: date  # última rueda usada
    periods: int
    momentum_lag: int
    tail: int
    weekly: bool

    @property
    def unit(self) -> str:
        return "sem" if self.weekly else "ruedas"

    def line(self) -> str:
        return (
            f"Medición: fuerza relativa sobre {self.periods} {self.unit} "
            f"({self.start:%d/%m/%Y} → {self.end:%d/%m/%Y}) · momentum: cambio a {self.momentum_lag} {self.unit} · "
            f"cola: últimas {self.tail} {self.unit}"
        )

    def short(self) -> str:
        return (
            f"{self.periods} {self.unit} ({self.start:%d/%m/%Y} → {self.end:%d/%m/%Y}) · "
            f"momentum a {self.momentum_lag} {self.unit}"
        )


def _window_start(daily: pd.DataFrame, closes: pd.DataFrame, periods: int, weekly: bool) -> date:
    if not weekly:
        return pd.Timestamp(closes.index[-periods]).date()
    if len(closes) > periods:
        prev_label = closes.index[-periods - 1]
        later = daily.index[daily.index > prev_label]
        if len(later):
            return pd.Timestamp(later[0]).date()
    return pd.Timestamp(daily.index[0]).date()


def params_for_range(base: RRGParams, closes_daily: pd.DataFrame, desde: date) -> tuple[RRGParams, pd.DataFrame]:
    """Ventana desde `desde` hasta la última rueda disponible: diaria hasta ~6 meses, semanal si es más larga."""
    end = pd.Timestamp(closes_daily.index.max()).date()
    if desde >= end:
        raise ValueError(f"'desde' ({desde:%d/%m/%Y}) tiene que ser anterior al último cierre ({end:%d/%m/%Y}).")
    span = (end - desde).days
    if span < MIN_RANGE_DAYS:
        raise ValueError(f"El rango tiene que ser de al menos {MIN_RANGE_DAYS} días (pediste {span}).")
    weekly = span > DAILY_MAX_RANGE_DAYS
    freq = "W-FRI" if weekly else "B"
    closes = resample_closes(closes_daily, freq)
    n = int((closes.index >= pd.Timestamp(desde)).sum())
    if n < MIN_WINDOW_PERIODS:
        raise ValueError(f"El rango tiene pocas ruedas ({n}); mínimo {MIN_WINDOW_PERIODS}.")
    lag = max(2, round(n / 6.5))
    params = replace(
        base,
        frequency=freq,
        ratio_window=n,
        momentum_window=n,
        momentum_lag=lag,
        forward_weeks=(4, 8) if weekly else (20, 40),
    )
    return params, closes


# --------------------------------------------------------------------------- orquestación


@dataclass
class RotationReport:
    as_of: date
    caption: str
    detail: str
    png: bytes
    points: list[RRGPoint]
    stats: list[ForwardStat]
    stale_days: int
    window: Optional[MeasurementWindow] = None


FetchFn = Callable[[Iterable[str], str], pd.DataFrame]


def _truncate(daily: pd.DataFrame, hasta: date | None) -> pd.DataFrame:
    if hasta is None:
        return daily
    return daily.loc[daily.index <= pd.Timestamp(hasta)]


def run_rotation(
    config: RotationConfig | None = None,
    fetch: FetchFn = fetch_closes_yfinance,
    with_leaders: bool = True,
    with_stats: bool = True,
    focus_sector: str | None = None,
    today: date | None = None,
    desde: date | None = None,
    hasta: date | None = None,
) -> RotationReport:
    """Sin fechas: comportamiento por defecto (semanal, 26 sem, momentum 4 sem).

    hasta: arma el cuadro como estaba al cierre de esa fecha (solo usa datos <= hasta).
    desde: la fuerza relativa se mide sobre el rango desde..hasta (diario hasta ~6 meses, semanal si es más largo).
    """
    cfg = config or load_config()
    today = today or date.today()
    if hasta is not None and hasta > today:
        raise ValueError(f"'hasta' ({hasta:%d/%m/%Y}) no puede ser posterior a hoy.")
    custom = desde is not None or hasta is not None
    period = "max" if custom else cfg.params.history_period

    tickers = [cfg.benchmark, *cfg.sectors]
    daily = _truncate(fetch(tickers, period).dropna(axis=1, how="all"), hasta)
    if cfg.benchmark not in daily.columns or daily[cfg.benchmark].dropna().empty:
        raise RuntimeError(f"Sin precios para el benchmark {cfg.benchmark}")
    daily = daily.dropna(how="all")
    missing = [t for t in cfg.sectors if t not in daily.columns or daily[t].dropna().empty]

    if desde is not None:
        prm, closes = params_for_range(cfg.params, daily, desde)
    else:
        prm = cfg.params
        closes = resample_closes(daily, prm.frequency)
    weekly = prm.frequency.upper() not in ("D", "1D", "B")
    period_label = "sem" if weekly else "ruedas"

    needed = prm.min_periods + prm.tail_length
    if len(closes) < needed:
        raise ValueError(
            f"Historia insuficiente para esa ventana: hay {len(closes)} {period_label} y hacen falta {needed}. "
            "Probá un rango más corto o más reciente."
        )
    ratio, momentum = compute_rrg(closes, cfg.benchmark, prm)
    points = snapshot(
        ratio, momentum, cfg.sectors, prm.tail_length, relative_change(closes, cfg.benchmark, prm.momentum_lag)
    )
    if not points:
        raise RuntimeError("Sin puntos RRG válidos")

    last_trade = pd.Timestamp(daily.index.max()).date()
    stale_days = ((hasta or today) - last_trade).days
    window = MeasurementWindow(
        start=_window_start(daily, closes, prm.ratio_window, weekly),
        end=last_trade,
        periods=prm.ratio_window,
        momentum_lag=prm.momentum_lag,
        tail=prm.tail_length,
        weekly=weekly,
    )

    stats = (
        forward_excess_by_quadrant(closes, cfg.benchmark, ratio, momentum, prm.forward_weeks) if with_stats else []
    )
    first_valid = ratio.dropna(how="all").index
    history_label = f"{first_valid[0]:%Y}–{last_trade:%Y}" if len(first_valid) else None

    leaders_pts: dict[str, list[RRGPoint]] = {}
    if with_leaders:
        if focus_sector:
            leader_sectors = [focus_sector]
        else:
            leader_sectors = [p.ticker for p in points if p.quadrant == IMPROVING][:2]
        for sector in leader_sectors:
            names = cfg.leaders.get(sector, [])
            if not names:
                continue
            ldaily = _truncate(fetch([cfg.benchmark, *names], "max" if custom else "3y").dropna(axis=1, how="all"), hasta)
            if cfg.benchmark not in ldaily.columns:
                continue
            lcloses = resample_closes(ldaily.dropna(how="all"), prm.frequency)
            if len(lcloses) < needed:
                continue
            lratio, lmom = compute_rrg(lcloses, cfg.benchmark, prm)
            leaders_pts[sector] = snapshot(
                lratio, lmom, {}, prm.tail_length, relative_change(lcloses, cfg.benchmark, prm.momentum_lag)
            )

    reading = build_reading(
        points,
        last_trade,
        cfg.benchmark,
        stats=stats,
        leaders=leaders_pts,
        frequency_label="semanal" if weekly else "diario",
        period_label=period_label,
        momentum_lag=prm.momentum_lag,
        window_line=window.line(),
        history_label=history_label,
    )
    caption = reading.summary
    if missing:
        caption += f"\nSin datos: {', '.join(missing)}"
    if stale_days > 4:
        ref = "la fecha pedida" if hasta else "hoy"
        caption = (
            f"⚠️ El último cierre disponible ({last_trade:%d/%m/%Y}) está {stale_days} días antes de {ref}.\n\n"
            + caption
        )
    png = render_chart(points, last_trade, cfg.benchmark, subtitle=window.short())
    return RotationReport(last_trade, caption, reading.detail, png, points, stats, stale_days, window)
