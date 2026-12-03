"""Rotación sectorial de los ETF SPDR contra SPY.

Solo lectura y descriptivo: no toca planner, órdenes ni decision_log.

Definición (02/12/2026). Para cada sector, en la frecuencia de la ventana:
    X = exceso vs el benchmark en el período: (P_t / P_base - 1) - (B_t / B_base - 1)
        base = cierre anterior al inicio del período (`desde=`, o `window` períodos atrás)
    Y = exceso vs el benchmark reciente: el mismo cálculo sobre los últimos `recent` períodos
Cuadrantes, por signo:
    Líderes        X >= 0, Y >= 0   le ganó al benchmark en el período y le sigue ganando
    Debilitándose  X >= 0, Y <  0   le ganó en el período, pero ahora pierde
    Rezagados      X <  0, Y <  0   perdió en el período y sigue perdiendo
    Mejorando      X <  0, Y >= 0   perdió en el período, pero ahora le gana

Reemplaza a la aproximación del RRG de JdK (z-score de sector/SPY y de su variación). Esa
versión medía cada sector contra su propio promedio y no contra SPY: en 2005-2026 su cuadrante
contradecía estos signos el 38% de las veces (por ejemplo, "Mejorando" mientras seguía perdiendo).
Todo usa solo datos hasta la fecha de corte: sin look-ahead.
"""

from __future__ import annotations

import io
import json
import math
from dataclasses import dataclass, field, fields, replace
from datetime import date, datetime
from pathlib import Path
from typing import Callable, Iterable, Optional

import pandas as pd

DEFAULT_CONFIG_PATH = Path(__file__).resolve().parents[2] / "config" / "sector_rotation.json"

LEADING = "Líderes"
WEAKENING = "Debilitándose"
LAGGING = "Rezagados"
IMPROVING = "Mejorando"
QUADRANT_ORDER = (LEADING, WEAKENING, LAGGING, IMPROVING)
ICONS = {LEADING: "🟢", WEAKENING: "🟡", LAGGING: "🔴", IMPROVING: "🔵"}
QUADRANT_MEANING = {
    LEADING: "le ganó a {b} en el período y le sigue ganando",
    WEAKENING: "le ganó a {b} en el período, pero ahora pierde",
    LAGGING: "perdió contra {b} en el período y sigue perdiendo",
    IMPROVING: "perdió contra {b} en el período, pero ahora le gana",
}

DISCLAIMER = "Describe la rotación pasada; no es una señal de compra ni de venta."

DATE_FORMATS = ("%d/%m/%Y", "%Y-%m-%d")
MIN_RANGE_DAYS = 14
DAILY_MAX_RANGE_DAYS = 183  # hasta ~6 meses se mide en ruedas; más largo, en semanas
MIN_WINDOW_PERIODS = 8


# --------------------------------------------------------------------------- config


@dataclass(frozen=True)
class RRGParams:
    frequency: str = "W-FRI"
    window: int = 26  # períodos del eje X (exceso en el período)
    recent: int = 4  # períodos del eje Y (exceso reciente)
    tail_length: int = 5
    history_period: str = "10y"
    forward_periods: tuple[int, ...] = (4, 8)


@dataclass(frozen=True)
class RotationConfig:
    benchmark: str
    sectors: dict[str, str]
    leaders: dict[str, list[str]]
    params: RRGParams


def load_config(path: Path | str | None = None) -> RotationConfig:
    raw = json.loads(Path(path or DEFAULT_CONFIG_PATH).read_text(encoding="utf-8"))
    leaders = {k: list(v) for k, v in raw.get("leaders", {}).items() if not k.startswith("_")}
    known = {f.name for f in fields(RRGParams)}
    params_raw = {k: v for k, v in raw.get("params", {}).items() if k in known}
    if "forward_periods" in params_raw:
        params_raw["forward_periods"] = tuple(params_raw["forward_periods"])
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


def _is_weekly(frequency: str) -> bool:
    return frequency.upper() not in ("D", "1D", "B")


# --------------------------------------------------------------------------- exceso vs benchmark


def excess_vs_base(closes: pd.DataFrame, benchmark: str, base: pd.Series) -> pd.DataFrame:
    """Exceso acumulado de cada columna vs el benchmark desde los precios `base`."""
    ret = closes.div(base) - 1.0
    return ret.drop(columns=[benchmark]).sub(ret[benchmark], axis=0)


def trailing_excess(closes: pd.DataFrame, benchmark: str, periods: int) -> pd.DataFrame:
    """Exceso vs el benchmark de los últimos `periods` períodos, en cada fecha (solo mira atrás)."""
    ret = closes / closes.shift(periods) - 1.0
    return ret.drop(columns=[benchmark]).sub(ret[benchmark], axis=0)


def relative_change(closes: pd.DataFrame, benchmark: str, periods: int) -> dict[str, float]:
    """Exceso simple (sector - benchmark) de los últimos `periods` períodos, por ticker.

    Lo reutiliza src/analysis/relative_strength.py: mantener la fórmula.
    """
    out: dict[str, float] = {}
    for t in closes.columns:
        if t == benchmark:
            continue
        pair = closes[[t, benchmark]].dropna()
        if len(pair) > periods:
            a, b = pair.iloc[-1 - periods], pair.iloc[-1]
            out[t] = float((b[t] / a[t] - 1) - (b[benchmark] / a[benchmark] - 1))
    return out


def quadrant(x: float, y: float) -> str:
    if x >= 0:
        return LEADING if y >= 0 else WEAKENING
    return IMPROVING if y >= 0 else LAGGING


@dataclass
class RRGPoint:
    ticker: str
    name: str
    x: float  # exceso en el período (fracción: -0.14 = -14%)
    y: float  # exceso reciente (fracción)
    quadrant: str
    prev_quadrant: Optional[str]
    tail: list[tuple[float, float]] = field(default_factory=list)  # del más viejo al actual


def snapshot(
    x_df: pd.DataFrame,
    y_df: pd.DataFrame,
    names: dict[str, str],
    tail_length: int,
) -> list[RRGPoint]:
    points: list[RRGPoint] = []
    for ticker in x_df.columns:
        if ticker not in y_df.columns:
            continue
        pair = pd.concat([x_df[ticker], y_df[ticker]], axis=1, keys=["x", "y"], sort=True).dropna()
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
                tail=[(float(a), float(b)) for a, b in tail_df.to_numpy()],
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
    x_df: pd.DataFrame,
    y_df: pd.DataFrame,
    horizons: Iterable[int],
) -> list[ForwardStat]:
    """Exceso de retorno futuro (sector - benchmark) según el cuadrante del período t.

    x_df / y_df tienen que usar solo datos <= t (p. ej. trailing_excess).
    Observacional: las ventanas se solapan y los sectores están correlacionados,
    así que n sobreestima la información independiente.
    """
    stats: list[ForwardStat] = []
    bench = closes[benchmark]
    sectors = [c for c in x_df.columns if c in closes.columns and c in y_df.columns]
    for h in horizons:
        fwd_s = closes[sectors].shift(-h) / closes[sectors] - 1.0
        fwd_b = bench.shift(-h) / bench - 1.0
        excess = fwd_s.sub(fwd_b, axis=0)
        frames = [pd.DataFrame({"x": x_df[t], "y": y_df[t], "ex": excess[t]}).dropna() for t in sectors]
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


def _pct(v: float) -> str:
    return f"{v * 100:+.1f}%".replace(".", ",")


@dataclass(frozen=True)
class Reading:
    summary: str  # título + medición + cuadrantes (entra en el caption de la foto)
    detail: str  # cómo leerlo, números, lectura, líderes, histórico, disclaimer

    @property
    def full(self) -> str:
        return f"{self.summary}\n\n{self.detail}"


def build_reading(
    points: list[RRGPoint],
    as_of: date,
    benchmark: str,
    stats: list[ForwardStat] | None = None,
    leaders: dict[str, list[RRGPoint]] | None = None,
    frequency_label: str = "semanal",
    unit: str = "sem",
    recent: int = 4,
    window_line: str | None = None,
    history_label: str | None = None,
) -> Reading:
    by_q: dict[str, list[RRGPoint]] = {q: [] for q in QUADRANT_ORDER}
    for p in points:
        by_q[p.quadrant].append(p)
    for q in by_q:
        by_q[q].sort(key=lambda p: -p.x)

    lines = [f"Rotación sectorial vs {benchmark} · {frequency_label} · al {as_of:%d/%m/%Y}"]
    if window_line:
        lines.append(window_line)
    lines.append("")
    for q in QUADRANT_ORDER:
        tick = ", ".join(p.ticker for p in by_q[q]) or "—"
        lines.append(f"{ICONS[q]} {q} ({len(by_q[q])}): {tick}")
    summary = "\n".join(lines)

    lines = ["Cómo leerlo"]
    for q in QUADRANT_ORDER:
        lines.append(f"{ICONS[q]} {q}: {QUADRANT_MEANING[q].format(b=benchmark)}.")

    recent_label = f"últimas {recent} {unit}"
    lines += ["", f"Exceso vs {benchmark} (período | {recent_label})"]
    for p in sorted(points, key=lambda p: -p.x):
        lines.append(f"{ICONS[p.quadrant]} {p.ticker} {p.name}: {_pct(p.x)} | {_pct(p.y)}")

    lines += ["", "Lectura"]
    total = len(points)
    beat = sum(1 for p in points if p.x >= 0)
    gaining = sum(1 for p in points if p.y >= 0)
    if total:
        lines.append(
            f"• {beat} de {total} sectores le ganaron a {benchmark} en el período; "
            f"{gaining} le vienen ganando en las {recent_label}."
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
    if xlk and xlk.x < 0 and total and beat / total >= 0.7:
        lines.append(
            f"• Ojo: {beat} de {total} sectores le ganaron a {benchmark} con tecnología (el sector de mayor "
            f"peso en {benchmark}) por debajo. Parte de esa ventaja es simplemente no ser tech."
        )

    for sector, pts in (leaders or {}).items():
        if not pts:
            continue
        lines += ["", f"Líderes de {sector} vs {benchmark} (período | {recent_label})"]
        for p in sorted(pts, key=lambda p: -p.x):
            lines.append(f"{ICONS[p.quadrant]} {p.ticker}: {_pct(p.x)} | {_pct(p.y)}")

    if stats:
        header = f"Histórico del método ({history_label}, descriptivo)" if history_label else "Histórico del método (descriptivo)"
        lines += ["", header]
        for h in sorted({s.horizon for s in stats}):
            imp = next((s for s in stats if s.quadrant == IMPROVING and s.horizon == h), None)
            base = next((s for s in stats if s.quadrant == "Todos" and s.horizon == h), None)
            if imp and base:
                lines.append(
                    f"• Mejorando → exceso a {h} {unit}: media {_pct(imp.mean_excess)}, "
                    f"positivo {imp.hit_rate:.0%} (n={imp.n}) · todos: {_pct(base.mean_excess)}, "
                    f"{base.hit_rate:.0%} (n={base.n})"
                )
        lines.append("• Ventanas solapadas y sectores correlacionados: el n efectivo es mucho menor.")

    lines += ["", DISCLAIMER]
    return Reading(summary=summary, detail="\n".join(lines))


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


def _axis_limit(values: list[float], floor: float) -> float:
    """Límite simétrico (en %) con margen, redondeado a un paso legible."""
    v = max([floor, *(abs(x) * 1.15 for x in values)])
    step = 0.5 if v < 5 else 1.0 if v < 10 else 2.5 if v < 25 else 5.0
    return math.ceil(v / step) * step


def _pct_tick(v: float, decimals: int) -> str:
    if abs(v) < 1e-9:
        return "0%"
    return f"{v:+.{decimals}f}%".replace(".", ",")


def render_chart(
    points: list[RRGPoint],
    as_of: date,
    benchmark: str,
    title: str | None = None,
    subtitle: str | None = None,
    x_label: str | None = None,
    y_label: str | None = None,
) -> bytes:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.patches import Rectangle
    from matplotlib.ticker import FuncFormatter

    # El gráfico trabaja en puntos porcentuales.
    pts = [
        (p, [(a * 100, b * 100) for a, b in (p.tail or [(p.x, p.y)])], p.x * 100, p.y * 100) for p in points
    ]
    lim_x = _axis_limit([c[0] for _, tail, _, _ in pts for c in tail], floor=2.0)
    lim_y = _axis_limit([c[1] for _, tail, _, _ in pts for c in tail], floor=1.0)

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

    for p, tail, px, py in pts:
        color = _COLORS[p.quadrant]
        tx, ty = zip(*tail)
        ax.plot(tx, ty, color=color, lw=1.8, alpha=0.85, zorder=2, solid_capstyle="round")
        if len(tail) > 1:
            ax.scatter(tx[:-1], ty[:-1], s=6, color=color, alpha=0.6, zorder=2)
        ax.scatter([px], [py], s=70, color=_BG, edgecolors=color, linewidths=2.2, zorder=3)
        ax.scatter([px], [py], s=14, color="white", zorder=4)

    label_pos = _spread_labels([px for _, _, px, _ in pts], [py for _, _, _, py in pts], 2 * lim_x, 2 * lim_y)
    for (p, _, px, py), (lx, ly) in zip(pts, label_pos):
        ax.annotate(
            p.ticker,
            xy=(px, py),
            xytext=(lx + lim_x * 0.03, ly),
            color="white",
            fontsize=8.5,
            fontweight="bold",
            family="monospace",
            va="center",
            zorder=5,
            arrowprops=(
                dict(arrowstyle="-", color="#6b778a", lw=0.6, shrinkA=0, shrinkB=4)
                if abs(ly - py) > lim_y * 0.04
                else None
            ),
        )

    ax.set_xlim(-lim_x, lim_x)
    ax.set_ylim(-lim_y, lim_y)
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: _pct_tick(v, 0 if lim_x >= 5 else 1)))
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: _pct_tick(v, 0 if lim_y >= 5 else 1)))
    label_style = dict(color="#c9d1dc", fontsize=9, family="monospace", fontweight="bold")
    ax.set_xlabel(x_label or f"EXCESO vs {benchmark} EN EL PERÍODO", **label_style)
    ax.set_ylabel(y_label or f"EXCESO vs {benchmark} RECIENTE", **label_style)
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
    fig.text(0.01, 0.01, f"◄ perdió contra {benchmark}", color="#6b778a", fontsize=8, family="monospace")
    fig.text(0.99, 0.01, f"le ganó a {benchmark} ►", color="#6b778a", fontsize=8, family="monospace", ha="right")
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


def parse_date(value: str) -> date:
    for fmt in DATE_FORMATS:
        try:
            return datetime.strptime(value.strip(), fmt).date()
        except ValueError:
            continue
    raise ValueError(f"Fecha inválida: {value}. Usá DD/MM/AAAA.")


@dataclass(frozen=True)
class MeasurementWindow:
    start: date  # primera rueda del período
    end: date  # última rueda usada
    base: date  # cierre de referencia (el anterior a `start`)
    periods: int
    recent: int
    tail: int
    weekly: bool

    @property
    def unit(self) -> str:
        return "sem" if self.weekly else "ruedas"

    def line(self, benchmark: str = "SPY") -> str:
        return (
            f"Medición: exceso vs {benchmark} en {self.periods} {self.unit} "
            f"({self.start:%d/%m/%Y} → {self.end:%d/%m/%Y}) · reciente: últimas {self.recent} {self.unit} · "
            f"cola: últimas {self.tail} {self.unit}"
        )

    def short(self) -> str:
        return (
            f"{self.periods} {self.unit} ({self.start:%d/%m/%Y} → {self.end:%d/%m/%Y}) · "
            f"reciente: últimas {self.recent} {self.unit}"
        )


@dataclass(frozen=True)
class _Window:
    params: RRGParams
    closes: pd.DataFrame  # muestreados (diario o semanal), con la historia previa
    marker: pd.Timestamp  # las filas con índice > marker forman el período
    base: pd.Series  # precios de referencia: cierre anterior al período
    base_date: date
    weekly: bool


def _default_window(daily: pd.DataFrame, prm: RRGParams) -> _Window:
    weekly = _is_weekly(prm.frequency)
    closes = resample_closes(daily, prm.frequency)
    needed = prm.window + 1
    if len(closes) < needed:
        unit = "sem" if weekly else "ruedas"
        raise ValueError(
            f"Historia insuficiente: hay {len(closes)} {unit} y hacen falta {needed}. "
            "Probá un rango más corto o más reciente."
        )
    marker = closes.index[-1 - prm.window]
    base_date = pd.Timestamp(daily.index[daily.index <= marker][-1]).date()
    return _Window(prm, closes, marker, closes.iloc[-1 - prm.window], base_date, weekly)


def _range_window(daily: pd.DataFrame, prm: RRGParams, desde: date) -> _Window:
    """Período desde `desde` hasta la última rueda: diario hasta ~6 meses, semanal si es más largo."""
    end = pd.Timestamp(daily.index.max()).date()
    if desde >= end:
        raise ValueError(f"'desde' ({desde:%d/%m/%Y}) tiene que ser anterior al último cierre ({end:%d/%m/%Y}).")
    span = (end - desde).days
    if span < MIN_RANGE_DAYS:
        raise ValueError(f"El rango tiene que ser de al menos {MIN_RANGE_DAYS} días (pediste {span}).")
    before = daily.index[daily.index < pd.Timestamp(desde)]
    if not len(before):
        raise ValueError(f"No hay precios anteriores al {desde:%d/%m/%Y} para usar de base.")
    base_ts = before[-1]
    weekly = span > DAILY_MAX_RANGE_DAYS
    freq = "W-FRI" if weekly else "B"
    closes = resample_closes(daily, freq)
    n = int((closes.index > base_ts).sum())
    if n < MIN_WINDOW_PERIODS:
        raise ValueError(f"El rango tiene pocas ruedas ({n}); mínimo {MIN_WINDOW_PERIODS}.")
    recent = min(max(2, round(n / 6.5)), n - 1)
    params = replace(
        prm,
        frequency=freq,
        window=n,
        recent=recent,
        forward_periods=(4, 8) if weekly else (20, 40),
    )
    return _Window(params, closes, base_ts, daily.loc[base_ts], pd.Timestamp(base_ts).date(), weekly)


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


def _period_points(
    win: _Window, closes: pd.DataFrame, base: pd.Series, benchmark: str, names: dict[str, str]
) -> list[RRGPoint]:
    x_df = excess_vs_base(closes.loc[closes.index > win.marker], benchmark, base)
    y_df = trailing_excess(closes, benchmark, win.params.recent)
    return snapshot(x_df, y_df, names, win.params.tail_length)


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
    """Sin fechas: semanal, exceso vs SPY en 26 semanas (X) y en las últimas 4 (Y).

    hasta: arma el cuadro como estaba al cierre de esa fecha (solo usa datos <= hasta).
    desde: el período va de `desde` al último cierre (o a `hasta`); diario hasta ~6 meses,
    semanal si es más largo. Y mide aproximadamente el último sexto del período.
    """
    cfg = config or load_config()
    bench = cfg.benchmark
    today = today or date.today()
    if hasta is not None and hasta > today:
        raise ValueError(f"'hasta' ({hasta:%d/%m/%Y}) no puede ser posterior a hoy.")
    custom = desde is not None or hasta is not None

    daily = _truncate(fetch([bench, *cfg.sectors], "max" if custom else cfg.params.history_period).dropna(axis=1, how="all"), hasta)
    if bench not in daily.columns or daily[bench].dropna().empty:
        raise RuntimeError(f"Sin precios para el benchmark {bench}")
    daily = daily.dropna(how="all")

    win = _range_window(daily, cfg.params, desde) if desde is not None else _default_window(daily, cfg.params)
    prm = win.params
    unit = "sem" if win.weekly else "ruedas"
    sectors = [s for s in cfg.sectors if s in win.closes.columns]
    points = _period_points(win, win.closes[[bench, *sectors]], win.base, bench, cfg.sectors)
    if not points:
        raise RuntimeError("Sin puntos válidos para el período")
    shown = {p.ticker for p in points}
    missing = [t for t in cfg.sectors if t not in shown]

    last_trade = pd.Timestamp(daily.index.max()).date()
    stale_days = ((hasta or today) - last_trade).days
    after_base = daily.index[daily.index > pd.Timestamp(win.base_date)]
    window = MeasurementWindow(
        start=pd.Timestamp(after_base[0]).date() if len(after_base) else last_trade,
        end=last_trade,
        base=win.base_date,
        periods=prm.window,
        recent=prm.recent,
        tail=prm.tail_length,
        weekly=win.weekly,
    )

    stats: list[ForwardStat] = []
    history_label = None
    if with_stats:
        hist = win.closes[[bench, *sectors]]
        x_hist = trailing_excess(hist, bench, prm.window)
        y_hist = trailing_excess(hist, bench, prm.recent)
        stats = forward_excess_by_quadrant(hist, bench, x_hist, y_hist, prm.forward_periods)
        valid = x_hist.dropna(how="all").index
        history_label = f"{valid[0]:%Y}–{last_trade:%Y}" if len(valid) else None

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
            ldaily = _truncate(fetch([bench, *names], "max" if custom else "3y").dropna(axis=1, how="all"), hasta)
            ldaily = ldaily.dropna(how="all")
            if bench not in ldaily.columns:
                continue
            at_base = ldaily.loc[ldaily.index <= pd.Timestamp(win.base_date)]
            if at_base.empty:
                continue
            lcloses = resample_closes(ldaily, prm.frequency)
            leaders_pts[sector] = _period_points(win, lcloses, at_base.iloc[-1], bench, {})

    reading = build_reading(
        points,
        last_trade,
        bench,
        stats=stats,
        leaders=leaders_pts,
        frequency_label="semanal" if win.weekly else "diario",
        unit=unit,
        recent=prm.recent,
        window_line=window.line(bench),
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
    png = render_chart(
        points,
        last_trade,
        bench,
        subtitle=window.short(),
        x_label=f"EXCESO vs {bench} EN EL PERÍODO",
        y_label=f"EXCESO vs {bench} ÚLTIMAS {prm.recent} {unit.upper()}",
    )
    return RotationReport(last_trade, caption, reading.detail, png, points, stats, stale_days, window)
