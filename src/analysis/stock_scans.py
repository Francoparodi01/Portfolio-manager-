"""Indicadores por acción y scanners de /scan, en USD sobre el subyacente.

Solo lectura: no genera órdenes, no escribe en la base ni en decision_log, y no
alimenta scoring, umbrales, planes ni el Radar operativo. Determinista, sin LLM.
También lo usa /comparar.

Indicadores (sobre OHLCV diario ajustado de yfinance, alineado a las ruedas de SPY):
- SMA50, SMA200, pendiente de la SMA200 (cambio % en 20 ruedas), EMA200.
- ATR14 (media simple del true range) y extensión = (precio − SMA50) / ATR14.
- RSI14 de Wilder.
- Volumen relativo = volumen de la última rueda / promedio de las 20 anteriores.
- Compresión = percentil del ancho de Bollinger(20, 2) de hoy dentro de sus
  últimas 126 ruedas (≤ 20 → comprimido).

Scanners (5 nombres por tipo):
- rupturas: cierre > máximo de cierres de las N ruedas anteriores, volumen > 1,5× y
  precio > SMA50. Por defecto dos bloques: máximo de 55 ruedas y máximo de 20 ruedas
  (sin llegar a 55). Las que rompen con volumen pero debajo de la SMA50 se listan aparte.
- pullback200: SMA50 > SMA200, pendiente SMA200 > 0 y precio a ≤ 3% de la SMA200.
- rs: mayor suba de RS (percentil) en la semana, con suba también en el mes.
- volumen: volumen relativo > 1,5× en la última rueda.
- acumulacion: porción del volumen de 10 ruedas hecha en ruedas de suba.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta
from html import escape
import math
from typing import Any, Iterable, Mapping, Sequence

import pandas as pd

from src.analysis.relative_strength import (
    DISCLAIMER,
    RS_BENCHMARK,
    compute_rs_panel,
    fit_lines,
    signed_int,
    usd_symbol_for,
)

SCAN_HISTORY_PERIOD = "2y"
SCAN_TOP_N = 5
SMA_SHORT, SMA_LONG = 50, 200
SMA200_SLOPE_SESSIONS = 20
ATR_SESSIONS = 14
RSI_SESSIONS = 14
VOLUME_AVG_SESSIONS = 20
VOLUME_UNUSUAL_MULTIPLE = 1.5
BREAKOUT_SESSIONS = 20                 # usada por compute_features (prior_high20)
BREAKOUT_DEFAULT_WINDOWS = (55, 20)    # /scan rupturas: primero máx. 55, después máx. 20 sin llegar a 55
BREAKOUT_MIN_SESSIONS, BREAKOUT_MAX_SESSIONS = 10, 120   # rango válido de ruedas=N
BREAKOUT_REQUIRE_TREND = True          # solo rupturas con precio > SMA50
PULLBACK_MAX_DIST = 0.03
RS_MONTH_SESSIONS = 21
ACCUMULATION_SESSIONS = 10
BB_SESSIONS, BB_STD, BB_LOOKBACK = 20, 2.0, 126
COMPRESSION_MAX_PERCENTILE = 20.0
RSI_NEUTRAL = (40.0, 60.0)
EARNINGS_WARNING_SESSIONS = 5

SCAN_TYPES = ("rupturas", "pullback200", "rs", "volumen", "acumulacion")
SCAN_TITLES = {
    "rupturas": "Rupturas de 20 ruedas con volumen",
    "pullback200": "Retroceso a la SMA200 en tendencia alcista",
    "rs": "Mayores subas de RS (semana y mes)",
    "volumen": "Volumen inusual en la última rueda",
    "acumulacion": "Acumulación: volumen en ruedas de suba (10 ruedas)",
}
SCAN_RULES = {
    "rupturas": f"cierre &gt; máximo de cierres de las N ruedas previas, volumen &gt; 1,5× prom. {VOLUME_AVG_SESSIONS} y precio &gt; SMA50",
    "pullback200": "SMA50 &gt; SMA200, pendiente SMA200 &gt; 0 y precio a ≤ 3% de la SMA200",
    "rs": f"orden por Δ RS 5 ruedas; exige Δ RS {RS_MONTH_SESSIONS} ruedas &gt; 0",
    "volumen": f"volumen de hoy &gt; 1,5× prom. de {VOLUME_AVG_SESSIONS} ruedas previas",
    "acumulacion": f"% del volumen de {ACCUMULATION_SESSIONS} ruedas hecho en ruedas de suba; exige ≥ 6 subas",
}


def fetch_ohlcv_yfinance(tickers: Iterable[str], period: str) -> dict[str, pd.DataFrame]:
    """OHLCV diario ajustado en USD (yfinance). Devuelve {"Close","High","Low","Volume"}."""
    import yfinance as yf

    tickers = sorted(set(tickers))
    data = yf.download(tickers, period=period, interval="1d", auto_adjust=True, progress=False, threads=True)
    if data is None or data.empty:
        raise RuntimeError("yfinance no devolvió datos")
    out: dict[str, pd.DataFrame] = {}
    for field in ("Close", "High", "Low", "Volume"):
        frame = data[field].copy() if isinstance(data.columns, pd.MultiIndex) else data[[field]].copy()
        if not isinstance(data.columns, pd.MultiIndex):
            frame.columns = tickers
        frame.index = pd.to_datetime(frame.index).tz_localize(None)
        frame.columns = [str(c).upper() for c in frame.columns]
        out[field] = frame.sort_index()
    return out


# --------------------------------------------------------------------------- indicadores


@dataclass(frozen=True)
class Features:
    symbol: str
    as_of: date
    close: float
    sessions: int
    sma50: float | None
    sma200: float | None
    sma200_slope: float | None        # cambio relativo en 20 ruedas
    ema200: float | None
    atr14: float | None
    ext_atr: float | None             # (precio − SMA50) / ATR14
    rsi14: float | None
    vol_ratio: float | None
    prior_high20: float | None
    up_volume_share: float | None     # 10 ruedas
    up_days: int | None
    bb_width_pct: float | None        # percentil 0–100 en 126 ruedas

    @property
    def trend_checks(self) -> dict[str, bool | None]:
        def cmp(a, b):
            return None if a is None or b is None else a > b

        return {
            "SMA50 &gt; SMA200": cmp(self.sma50, self.sma200),
            "pendiente SMA200 &gt; 0": None if self.sma200_slope is None else self.sma200_slope > 0,
            "precio &gt; SMA50": cmp(self.close, self.sma50),
        }

    @property
    def compressed(self) -> bool | None:
        return None if self.bb_width_pct is None else self.bb_width_pct <= COMPRESSION_MAX_PERCENTILE


def _last(series: pd.Series) -> float | None:
    if series is None or series.empty:
        return None
    v = series.iloc[-1]
    return None if pd.isna(v) else float(v)


def _rsi_wilder(close: pd.Series, n: int = RSI_SESSIONS) -> float | None:
    if len(close) <= n:
        return None
    delta = close.diff()
    gain = delta.clip(lower=0).ewm(alpha=1 / n, adjust=False, min_periods=n).mean()
    loss = (-delta.clip(upper=0)).ewm(alpha=1 / n, adjust=False, min_periods=n).mean()
    g, l = _last(gain), _last(loss)
    if g is None or l is None:
        return None
    if l == 0:
        return 100.0 if g > 0 else 50.0
    return 100.0 - 100.0 / (1.0 + g / l)


def compute_features(
    symbol: str,
    close: pd.Series,
    high: pd.Series | None = None,
    low: pd.Series | None = None,
    volume: pd.Series | None = None,
) -> Features | None:
    """Indicadores de un símbolo; None si no tiene cierre en la última rueda de la serie."""
    if close is None or close.empty or pd.isna(close.iloc[-1]):
        return None
    as_of = pd.Timestamp(close.index[-1]).date()
    c = close.dropna()
    price = float(c.iloc[-1])
    n = len(c)
    sma50 = float(c.iloc[-SMA_SHORT:].mean()) if n >= SMA_SHORT else None
    sma200_s = c.rolling(SMA_LONG).mean()
    sma200 = _last(sma200_s) if n >= SMA_LONG else None
    slope = None
    if n >= SMA_LONG + SMA200_SLOPE_SESSIONS:
        prev = float(sma200_s.iloc[-1 - SMA200_SLOPE_SESSIONS])
        slope = sma200 / prev - 1.0 if prev else None
    ema200 = float(c.ewm(span=SMA_LONG, adjust=False).mean().iloc[-1]) if n >= SMA_LONG else None

    atr = None
    if high is not None and low is not None:
        frame = pd.concat({"h": high, "l": low, "c": close}, axis=1).dropna()
        if len(frame) > ATR_SESSIONS:
            pc = frame["c"].shift(1)
            tr = pd.concat([frame["h"] - frame["l"], (frame["h"] - pc).abs(), (frame["l"] - pc).abs()], axis=1).max(axis=1)
            atr = float(tr.iloc[-ATR_SESSIONS:].mean())
    ext = (price - sma50) / atr if atr and sma50 is not None and atr > 0 else None

    vol_ratio = up_share = None
    up_days = None
    if volume is not None:
        v = volume.reindex(close.index)
        last_v = v.iloc[-1]
        prior = v.iloc[:-1].dropna().iloc[-VOLUME_AVG_SESSIONS:]
        if not pd.isna(last_v) and len(prior) == VOLUME_AVG_SESSIONS and prior.mean() > 0:
            vol_ratio = float(last_v) / float(prior.mean())
        pair = pd.concat({"c": close, "v": v}, axis=1).dropna()
        if len(pair) > ACCUMULATION_SESSIONS:
            up = pair["c"].diff() > 0
            window = pair.iloc[-ACCUMULATION_SESSIONS:]
            upw = up.iloc[-ACCUMULATION_SESSIONS:]
            total = float(window["v"].sum())
            if total > 0:
                up_share = float(window["v"][upw].sum()) / total
                up_days = int(upw.sum())

    prior_high = float(c.iloc[-1 - BREAKOUT_SESSIONS:-1].max()) if n > BREAKOUT_SESSIONS else None

    bb_pct = None
    if n >= BB_SESSIONS + BB_LOOKBACK:
        mid = c.rolling(BB_SESSIONS).mean()
        std = c.rolling(BB_SESSIONS).std(ddof=0)
        width = ((2 * BB_STD * std) / mid).dropna().iloc[-BB_LOOKBACK:]
        if len(width) == BB_LOOKBACK:
            bb_pct = float((width < width.iloc[-1]).sum() / (len(width) - 1) * 100.0)

    return Features(
        symbol=symbol, as_of=as_of, close=price, sessions=n,
        sma50=sma50, sma200=sma200, sma200_slope=slope, ema200=ema200,
        atr14=atr, ext_atr=ext, rsi14=_rsi_wilder(c), vol_ratio=vol_ratio,
        prior_high20=prior_high, up_volume_share=up_share, up_days=up_days, bb_width_pct=bb_pct,
    )


def features_panel(ohlcv: Mapping[str, pd.DataFrame], symbols: Iterable[str], *, benchmark: str = RS_BENCHMARK) -> dict[str, Features]:
    closes = ohlcv["Close"]
    index = closes[benchmark].dropna().index if benchmark in closes.columns else closes.dropna(how="all").index
    out: dict[str, Features] = {}
    for sym in sorted({str(s).upper() for s in symbols} - {benchmark}):
        if sym not in closes.columns:
            continue
        get = lambda f: ohlcv[f][sym].reindex(index) if f in ohlcv and sym in ohlcv[f].columns else None  # noqa: E731
        feat = compute_features(sym, closes[sym].reindex(index), get("High"), get("Low"), get("Volume"))
        if feat is not None:
            out[sym] = feat
    return out


# --------------------------------------------------------------------------- scanners


@dataclass(frozen=True)
class ScanHit:
    symbol: str
    metric: float
    detail: str
    features: Features


def _pct(v: float | None) -> str:
    return "s/d" if v is None else f"{v * 100:+.1f}%".replace(".", ",")


def _x(v: float | None) -> str:
    return "s/d" if v is None else f"{v:.1f}×".replace(".", ",")


def run_scan(kind: str, feats: Mapping[str, Features], closes: pd.DataFrame | None = None) -> list[ScanHit]:
    if kind not in SCAN_TYPES:
        raise ValueError(f"tipo de scan desconocido: {kind}")
    hits: list[ScanHit] = []
    if kind == "rupturas":
        if closes is None:
            raise ValueError("scan rupturas necesita los cierres")
        result = scan_breakouts(feats, closes)
        return [h for _, group in result.groups for h in group]
    elif kind == "pullback200":
        for f in feats.values():
            if f.sma50 and f.sma200 and f.sma200_slope is not None and f.sma50 > f.sma200 and f.sma200_slope > 0:
                dist = f.close / f.sma200 - 1
                if abs(dist) <= PULLBACK_MAX_DIST:
                    hits.append(ScanHit(f.symbol, -abs(dist), f"a {_pct(dist)} de la SMA200", f))
    elif kind == "volumen":
        for f in feats.values():
            if f.vol_ratio and f.vol_ratio > VOLUME_UNUSUAL_MULTIPLE:
                hits.append(ScanHit(f.symbol, f.vol_ratio, f"vol {_x(f.vol_ratio)} prom. 20", f))
    elif kind == "acumulacion":
        for f in feats.values():
            if f.up_volume_share is not None and (f.up_days or 0) >= 6:
                hits.append(ScanHit(f.symbol, f.up_volume_share, f"{f.up_volume_share * 100:.0f}% del vol. en subas · {f.up_days}/10 subas", f))
    elif kind == "rs":
        if closes is None:
            raise ValueError("scan rs necesita los cierres")
        week = compute_rs_panel(closes)
        month = compute_rs_panel(closes, delta_sessions=RS_MONTH_SESSIONS)
        for sym, f in feats.items():
            w, m = week.get(sym), month.get(sym)
            if w and m and w.rs_delta_1w is not None and m.rs_delta_1w is not None and m.rs_delta_1w > 0 and w.rs_delta_1w > 0:
                hits.append(ScanHit(sym, w.rs_delta_1w, f"RS {w.rs:.0f} · Δ sem {signed_int(w.rs_delta_1w)} · Δ mes {signed_int(m.rs_delta_1w)}", f))
    hits.sort(key=lambda h: (-h.metric, h.symbol))
    return hits[:SCAN_TOP_N]


@dataclass(frozen=True)
class BreakoutResult:
    windows: tuple[int, ...]
    groups: tuple[tuple[int, tuple[ScanHit, ...]], ...]   # (ventana, hits) en orden de ventana descendente
    below_trend: tuple[ScanHit, ...]                       # rompen con volumen pero precio <= SMA50


def validate_breakout_sessions(value: int) -> int:
    n = int(value)
    if not BREAKOUT_MIN_SESSIONS <= n <= BREAKOUT_MAX_SESSIONS:
        raise ValueError(f"ruedas tiene que estar entre {BREAKOUT_MIN_SESSIONS} y {BREAKOUT_MAX_SESSIONS}")
    return n


def scan_breakouts(
    feats: Mapping[str, Features],
    closes: pd.DataFrame,
    *,
    windows: Sequence[int] = BREAKOUT_DEFAULT_WINDOWS,
    require_trend: bool = BREAKOUT_REQUIRE_TREND,
    top_n: int = SCAN_TOP_N,
    benchmark: str = RS_BENCHMARK,
) -> BreakoutResult:
    """Rupturas por ventana. Cada símbolo va a la ventana más larga que rompe (55 antes que 20)."""
    wins = tuple(sorted({validate_breakout_sessions(w) for w in windows}, reverse=True))
    cols = {str(c).upper(): c for c in closes.columns}
    index = closes[cols[benchmark]].dropna().index if benchmark in cols else closes.dropna(how="all").index
    grouped: dict[int, list[ScanHit]] = {w: [] for w in wins}
    below: list[ScanHit] = []
    for sym, f in feats.items():
        if sym not in cols or not f.vol_ratio or f.vol_ratio <= VOLUME_UNUSUAL_MULTIPLE:
            continue
        c = closes[cols[sym]].reindex(index).dropna()
        for w in wins:
            if len(c) <= w:
                continue
            prior = float(c.iloc[-1 - w:-1].max())
            if f.close > prior:
                detail = f"{_pct(f.close / prior - 1)} sobre máx. {w} · vol {_x(f.vol_ratio)}"
                hit = ScanHit(sym, f.vol_ratio, detail, f)
                trend_ok = f.sma50 is not None and f.close > f.sma50
                (grouped[w] if trend_ok or not require_trend else below).append(hit)
                break
    order = lambda h: (-h.metric, h.symbol)  # noqa: E731
    return BreakoutResult(
        windows=wins,
        groups=tuple((w, tuple(sorted(grouped[w], key=order)[:top_n])) for w in wins),
        below_trend=tuple(sorted(below, key=order)),
    )


# --------------------------------------------------------------------------- earnings


def earnings_within(
    events: Iterable[Any],
    tickers: Iterable[str],
    *,
    today: date | None = None,
    sessions: int = EARNINGS_WARNING_SESSIONS,
) -> dict[str, date]:
    """{ticker: fecha} de los que reportan en ≤ `sessions` ruedas (calendario BYMA)."""
    from src.analysis.upcoming_earnings_core import trading_sessions_until

    wanted = {str(t).upper() for t in tickers}
    today = today or date.today()
    out: dict[str, date] = {}
    for ev in events:
        t = str(getattr(ev, "ticker", "")).upper()
        d = getattr(ev, "event_date", None)
        if t in wanted and d and d >= today and trading_sessions_until(d, today=today) <= sessions:
            out[t] = min(out.get(t, d), d)
    return out


async def load_earnings_warnings(db: Any, tickers: Sequence[str], *, today: date | None = None) -> dict[str, date]:
    from src.analysis.upcoming_earnings_core import upcoming_earnings_from_rows

    today = today or date.today()
    rows = await db.get_upcoming_earnings_events(
        from_date=today, to_date=today + timedelta(days=12), tickers=list(tickers), limit=500
    )
    return earnings_within(upcoming_earnings_from_rows(rows), tickers, today=today)


# --------------------------------------------------------------------------- símbolos locales


def local_names(assets: Sequence[Mapping[str, Any]]) -> dict[str, list[str]]:
    """{símbolo USD: [tickers locales]} para mostrar el ticker que se opera en Cocos."""
    out: dict[str, list[str]] = {}
    for a in assets:
        t = str(a.get("ticker") or "").upper()
        sym, _ = usd_symbol_for(t, a.get("asset_type"))
        if sym and t and t not in out.setdefault(sym, []):
            out[sym].append(t)
    return out


def display_name(symbol: str, names: Mapping[str, Sequence[str]]) -> str:
    local = (names.get(symbol) or [symbol])[0]
    return f"<b>{escape(local)}</b>" + (f" [{escape(symbol)}]" if local != symbol else "")


def _ext(f: Features) -> str:
    return "ext s/d" if f.ext_atr is None or math.isnan(f.ext_atr) else f"ext {f.ext_atr:+.1f} ATR".replace(".", ",")


# --------------------------------------------------------------------------- Telegram


def scan_usage() -> str:
    return "Uso: <code>/scan " + " | ".join(SCAN_TYPES) + "</code>"


def _hit_line(i: int, h: ScanHit, names: Mapping[str, Sequence[str]], earnings: Mapping[str, date]) -> str:
    locals_ = names.get(h.symbol) or [h.symbol]
    dates = [earnings[t] for t in (*locals_, h.symbol) if t in earnings]
    warn = f" ⚠️ balance {min(dates):%d/%m}" if dates else ""
    return f"{i}. {display_name(h.symbol, names)} · {escape(h.detail)} · {_ext(h.features)}{warn}"


def render_breakouts(
    result: BreakoutResult,
    *,
    names: Mapping[str, Sequence[str]],
    earnings: Mapping[str, date],
    as_of: date | None,
    universe_count: int,
) -> str:
    when = as_of.strftime("%d/%m/%Y") if as_of else "s/d"
    wins = result.windows
    title = "Rupturas con volumen" + (f" (máx. {wins[0]} ruedas)" if len(wins) == 1 else "")
    lines = [
        f"<b>🔎 Scan: {escape(title)}</b>",
        f"<i>Universo del radar en USD · cierre {when} · n={universe_count}</i>",
    ]
    for pos, (w, hits) in enumerate(result.groups):
        lines.append("")
        if len(wins) > 1:
            longer = wins[pos - 1] if pos else None
            label = f"Máximo de {w} ruedas" + (f" (sin llegar al de {longer})" if longer else "")
            lines.append(f"<b>{escape(label)}</b>")
        if not hits:
            lines.append("Ninguna.")
        lines.extend(_hit_line(i, h, names, earnings) for i, h in enumerate(hits, start=1))
    excluded_groups = (
        ([h for h in result.below_trend if h.features.sma50 is not None], "Descartadas por no superar la SMA50"),
        ([h for h in result.below_trend if h.features.sma50 is None], "Sin SMA50 disponible; tendencia no evaluable"),
    )
    for excluded, label in excluded_groups:
        if not excluded:
            continue
        shown = ", ".join(display_name(h.symbol, names) for h in excluded[:SCAN_TOP_N])
        extra = len(excluded) - SCAN_TOP_N
        more = f" y {extra} más" if extra > 0 else ""
        lines += ["", f"<i>{label}: {len(excluded)}</i> · {shown}{more}"]
    footer = [
        "",
        f"<i>Regla: {SCAN_RULES['rupturas']}. Cada nombre va en la ventana más larga que rompe.</i>",
        f"<i>Otra ventana: /scan rupturas ruedas=N (N entre {BREAKOUT_MIN_SESSIONS} y {BREAKOUT_MAX_SESSIONS}).</i>",
        "<i>Extensión = (precio − SMA50) / ATR14. ⚠️ = reporta en ≤ 5 ruedas. Volumen del subyacente en EE.UU., no liquidez BYMA.</i>",
        f"<i>{DISCLAIMER}</i>",
    ]
    return fit_lines(lines, footer=footer)


def render_scan(
    kind: str,
    hits: Sequence[ScanHit],
    *,
    names: Mapping[str, Sequence[str]],
    earnings: Mapping[str, date],
    as_of: date | None,
    universe_count: int,
) -> str:
    when = as_of.strftime("%d/%m/%Y") if as_of else "s/d"
    lines = [
        f"<b>🔎 Scan: {escape(SCAN_TITLES[kind])}</b>",
        f"<i>Universo del radar en USD · cierre {when} · n={universe_count}</i>",
        "",
    ]
    if not hits:
        lines.append("Ningún nombre cumple la regla hoy.")
    lines.extend(_hit_line(i, h, names, earnings) for i, h in enumerate(hits, start=1))
    footer = [
        "",
        f"<i>Regla: {SCAN_RULES[kind]}.</i>",
        "<i>Extensión = (precio − SMA50) / ATR14. ⚠️ = reporta en ≤ 5 ruedas. Volumen del subyacente en EE.UU., no liquidez BYMA.</i>",
        f"<i>{DISCLAIMER}</i>",
    ]
    return fit_lines(lines, footer=footer)
