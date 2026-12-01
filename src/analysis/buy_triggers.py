"""Disparadores de compra por evento (shadow) para /ashadow.

Hipótesis que se mide: el BUY del planner es un *nivel* de score y llega tarde; las
compras buenas son *cambios de estado* (ruptura, pullback en tendencia, mejora de
fuerza relativa, setup activado). Este módulo detecta esos eventos con una sola
definición para el último cierre (`/ashadow`) y para la historia (`/ashadow estudio`).

Solo lectura respecto del producto: no genera órdenes, no escribe en decision_log y
no alimenta scoring, umbrales, planes ni el Radar operativo. Guarda los eventos del
último cierre en `buy_trigger_shadow_events` (tabla aditiva) para auditarlos después.

Precios: OHLCV diario ajustado en USD sobre el subyacente (yfinance), alineado a SPY.
Determinista, sin LLM. Los parámetros están fijos en PROTOCOL_PARAMETERS (pre-registro).

Disparadores (protocolo buy-triggers-v1):
- ruptura55: cierre > máximo de cierres de las 55 ruedas previas, volumen > 1,5× el
  promedio de 20 ruedas previas y cierre > SMA50.
- ruptura20: igual con 20 ruedas, sin romper el de 55.
- pullback: SMA50 > SMA200 y pendiente SMA200 (20 ruedas) > 0; en las 5 ruedas previas
  el mínimo tocó la zona de la SMA50 (≤ SMA50 × 1,02) y el RSI14 mínimo quedó entre 35
  y 50; hoy cierra sobre la SMA50 y sobre el cierre anterior (rebote).
- rs_cruce: percentil RS 63 ruedas vs SPY cruza 50 hacia arriba en 5 ruedas y el RS
  sube también contra 21 ruedas atrás.
- setup: Discovery Ledger, evento TRIGGERED* (radar_setup_events).
- planner: BUY del planner (decision_log, APPROVED/EXECUTED, sin radar ni manual).
- base: cualquier papel elegible cualquier día (la vara contra la que se compara).

Un mismo disparador no se repite para el mismo papel dentro de 10 ruedas (cooldown).
Medición: entrada al cierre de la rueda siguiente al evento; exceso vs SPY a 5/10/20
ruedas, neto de 0,75% ida y vuelta. IC95 por bootstrap de bloques de fechas (bloque =
horizonte) para que eventos del mismo día o superpuestos no cuenten como independientes.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timezone
from html import escape
import json
import math
from typing import Any, Iterable, Mapping, Sequence
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

from src.analysis.relative_strength import RS_BENCHMARK, fit_lines, rekey_by_close_sql, usd_symbol_for

ART_TZ = ZoneInfo("America/Argentina/Buenos_Aires")

PROTOCOL_VERSION = "buy-triggers-v1"
HISTORY_PERIOD = "2y"

SMA_SHORT, SMA_LONG, SLOPE_SESSIONS = 50, 200, 20
ATR_SESSIONS, RSI_SESSIONS = 14, 14
VOLUME_AVG_SESSIONS, VOLUME_MULTIPLE = 20, 1.5
BREAKOUT_LONG, BREAKOUT_SHORT = 55, 20
PULLBACK_WINDOW, PULLBACK_TOUCH = 5, 0.02
PULLBACK_RSI_MIN, PULLBACK_RSI_MAX = 35.0, 50.0
RS_LOOKBACK, RS_CROSS_LEVEL, RS_CROSS_SESSIONS, RS_MONTH_SESSIONS = 63, 50.0, 5, 21
RS_MIN_UNIVERSE = 20
COOLDOWN_SESSIONS = 10
ENTRY_LAG_SESSIONS = 1
HORIZONS = (5, 10, 20)
COST_ROUND_TRIP = 0.0075
BOOTSTRAP_SAMPLES = 2000
BOOTSTRAP_SEED = 7
MIN_EVENTS = 30
US_CLOSE_COMPLETE_ART = time(18, 15)   # la vela diaria de EE.UU. cierra 18:00 ART

PRICE_TRIGGERS = ("ruptura55", "ruptura20", "pullback", "rs_cruce")
DB_TRIGGERS = ("setup", "planner")
ALL_TRIGGERS = (*PRICE_TRIGGERS, *DB_TRIGGERS)
BASE = "base"

TRIGGER_LABELS = {
    "ruptura55": "Ruptura máx. 55",
    "ruptura20": "Ruptura máx. 20",
    "pullback": "Pullback a SMA50 en tendencia",
    "rs_cruce": "RS cruza 50 hacia arriba",
    "setup": "Setup TRIGGERED (Discovery Ledger)",
    "planner": "BUY del planner (actual)",
    BASE: "Base: cualquier papel, cualquier día",
}

PROTOCOL_PARAMETERS: dict[str, Any] = {
    "protocol_version": PROTOCOL_VERSION,
    "price_basis": "usd_underlying_yfinance_adjusted",
    "sma_short": SMA_SHORT, "sma_long": SMA_LONG, "slope_sessions": SLOPE_SESSIONS,
    "atr_sessions": ATR_SESSIONS, "rsi_sessions": RSI_SESSIONS,
    "volume_avg_sessions": VOLUME_AVG_SESSIONS, "volume_multiple": VOLUME_MULTIPLE,
    "breakout_windows": [BREAKOUT_LONG, BREAKOUT_SHORT],
    "pullback": {"window": PULLBACK_WINDOW, "touch": PULLBACK_TOUCH, "rsi_band": [PULLBACK_RSI_MIN, PULLBACK_RSI_MAX]},
    "rs": {"lookback": RS_LOOKBACK, "cross_level": RS_CROSS_LEVEL, "cross_sessions": RS_CROSS_SESSIONS,
           "month_sessions": RS_MONTH_SESSIONS, "min_universe": RS_MIN_UNIVERSE},
    "cooldown_sessions": COOLDOWN_SESSIONS,
    "entry_lag_sessions": ENTRY_LAG_SESSIONS,
    "horizons": list(HORIZONS),
    "cost_round_trip": COST_ROUND_TRIP,
    "bootstrap": {"samples": BOOTSTRAP_SAMPLES, "seed": BOOTSTRAP_SEED, "block": "horizon"},
    "affects_radar_ranking": False,
    "affects_analysis": False,
    "affects_execution": False,
}

DISCLAIMER = "Shadow: no cambia planes, scoring ni órdenes."


# --------------------------------------------------------------------------- datos


def fetch_ohlcv_yfinance(tickers: Iterable[str], period: str = HISTORY_PERIOD) -> dict[str, pd.DataFrame]:
    """OHLCV diario ajustado en USD (yfinance): {"Close","High","Low","Volume"}."""
    from src.analysis.stock_scans import fetch_ohlcv_yfinance as _fetch

    return _fetch(tickers, period)


def complete_sessions(frame: pd.DataFrame, *, now: datetime | None = None) -> pd.DataFrame:
    """Saca la última fila si es la rueda de hoy y la vela diaria de EE.UU. todavía no cerró.

    yfinance devuelve la vela en curso durante la rueda; medirla como cierre mezcla
    intradía con cierres y la "primera captura gana" la deja fija en el ledger.
    """
    if frame is None or frame.empty:
        return frame
    now_art = (now or datetime.now(timezone.utc)).astimezone(ART_TZ)
    last = pd.Timestamp(frame.index[-1]).date()
    if last >= now_art.date() and now_art.time() < US_CLOSE_COMPLETE_ART:
        return frame.iloc[:-1]
    return frame


def align_panel(ohlcv: Mapping[str, pd.DataFrame], *, benchmark: str = RS_BENCHMARK,
                now: datetime | None = None) -> dict[str, pd.DataFrame]:
    """Alinea Close/High/Low/Volume al calendario de SPY y descarta la rueda incompleta."""
    closes = ohlcv["Close"].copy()
    closes.columns = [str(c).upper() for c in closes.columns]
    if benchmark not in closes.columns or closes[benchmark].dropna().empty:
        raise ValueError("sin precios de SPY")
    index = complete_sessions(closes[[benchmark]].dropna(), now=now).index
    out: dict[str, pd.DataFrame] = {}
    for field in ("Close", "High", "Low", "Volume"):
        if field not in ohlcv:
            continue
        f = ohlcv[field].copy()
        f.columns = [str(c).upper() for c in f.columns]
        out[field] = f.reindex(index).sort_index()
    return out


# --------------------------------------------------------------------------- indicadores


def _rsi_frame(close: pd.DataFrame, n: int = RSI_SESSIONS) -> pd.DataFrame:
    delta = close.diff()
    gain = delta.clip(lower=0).ewm(alpha=1 / n, adjust=False, min_periods=n).mean()
    loss = (-delta.clip(upper=0)).ewm(alpha=1 / n, adjust=False, min_periods=n).mean()
    rs = gain / loss
    rsi = 100.0 - 100.0 / (1.0 + rs)
    rsi = rsi.where(loss != 0, np.where(gain > 0, 100.0, 50.0))
    return rsi.where(gain.notna() & loss.notna())


def rs_percentile_frame(close: pd.DataFrame, *, benchmark: str = RS_BENCHMARK,
                        lookback: int = RS_LOOKBACK, min_universe: int = RS_MIN_UNIVERSE) -> pd.DataFrame:
    """Percentil 0–100 del exceso simple vs SPY en `lookback` ruedas, por fecha (como /rs)."""
    bench = close[benchmark]
    syms = [c for c in close.columns if c != benchmark]
    excess = (close[syms] / close[syms].shift(lookback) - 1).sub(bench / bench.shift(lookback) - 1, axis=0)
    n = excess.notna().sum(axis=1)
    ranks = excess.rank(axis=1, method="average")
    pct = (ranks - 1).div((n - 1).where(n > 1), axis=0) * 100.0
    pct[(n < min_universe).to_numpy()] = np.nan
    return pct


@dataclass(frozen=True)
class Indicators:
    close: pd.DataFrame
    high: pd.DataFrame
    low: pd.DataFrame
    sma50: pd.DataFrame
    sma200: pd.DataFrame
    slope200: pd.DataFrame
    atr14: pd.DataFrame
    rsi14: pd.DataFrame
    vol_ratio: pd.DataFrame
    max_long: pd.DataFrame
    max_short: pd.DataFrame
    low_min: pd.DataFrame
    rsi_min: pd.DataFrame
    rs: pd.DataFrame


def compute_indicators(panel: Mapping[str, pd.DataFrame], *, benchmark: str = RS_BENCHMARK) -> Indicators:
    close = panel["Close"]
    syms = [c for c in close.columns if c != benchmark]
    c = close[syms]
    h = panel["High"][syms] if "High" in panel else c
    lo = panel["Low"][syms] if "Low" in panel else c
    sma50 = c.rolling(SMA_SHORT, min_periods=SMA_SHORT).mean()
    sma200 = c.rolling(SMA_LONG, min_periods=SMA_LONG).mean()
    slope = sma200 / sma200.shift(SLOPE_SESSIONS) - 1
    pc = c.shift(1)
    tr = pd.concat([(h - lo), (h - pc).abs(), (lo - pc).abs()]).groupby(level=0).max()
    tr = tr.reindex(c.index)
    atr = tr.rolling(ATR_SESSIONS, min_periods=ATR_SESSIONS).mean()
    if "Volume" in panel:
        v = panel["Volume"][syms]
        avg = v.shift(1).rolling(VOLUME_AVG_SESSIONS, min_periods=VOLUME_AVG_SESSIONS).mean()
        vol_ratio = (v / avg).where(avg > 0)
    else:
        vol_ratio = pd.DataFrame(np.nan, index=c.index, columns=syms)
    rsi = _rsi_frame(c)
    return Indicators(
        close=c, high=h, low=lo, sma50=sma50, sma200=sma200, slope200=slope, atr14=atr, rsi14=rsi,
        vol_ratio=vol_ratio,
        max_long=c.shift(1).rolling(BREAKOUT_LONG, min_periods=BREAKOUT_LONG).max(),
        max_short=c.shift(1).rolling(BREAKOUT_SHORT, min_periods=BREAKOUT_SHORT).max(),
        low_min=lo.shift(1).rolling(PULLBACK_WINDOW, min_periods=PULLBACK_WINDOW).min(),
        rsi_min=rsi.shift(1).rolling(PULLBACK_WINDOW, min_periods=PULLBACK_WINDOW).min(),
        rs=rs_percentile_frame(close, benchmark=benchmark),
    )


def price_trigger_masks(ind: Indicators) -> dict[str, pd.DataFrame]:
    """Máscaras crudas (sin cooldown) de los disparadores de precio. NaN → False."""
    c = ind.close
    vol_ok = ind.vol_ratio > VOLUME_MULTIPLE
    trend_ok = c > ind.sma50
    brk_long = (c > ind.max_long) & vol_ok & trend_ok
    brk_short = (c > ind.max_short) & ~(c > ind.max_long) & vol_ok & trend_ok
    uptrend = (ind.sma50 > ind.sma200) & (ind.slope200 > 0)
    touched = ind.low_min <= ind.sma50 * (1 + PULLBACK_TOUCH)
    rsi_reset = (ind.rsi_min >= PULLBACK_RSI_MIN) & (ind.rsi_min <= PULLBACK_RSI_MAX)
    bounce = trend_ok & (c > c.shift(1))
    pullback = uptrend & touched & rsi_reset & bounce
    rs = ind.rs
    rs_cross = (rs >= RS_CROSS_LEVEL) & (rs.shift(RS_CROSS_SESSIONS) < RS_CROSS_LEVEL) & ((rs - rs.shift(RS_MONTH_SESSIONS)) > 0)
    return {
        "ruptura55": brk_long.fillna(False).astype(bool),
        "ruptura20": brk_short.fillna(False).astype(bool),
        "pullback": pullback.fillna(False).astype(bool),
        "rs_cruce": rs_cross.fillna(False).astype(bool),
    }


def apply_cooldown(mask: pd.DataFrame, sessions: int = COOLDOWN_SESSIONS) -> pd.DataFrame:
    """Deja un evento por papel cada `sessions` ruedas: el primero gana."""
    out = pd.DataFrame(False, index=mask.index, columns=mask.columns)
    arr = mask.to_numpy(dtype=bool)
    res = np.zeros_like(arr)
    for j in range(arr.shape[1]):
        last = -10**9
        for i in np.flatnonzero(arr[:, j]):
            if i - last > sessions:
                res[i, j] = True
                last = i
    out.loc[:, :] = res
    return out


def events_to_mask(events: Iterable[tuple[date, str]], index: pd.DatetimeIndex, columns: Sequence[str]) -> pd.DataFrame:
    """(fecha, símbolo USD) → máscara; una fecha sin rueda de EE.UU. va a la rueda siguiente."""
    mask = pd.DataFrame(False, index=index, columns=list(columns))
    if len(index) == 0:
        return mask
    pos_index = pd.DatetimeIndex(index)
    for d, sym in events:
        if sym not in mask.columns or d is None:
            continue
        pos = pos_index.searchsorted(pd.Timestamp(d))
        if pos < len(pos_index):
            mask.iat[pos, mask.columns.get_loc(sym)] = True
    return mask


# --------------------------------------------------------------------------- medición


def forward_excess(close: pd.DataFrame, *, benchmark: str = RS_BENCHMARK, horizon: int,
                   lag: int = ENTRY_LAG_SESSIONS) -> pd.DataFrame:
    """Exceso simple vs SPY entre el cierre t+lag y t+lag+horizon (fila = fecha del evento)."""
    bench = close[benchmark]
    syms = [c for c in close.columns if c != benchmark]
    c = close[syms]
    r = c.shift(-(lag + horizon)) / c.shift(-lag) - 1
    rb = bench.shift(-(lag + horizon)) / bench.shift(-lag) - 1
    return r.sub(rb, axis=0)


@dataclass(frozen=True)
class StudyCell:
    trigger: str
    horizon: int
    n_events: int
    n_dates: int
    mean_net: float | None
    median_net: float | None
    win_rate: float | None
    edge: float | None            # mean_net − mean_net de la base, mismas fechas posibles
    edge_ci: tuple[float, float] | None
    mean_ci: tuple[float, float] | None


def _row_sums(mask: pd.DataFrame, values: pd.DataFrame) -> tuple[np.ndarray, np.ndarray]:
    m = mask.reindex_like(values).fillna(False).to_numpy(dtype=bool) & values.notna().to_numpy()
    v = np.where(m, values.to_numpy(dtype=float), 0.0)
    return v.sum(axis=1), m.sum(axis=1).astype(float)


def _block_bootstrap(sums: np.ndarray, counts: np.ndarray, base_sums: np.ndarray, base_counts: np.ndarray,
                     *, block: int, samples: int, seed: int) -> tuple[np.ndarray, np.ndarray]:
    """Bootstrap circular por bloques de fechas. Devuelve (medias, edges) por muestra."""
    t = len(sums)
    block = max(1, min(block, t))
    k = int(math.ceil(t / block))
    ext = lambda a: np.concatenate([a, a[:block]])  # noqa: E731
    cs, cc = np.concatenate([[0.0], np.cumsum(ext(sums))]), np.concatenate([[0.0], np.cumsum(ext(counts))])
    bs, bc = np.concatenate([[0.0], np.cumsum(ext(base_sums))]), np.concatenate([[0.0], np.cumsum(ext(base_counts))])
    rng = np.random.default_rng(seed)
    starts = rng.integers(0, t, size=(samples, k))
    s = (cs[starts + block] - cs[starts]).sum(axis=1)
    c = (cc[starts + block] - cc[starts]).sum(axis=1)
    b_s = (bs[starts + block] - bs[starts]).sum(axis=1)
    b_c = (bc[starts + block] - bc[starts]).sum(axis=1)
    with np.errstate(invalid="ignore", divide="ignore"):
        means = np.where(c > 0, s / c, np.nan)
        base = np.where(b_c > 0, b_s / b_c, np.nan)
    return means, means - base


def study_cell(trigger: str, mask: pd.DataFrame, net: pd.DataFrame, base_mask: pd.DataFrame, *,
               horizon: int, samples: int = BOOTSTRAP_SAMPLES, seed: int = BOOTSTRAP_SEED) -> StudyCell:
    m = mask.reindex_like(net).fillna(False).astype(bool) & base_mask.reindex_like(net).fillna(False).astype(bool)
    vals = net.where(m).stack()
    n = int(vals.size)
    if n == 0:
        return StudyCell(trigger, horizon, 0, 0, None, None, None, None, None, None)
    sums, counts = _row_sums(m, net)
    b_sums, b_counts = _row_sums(base_mask, net)
    mean = float(vals.mean())
    base_mean = float(b_sums.sum() / b_counts.sum()) if b_counts.sum() else float("nan")
    means, edges = _block_bootstrap(sums, counts, b_sums, b_counts, block=horizon, samples=samples, seed=seed)
    ci = lambda a: (float(np.nanpercentile(a, 2.5)), float(np.nanpercentile(a, 97.5))) if np.isfinite(a).any() else None  # noqa: E731
    return StudyCell(
        trigger=trigger, horizon=horizon, n_events=n,
        n_dates=int((counts > 0).sum()),
        mean_net=mean, median_net=float(vals.median()), win_rate=float((vals > 0).mean()),
        edge=mean - base_mean if math.isfinite(base_mean) else None,
        edge_ci=ci(edges), mean_ci=ci(means),
    )


@dataclass(frozen=True)
class StudyResult:
    start: date | None
    end: date | None
    universe_count: int
    cells: dict[tuple[str, int], StudyCell]
    common_start: date | None
    common_cells: dict[tuple[str, int], StudyCell]
    db_history: dict[str, date | None]


def run_study(panel: Mapping[str, pd.DataFrame], *, db_events: Mapping[str, Iterable[tuple[date, str]]] | None = None,
              benchmark: str = RS_BENCHMARK, horizons: Sequence[int] = HORIZONS, cost: float = COST_ROUND_TRIP,
              samples: int = BOOTSTRAP_SAMPLES) -> StudyResult:
    ind = compute_indicators(panel, benchmark=benchmark)
    masks = {k: apply_cooldown(v) for k, v in price_trigger_masks(ind).items()}
    db_events = db_events or {}
    first_db: dict[str, date | None] = {}
    for name in DB_TRIGGERS:
        evs = [(d, s) for d, s in db_events.get(name, ()) if d is not None]
        first_db[name] = min((d for d, _ in evs), default=None)
        masks[name] = apply_cooldown(events_to_mask(evs, ind.close.index, ind.close.columns))
    base = ind.close.notna() & ind.slope200.notna()
    cells: dict[tuple[str, int], StudyCell] = {}
    common: dict[tuple[str, int], StudyCell] = {}
    common_start = first_db.get("planner")
    for h in horizons:
        net = forward_excess(panel["Close"], benchmark=benchmark, horizon=h) - cost
        for name in (*ALL_TRIGGERS, BASE):
            mk = base if name == BASE else masks[name]
            cells[(name, h)] = study_cell(name, mk, net, base, horizon=h, samples=samples)
            if common_start is not None:
                after = pd.Series(ind.close.index >= pd.Timestamp(common_start), index=ind.close.index)
                base_c = base & after.values[:, None]
                mk_c = (base_c if name == BASE else mk & after.values[:, None])
                common[(name, h)] = study_cell(name, mk_c, net, base_c, horizon=h, samples=samples)
    valid = base.any(axis=1)
    idx = ind.close.index[valid.values]
    return StudyResult(
        start=idx[0].date() if len(idx) else None,
        end=idx[-1].date() if len(idx) else None,
        universe_count=int(ind.close.notna().any().sum()),
        cells=cells, common_start=common_start, common_cells=common, db_history=first_db,
    )


# --------------------------------------------------------------------------- último cierre


@dataclass(frozen=True)
class TriggerHit:
    trigger: str
    symbol: str
    close: float
    detail: str
    level: float | None          # nivel que el evento superó o tocó
    invalidation: float | None
    ext_atr: float | None
    rsi14: float | None
    vol_ratio: float | None
    rs: float | None
    sort_key: float


def _f(frame: pd.DataFrame, sym: str, pos: int = -1) -> float | None:
    try:
        v = frame[sym].iloc[pos]
    except (KeyError, IndexError):
        return None
    return None if pd.isna(v) else float(v)


def _pct(v: float | None) -> str:
    return "s/d" if v is None else f"{v * 100:+.1f}%".replace(".", ",")


def _x(v: float | None) -> str:
    return "s/d" if v is None else f"{v:.1f}×".replace(".", ",")


def latest_hits(panel: Mapping[str, pd.DataFrame], *, benchmark: str = RS_BENCHMARK) -> tuple[date | None, list[TriggerHit]]:
    """Eventos nuevos (respetando cooldown) del último cierre completo."""
    ind = compute_indicators(panel, benchmark=benchmark)
    if ind.close.empty:
        return None, []
    as_of = pd.Timestamp(ind.close.index[-1]).date()
    hits: list[TriggerHit] = []
    for name, raw in price_trigger_masks(ind).items():
        last = apply_cooldown(raw).iloc[-1]
        for sym in last.index[last.values]:
            c = _f(ind.close, sym)
            sma50, atr = _f(ind.sma50, sym), _f(ind.atr14, sym)
            ext = (c - sma50) / atr if c is not None and sma50 is not None and atr else None
            vr, rsi, rs = _f(ind.vol_ratio, sym), _f(ind.rsi14, sym), _f(ind.rs, sym)
            if name in ("ruptura55", "ruptura20"):
                level = _f(ind.max_long if name == "ruptura55" else ind.max_short, sym)
                detail = f"{_pct(c / level - 1 if c and level else None)} sobre máx. {BREAKOUT_LONG if name == 'ruptura55' else BREAKOUT_SHORT} · vol {_x(vr)}"
                inval, key = level, vr or 0.0
            elif name == "pullback":
                level = _f(ind.low_min, sym)
                prev = _f(ind.close, sym, -2)
                detail = (f"mín. 5r a {_pct(level / sma50 - 1 if level and sma50 else None)} de la SMA50 · "
                          f"RSI mín. {_f(ind.rsi_min, sym) or 0:.0f} · rebote {_pct(c / prev - 1 if c and prev else None)}")
                inval, key = level, -(abs(ext) if ext is not None else 99.0)
            else:
                prev = _f(ind.rs, sym, -1 - RS_CROSS_SESSIONS)
                month = _f(ind.rs, sym, -1 - RS_MONTH_SESSIONS)
                detail = f"RS {prev or 0:.0f} → {rs or 0:.0f} en 5r · vs 21r {rs - month:+.0f}" if rs is not None and month is not None else "RS s/d"
                level, inval, key = rs, sma50, (rs - (prev or 0)) if rs is not None else 0.0
            hits.append(TriggerHit(name, sym, c or 0.0, detail, level, inval, ext, rsi, vr, rs, key))
    hits.sort(key=lambda h: (ALL_TRIGGERS.index(h.trigger), -h.sort_key, h.symbol))
    return as_of, hits


# --------------------------------------------------------------------------- DB


async def load_planner_buys(pool: Any, *, owner_chat_id: int | None) -> list[dict[str, Any]]:
    """BUY del planner con estado aprobado/ejecutado (sin radar, sin manual, sin debug)."""
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT ticker, decision_date, decided_at, final_score
            FROM decision_log
            WHERE decision = 'BUY'
              AND status IN ('APPROVED', 'EXECUTED')
              AND COALESCE(metric_scope, 'planner_audit') IN ('primary', 'planner_audit')
              AND COALESCE(source, '') <> 'radar'
              AND ($1::bigint IS NULL OR owner_chat_id = $1)
            ORDER BY decided_at
            """,
            owner_chat_id,
        )
    return [dict(r) for r in rows]


async def load_last_plan_buys(pool: Any, *, owner_chat_id: int | None) -> tuple[datetime | None, list[dict[str, Any]]]:
    """BUY del último análisis formal (misma corrida: run_id, o el mismo minuto si no hay)."""
    async with pool.acquire() as conn:
        last = await conn.fetchrow(
            """
            SELECT COALESCE(run_id::text, to_char(date_trunc('minute', decided_at), 'YYYY-MM-DD HH24:MI')) AS run_key,
                   MAX(decided_at) AS ts
            FROM decision_log
            WHERE COALESCE(metric_scope, 'planner_audit') IN ('primary', 'planner_audit')
              AND COALESCE(source, '') <> 'radar'
              AND COALESCE(status, '') <> 'EXECUTED_MANUAL'
              AND ($1::bigint IS NULL OR owner_chat_id = $1)
            GROUP BY 1
            ORDER BY ts DESC
            LIMIT 1
            """,
            owner_chat_id,
        )
        if not last:
            return None, []
        rows = await conn.fetch(
            """
            SELECT ticker, final_score, status, decided_at
            FROM decision_log
            WHERE COALESCE(run_id::text, to_char(date_trunc('minute', decided_at), 'YYYY-MM-DD HH24:MI')) = $1
              AND decision = 'BUY' AND status IN ('APPROVED', 'EXECUTED')
              AND ($2::bigint IS NULL OR owner_chat_id = $2)
            ORDER BY final_score DESC
            """,
            last["run_key"], owner_chat_id,
        )
    return last["ts"], [dict(r) for r in rows]


async def load_setup_events(pool: Any, *, owner_chat_id: int | None) -> list[dict[str, Any]]:
    async with pool.acquire() as conn:
        exists = await conn.fetchval("SELECT to_regclass('public.radar_setup_events') IS NOT NULL")
        if not exists:
            return []
        rows = await conn.fetch(
            """
            SELECT DISTINCT s.ticker, s.asset_type, e.event_session, e.trigger_price, e.invalidation_price
            FROM radar_setup_events e
            JOIN radar_discovery_snapshots s ON s.id = e.snapshot_id
            JOIN radar_discovery_runs r ON r.run_id = s.run_id
            WHERE e.event_status LIKE 'TRIGGERED%'
              AND e.event_session IS NOT NULL
              AND ($1::bigint IS NULL OR r.owner_chat_id = $1)
            ORDER BY e.event_session
            """,
            owner_chat_id,
        )
    return [dict(r) for r in rows]


def symbol_resolver(assets: Sequence[Mapping[str, Any]]):
    """ticker local → símbolo USD usando el tipo del universo; sin tipo, prueba como CEDEAR."""
    types = {str(a.get("ticker") or "").upper(): a.get("asset_type") for a in assets}

    def resolve(ticker: str, asset_type: str | None = None) -> str | None:
        t = str(ticker or "").upper().strip()
        sym, _ = usd_symbol_for(t, asset_type or types.get(t))
        if sym is None and not (asset_type or types.get(t)):
            sym, _ = usd_symbol_for(t, "CEDEAR")
        return sym

    return resolve


SHADOW_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS buy_trigger_shadow_events (
    id BIGSERIAL PRIMARY KEY,
    owner_chat_id BIGINT NOT NULL DEFAULT 0,
    captured_at TIMESTAMPTZ NOT NULL,
    as_of_session DATE NOT NULL,
    protocol_version TEXT NOT NULL,
    trigger TEXT NOT NULL,
    usd_symbol TEXT NOT NULL,
    local_tickers TEXT[] NOT NULL DEFAULT '{}',
    in_portfolio BOOLEAN NOT NULL DEFAULT FALSE,
    planner_buy BOOLEAN NOT NULL DEFAULT FALSE,
    close_usd FLOAT,
    level FLOAT,
    invalidation FLOAT,
    ext_atr FLOAT,
    rsi14 FLOAT,
    vol_ratio FLOAT,
    rs FLOAT,
    parameters JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_buy_trigger_shadow_events_session
    ON buy_trigger_shadow_events(owner_chat_id, as_of_session DESC);
""" + rekey_by_close_sql(
    "buy_trigger_shadow_events",
    "owner_chat_id, as_of_session, protocol_version, trigger, usd_symbol",
    "uq_buy_trigger_shadow_events_close",
)


class BuyTriggerShadowStore:
    """Tabla aditiva: un evento por papel, disparador y cierre; la primera captura gana."""

    def __init__(self, pool: Any):
        self.pool = pool

    async def save(self, *, owner_chat_id: int | None, captured_at: datetime, as_of: date | None,
                   hits: Sequence[TriggerHit], names: Mapping[str, Sequence[str]],
                   portfolio_symbols: set[str], planner_symbols: set[str]) -> int:
        if as_of is None or not hits:
            return 0
        async with self.pool.acquire() as conn:
            await conn.execute(SHADOW_SCHEMA_SQL)
            inserted = 0
            params = json.dumps(PROTOCOL_PARAMETERS)
            captured = captured_at if captured_at.tzinfo else captured_at.replace(tzinfo=timezone.utc)
            async with conn.transaction():
                for h in hits:
                    result = await conn.execute(
                        """
                        INSERT INTO buy_trigger_shadow_events (
                            owner_chat_id, captured_at, as_of_session, protocol_version, trigger, usd_symbol,
                            local_tickers, in_portfolio, planner_buy, close_usd, level, invalidation,
                            ext_atr, rsi14, vol_ratio, rs, parameters
                        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17::jsonb)
                        ON CONFLICT (owner_chat_id, as_of_session, protocol_version, trigger, usd_symbol) DO NOTHING
                        """,
                        int(owner_chat_id or 0), captured, as_of, PROTOCOL_VERSION, h.trigger, h.symbol,
                        list(names.get(h.symbol, [])), h.symbol in portfolio_symbols, h.symbol in planner_symbols,
                        h.close, h.level, h.invalidation, h.ext_atr, h.rsi14, h.vol_ratio, h.rs, params,
                    )
                    inserted += int(str(result).endswith(" 1"))
        return inserted


# --------------------------------------------------------------------------- Telegram


def _name(symbol: str, names: Mapping[str, Sequence[str]]) -> str:
    local = (names.get(symbol) or [symbol])[0]
    return f"<b>{escape(local)}</b>" + (f" [{escape(symbol)}]" if local != symbol else "")


def _num(v: float | None) -> str:
    """1234.5 → 1.234,50 (formato local)."""
    if v is None:
        return "s/d"
    return f"{v:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")


def _dec(v: float | None, nd: int = 1) -> str:
    if v is None:
        return "s/d"
    v = round(v, nd) + 0.0          # evita "-0,0"
    return f"{v:+.{nd}f}".replace(".", ",")


MAX_PER_TRIGGER = 6


def render_today(*, as_of: date | None, hits: Sequence[TriggerHit], setups: Sequence[Mapping[str, Any]],
                 planner_ts: datetime | None, planner_buys: Sequence[Mapping[str, Any]],
                 names: Mapping[str, Sequence[str]], portfolio_symbols: set[str],
                 resolve, earnings: Mapping[str, date], universe_count: int, saved: int | None) -> str:
    when = as_of.strftime("%d/%m/%Y") if as_of else "s/d"
    lines = [
        "🧪 <b>Compras por evento · shadow</b>",
        f"Cierre {when} · USD sobre el subyacente · universo n={universe_count}",
        "Evento = cambio de estado (no nivel de score). Cooldown 10 ruedas por papel.",
    ]
    hit_syms = {h.symbol for h in hits} | {s for s in (resolve(r["ticker"], r.get("asset_type")) for r in setups) if s}
    planner_syms = {s for s in (resolve(r["ticker"]) for r in planner_buys) if s}

    def tags(sym: str) -> str:
        t = []
        if sym in portfolio_symbols:
            t.append("💼")
        if sym in planner_syms:
            t.append("🧭")
        local = names.get(sym) or [sym]
        if any(x in earnings for x in (*local, sym)):
            t.append("⚠️ balance ≤5r")
        return (" " + " ".join(t)) if t else ""

    for trig in PRICE_TRIGGERS:
        group = [h for h in hits if h.trigger == trig]
        lines.append("")
        lines.append(f"<b>{escape(TRIGGER_LABELS[trig])}</b> ({len(group)})")
        if not group:
            lines.append("• Ninguno.")
        for h in group[:MAX_PER_TRIGGER]:
            inval = f" · invalida &lt; {_num(h.invalidation)}" if h.invalidation and h.trigger != "rs_cruce" else (
                f" · invalida &lt; SMA50 {_num(h.invalidation)}" if h.invalidation else "")
            lines.append(f"• {_name(h.symbol, names)}: {escape(h.detail)} · ext {_dec(h.ext_atr)} ATR{inval}{tags(h.symbol)}")
        if len(group) > MAX_PER_TRIGGER:
            lines.append(f"  … y {len(group) - MAX_PER_TRIGGER} más")
    lines.append("")
    lines.append(f"<b>{escape(TRIGGER_LABELS['setup'])}</b> ({len(setups)})")
    if not setups:
        lines.append("• Ninguno en el último cierre.")
    for r in list(setups)[:MAX_PER_TRIGGER]:
        sym = resolve(r["ticker"], r.get("asset_type")) or r["ticker"]
        trig = f"trigger {_num(r.get('trigger_price'))} · invalida {_num(r.get('invalidation_price'))}"
        lines.append(f"• <b>{escape(str(r['ticker']))}</b>: {trig} (precio local){tags(sym)}")

    lines.append("")
    stamp = planner_ts.astimezone(ART_TZ).strftime("%d/%m %H:%M") if planner_ts else "s/d"
    lines.append(f"<b>BUY del planner</b> (último análisis {stamp})")
    if not planner_buys:
        lines.append("• Ninguno.")
    for r in planner_buys:
        sym = resolve(r["ticker"])
        trig = sorted({h.trigger for h in hits if h.symbol == sym}, key=ALL_TRIGGERS.index)
        evs = [TRIGGER_LABELS[t] for t in trig]
        why = ("coincide con: " + ", ".join(evs)) if evs else "sin evento: compra por nivel de score"
        lines.append(f"• <b>{escape(str(r['ticker']))}</b> score {_dec(r.get('final_score'), 3)} · {escape(why)}")

    lines.append("")
    lines.append("💼 en cartera · 🧭 también BUY del planner. Precios e invalidación en USD.")
    if saved is not None:
        lines.append(f"Ledger: {saved} evento(s) nuevo(s) guardado(s).")
    lines.append(f"{DISCLAIMER} Medición: <code>/ashadow estudio</code>.")
    return fit_lines(lines)


def _cell_line(cell: StudyCell | None) -> str:
    if cell is None or cell.n_events == 0:
        return "sin eventos"
    flag = ""
    if cell.n_events < MIN_EVENTS:
        flag = " · n&lt;30"
    elif cell.edge_ci and cell.edge_ci[0] > 0:
        flag = " ✅"
    elif cell.edge_ci and cell.edge_ci[1] < 0:
        flag = " ❌"
    ci = f" [{_dec(cell.edge_ci[0] * 100)}; {_dec(cell.edge_ci[1] * 100)}]" if cell.edge_ci else ""
    edge = f" · vs base {_dec(cell.edge * 100 if cell.edge is not None else None)} pp{ci}" if cell.trigger != BASE else ""
    return f"neto {_pct(cell.mean_net)} · gana {cell.win_rate * 100:.0f}%{edge}{flag}"


def render_study(result: StudyResult, *, horizons: Sequence[int] = HORIZONS) -> str:
    s = result.start.strftime("%d/%m/%Y") if result.start else "s/d"
    e = result.end.strftime("%d/%m/%Y") if result.end else "s/d"
    lines = [
        "🧪 <b>Estudio de disparadores de compra · shadow</b>",
        f"{s} → {e} · universo n={result.universe_count} · USD sobre el subyacente",
        f"Entrada: cierre de la rueda siguiente · exceso vs SPY neto de {COST_ROUND_TRIP * 100:.2f}% ida y vuelta".replace(".", ","),
        "IC95 por bloques de fechas. ✅ le gana a la base con IC &gt; 0 · ❌ pierde con IC &lt; 0.",
    ]
    for trig in (*ALL_TRIGGERS, BASE):
        first = result.cells.get((trig, horizons[0]))
        n = first.n_events if first else 0
        nd = first.n_dates if first else 0
        lines.append("")
        lines.append(f"<b>{escape(TRIGGER_LABELS[trig])}</b> · n={n} / {nd} fechas")
        if trig in DB_TRIGGERS and result.db_history.get(trig):
            lines.append(f"  historia desde {result.db_history[trig].strftime('%d/%m/%Y')}")
        for h in horizons:
            lines.append(f"  {h}r: {_cell_line(result.cells.get((trig, h)))}")
    if result.common_start and result.common_cells:
        h = horizons[-1]
        lines.append("")
        lines.append(f"<b>Misma ventana que el planner</b> (desde {result.common_start.strftime('%d/%m/%Y')}, {h}r)")
        for trig in (*ALL_TRIGGERS, BASE):
            c = result.common_cells.get((trig, h))
            lines.append(f"• {escape(TRIGGER_LABELS[trig].split(' (')[0])}: n={c.n_events if c else 0} · {_cell_line(c)}")
    lines.append("")
    lines.append("Universo = radar actual: tiene sesgo de supervivencia; comparar disparadores entre sí, no los niveles.")
    lines.append("Son muchas celdas: por azar ~1 de cada 20 marca ✅ o ❌. Vale lo que se repite en 10r y 20r.")
    lines.append(f"{DISCLAIMER} Protocolo {PROTOCOL_VERSION}.")
    return fit_lines(lines)


# --------------------------------------------------------------------------- backtest (buy_gate=EVENTO)

BACKTEST_EVENT_MAX_AGE = 3          # un BUY pasa si el papel tuvo evento en alguna de las 3 ruedas completas previas
USD_OHLCV_FILE = "usd_ohlcv.json"
CAPTURE_WARMUP_DAYS = 420           # SMA200 + pendiente 20 + RS 63 + cooldown, en días corridos


def fetch_ohlcv_range(tickers: Iterable[str], start: date, end: date) -> dict[str, pd.DataFrame]:
    """OHLCV diario ajustado en USD entre `start` y `end` (exclusivo), yfinance."""
    import yfinance as yf

    tickers = sorted(set(tickers))
    data = yf.download(tickers, start=start.isoformat(), end=end.isoformat(), interval="1d",
                       auto_adjust=True, progress=False, threads=True)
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


def serialize_panel(ohlcv: Mapping[str, pd.DataFrame], symbol_map: Mapping[str, str]) -> dict[str, Any]:
    fields = {}
    for field, frame in ohlcv.items():
        f = frame.astype(float)
        fields[field] = {
            "index": [pd.Timestamp(i).date().isoformat() for i in f.index],
            "columns": [str(c) for c in f.columns],
            "data": [[None if not math.isfinite(x) else float(x) for x in row] for row in f.to_numpy()],
        }
    return {"protocol_version": PROTOCOL_VERSION, "price_basis": PROTOCOL_PARAMETERS["price_basis"],
            "symbols": dict(symbol_map), "fields": fields}


def deserialize_panel(payload: Mapping[str, Any]) -> tuple[dict[str, pd.DataFrame], dict[str, str]]:
    frames = {}
    for field, raw in (payload.get("fields") or {}).items():
        frames[field] = pd.DataFrame(raw["data"], index=pd.to_datetime(raw["index"]), columns=raw["columns"], dtype=float)
    return frames, {str(k).upper(): str(v).upper() for k, v in (payload.get("symbols") or {}).items()}


def capture_usd_ohlcv(spec: Mapping[str, Any], dest, *, fetch=fetch_ohlcv_range) -> int:
    """Captura (con red) el OHLCV USD del universo del backtest para buy_gate=EVENTO.

    Universo = tickers de la captura (intraday_points y daily_candles) con su tipo. El replay
    corre aislado y sin red: lee este archivo y usa solo ruedas anteriores a cada corte.
    """
    from datetime import timedelta
    from pathlib import Path

    dest = Path(dest)
    capture = json.loads((dest / "research_data_capture.json").read_text())
    rows = {x["name"]: x["rows"] for x in capture.get("observations", [])}
    types: dict[str, str | None] = {}
    for name in ("daily_candles", "intraday_points"):
        for r in rows.get(name, []):
            t = str(r.get("ticker") or "").upper()
            if t and (t not in types or not types[t]):
                types[t] = r.get("asset_type")
    wanted = set(spec.get("tickers") or []) or set(types)
    symbol_map = {}
    for t in sorted(wanted):
        sym, _ = usd_symbol_for(t, types.get(t) or "CEDEAR")
        if sym:
            symbol_map[t] = sym
    start = date.fromisoformat(spec["start"]) - timedelta(days=CAPTURE_WARMUP_DAYS)
    end = datetime.fromisoformat(spec["asof"]).date() + timedelta(days=1)
    ohlcv = fetch(set(symbol_map.values()) | {RS_BENCHMARK}, start, end)
    close = ohlcv.get("Close")
    if close is None or RS_BENCHMARK not in close.columns or close[RS_BENCHMARK].dropna().empty:
        raise ValueError("USD_UNAVAILABLE: no se recuperaron precios USD de SPY para buy_gate=EVENTO.")
    (dest / USD_OHLCV_FILE).write_text(json.dumps(serialize_panel(ohlcv, symbol_map)), encoding="utf8")
    return int(close.notna().any().sum())


class EventCalendar:
    """Eventos de precio (con cooldown) por rueda; consulta point-in-time por fecha de corte."""

    def __init__(self, panel: Mapping[str, pd.DataFrame], symbol_map: Mapping[str, str] | None = None, *,
                 max_age: int = BACKTEST_EVENT_MAX_AGE, benchmark: str = RS_BENCHMARK):
        ind = compute_indicators(panel, benchmark=benchmark)
        masks = {k: apply_cooldown(v) for k, v in price_trigger_masks(ind).items()}
        self.index = pd.DatetimeIndex(ind.close.index)
        self.max_age = max_age
        self.symbol_map = {str(k).upper(): str(v).upper() for k, v in (symbol_map or {}).items()}
        self._by_row: list[dict[str, list[str]]] = []
        arrays = {k: v.to_numpy(dtype=bool) for k, v in masks.items()}
        cols = list(ind.close.columns)
        for i in range(len(self.index)):
            row: dict[str, list[str]] = {}
            for name, arr in arrays.items():
                for j in np.flatnonzero(arr[i]):
                    row.setdefault(cols[j], []).append(name)
            self._by_row.append(row)

    def symbol(self, ticker: str) -> str | None:
        t = str(ticker or "").upper().strip()
        if t in self.symbol_map:
            return self.symbol_map[t]
        sym, _ = usd_symbol_for(t, "CEDEAR")
        return sym

    def events_before(self, day: date) -> dict[str, list[str]]:
        """{símbolo USD: disparadores} de las `max_age` ruedas completas anteriores a `day`."""
        end = int(self.index.searchsorted(pd.Timestamp(day)))   # filas con fecha < day
        out: dict[str, list[str]] = {}
        for i in range(max(0, end - self.max_age), end):
            for sym, names in self._by_row[i].items():
                bucket = out.setdefault(sym, [])
                bucket.extend(n for n in names if n not in bucket)
        return out

    def triggers_for(self, ticker: str, day: date) -> list[str]:
        sym = self.symbol(ticker)
        return self.events_before(day).get(sym, []) if sym else []

    @classmethod
    def from_file(cls, path) -> "EventCalendar":
        from pathlib import Path

        payload = json.loads(Path(path).read_text())
        panel, symbols = deserialize_panel(payload)
        return cls(panel, symbols)
