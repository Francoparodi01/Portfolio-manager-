"""Amplitud del universo del radar y semáforo, en USD sobre el subyacente.

Solo lectura y auditoría: no genera órdenes, no escribe en decision_log y no
alimenta scoring, umbrales, planes, gate ni el Radar operativo.

Métricas (deterministas, por símbolo USD único, sin el benchmark):
- % sobre la SMA50 (requiere ≥ 50 cierres).
- % sobre la EMA200 (requiere ≥ 200 cierres).
- Cantidad con RS > 70 (percentil de `relative_strength`).
- Cantidad con volumen inusual: volumen de la última rueda > 1,5× el promedio
  de las 20 ruedas anteriores (sin incluir la última).

Semáforo (reglas fijas, ver `LIGHT_RULES`), con el VIX y el régimen de
`macro.get_macro_regime`: 🔴 si se cumple cualquier condición roja; 🟢 solo si
se cumplen todas las verdes con datos completos; si no, 🟡.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
from html import escape
import json
from typing import Any, Iterable, Mapping, Sequence

import pandas as pd

from src.analysis.relative_strength import (
    ART_TZ,
    DISCLAIMER,
    RS_BENCHMARK,
    compute_rs_panel,
    fit_lines,
    load_latest_radar_universe,
    rekey_by_close_sql,
    usd_symbol_for,
)

BREADTH_PROTOCOL_VERSION = "market-breadth-ledger-v1"
BREADTH_HISTORY_PERIOD = "2y"   # EMA200 con calentamiento suficiente
SMA_SHORT = 50
EMA_LONG = 200
RS_STRONG_THRESHOLD = 70.0
VOLUME_AVG_SESSIONS = 20
VOLUME_UNUSUAL_MULTIPLE = 1.5
MIN_BREADTH_UNIVERSE = 20

# Semáforo: umbrales con nombre.
GREEN_MIN_PCT_EMA200 = 60.0
GREEN_MIN_PCT_SMA50 = 50.0
GREEN_MAX_VIX = 20.0
RED_MAX_PCT_EMA200 = 40.0       # rojo si % sobre EMA200 < este valor
RED_MAX_PCT_SMA50 = 30.0        # rojo si % sobre SMA50 < este valor
RED_MIN_VIX = 28.0              # rojo si VIX > este valor
RISK_OFF = "risk_off"

GREEN, YELLOW, RED, NO_LIGHT = "verde", "amarillo", "rojo", "sin semáforo"
LIGHT_ICON = {GREEN: "🟢", YELLOW: "🟡", RED: "🔴", NO_LIGHT: "⚪"}

LIGHT_RULES = (
    f"🔴 si % sobre EMA200 < {RED_MAX_PCT_EMA200:.0f}, % sobre SMA50 < {RED_MAX_PCT_SMA50:.0f} "
    f"o VIX > {RED_MIN_VIX:.0f}",
    f"🟢 si % sobre EMA200 ≥ {GREEN_MIN_PCT_EMA200:.0f}, % sobre SMA50 ≥ {GREEN_MIN_PCT_SMA50:.0f}, "
    f"VIX ≤ {GREEN_MAX_VIX:.0f} y régimen no risk_off",
    "🟡 en cualquier otro caso (o si falta VIX/régimen para confirmar verde)",
)

def fetch_close_volume_yfinance(tickers: Iterable[str], period: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Cierres ajustados y volumen diarios en USD (yfinance, misma descarga que /rotacion)."""
    import yfinance as yf

    tickers = sorted(set(tickers))
    data = yf.download(tickers, period=period, interval="1d", auto_adjust=True, progress=False, threads=True)
    if data is None or data.empty:
        raise RuntimeError("yfinance no devolvió datos")
    if isinstance(data.columns, pd.MultiIndex):
        closes, volumes = data["Close"].copy(), data["Volume"].copy()
    else:
        closes, volumes = data[["Close"]].copy(), data[["Volume"]].copy()
        closes.columns = volumes.columns = tickers
    for frame in (closes, volumes):
        frame.index = pd.to_datetime(frame.index).tz_localize(None)
    return closes.sort_index(), volumes.sort_index()


@dataclass(frozen=True)
class Breadth:
    as_of: date | None
    universe_count: int
    n_sma50: int
    above_sma50: int
    n_ema200: int
    above_ema200: int
    n_rs: int
    rs_strong: int
    n_volume: int
    unusual_volume: int
    leaders_volume: tuple[str, ...] = ()

    @staticmethod
    def _pct(num: int, den: int) -> float | None:
        return None if den < MIN_BREADTH_UNIVERSE else num / den * 100.0

    @property
    def pct_above_sma50(self) -> float | None:
        return self._pct(self.above_sma50, self.n_sma50)

    @property
    def pct_above_ema200(self) -> float | None:
        return self._pct(self.above_ema200, self.n_ema200)


def compute_breadth(
    closes: pd.DataFrame,
    volumes: pd.DataFrame | None,
    *,
    symbols: Iterable[str],
    benchmark: str = RS_BENCHMARK,
) -> Breadth:
    closes = closes.copy()
    closes.columns = [str(c).upper() for c in closes.columns]
    wanted = sorted({str(s).upper() for s in symbols} - {benchmark})
    if benchmark in closes.columns and not closes[benchmark].dropna().empty:
        index = closes[benchmark].dropna().index
    else:
        index = closes.dropna(how="all").index
    closes = closes.reindex(index)
    if volumes is not None:
        volumes = volumes.copy()
        volumes.columns = [str(c).upper() for c in volumes.columns]
        volumes = volumes.reindex(index)
    last_ts = index[-1] if len(index) else None

    n50 = a50 = n200 = a200 = nvol = uvol = 0
    vol_names: list[tuple[float, str]] = []
    for sym in wanted:
        if sym not in closes.columns:
            continue
        series = closes[sym]
        if last_ts is None or pd.isna(series.iloc[-1]):
            continue  # sin cierre en la última rueda: no cuenta en ningún denominador
        valid = series.dropna()
        price = float(series.iloc[-1])
        if len(valid) >= SMA_SHORT:
            n50 += 1
            a50 += price > float(valid.iloc[-SMA_SHORT:].mean())
        if len(valid) >= EMA_LONG:
            n200 += 1
            a200 += price > float(valid.ewm(span=EMA_LONG, adjust=False).mean().iloc[-1])
        if volumes is not None and sym in volumes.columns:
            vol = volumes[sym]
            last_vol = vol.iloc[-1]
            prior = vol.iloc[:-1].dropna().iloc[-VOLUME_AVG_SESSIONS:]
            if not pd.isna(last_vol) and len(prior) == VOLUME_AVG_SESSIONS and prior.mean() > 0:
                nvol += 1
                ratio = float(last_vol) / float(prior.mean())
                if ratio > VOLUME_UNUSUAL_MULTIPLE:
                    uvol += 1
                    vol_names.append((ratio, sym))

    panel = compute_rs_panel(closes)
    rs_values = [panel.get(s).rs for s in wanted if panel.get(s) and panel.get(s).rs is not None]
    return Breadth(
        as_of=pd.Timestamp(last_ts).date() if last_ts is not None else None,
        universe_count=len(wanted),
        n_sma50=n50,
        above_sma50=int(a50),
        n_ema200=n200,
        above_ema200=int(a200),
        n_rs=len(rs_values),
        rs_strong=sum(v > RS_STRONG_THRESHOLD for v in rs_values),
        n_volume=nvol,
        unusual_volume=uvol,
        leaders_volume=tuple(s for _, s in sorted(vol_names, key=lambda x: (-x[0], x[1]))[:5]),
    )


def _dec(value: float) -> str:
    return f"{value:.1f}".replace(".", ",")


def traffic_light(b: Breadth, *, vix: float | None, regime: str | None) -> tuple[str, list[str]]:
    """Devuelve (color, motivos). Reglas fijas en las constantes del módulo."""
    p50, p200 = b.pct_above_sma50, b.pct_above_ema200
    if p50 is None or p200 is None:
        return NO_LIGHT, [f"universo con datos chico (< {MIN_BREADTH_UNIVERSE})"]
    red: list[str] = []
    if p200 < RED_MAX_PCT_EMA200:
        red.append(f"% sobre EMA200 {p200:.0f} < {RED_MAX_PCT_EMA200:.0f}")
    if p50 < RED_MAX_PCT_SMA50:
        red.append(f"% sobre SMA50 {p50:.0f} < {RED_MAX_PCT_SMA50:.0f}")
    if vix is not None and vix > RED_MIN_VIX:
        red.append(f"VIX {_dec(vix)} > {RED_MIN_VIX:.0f}")
    if red:
        return RED, red
    missing: list[str] = []
    fails: list[str] = []
    if p200 < GREEN_MIN_PCT_EMA200:
        fails.append(f"% sobre EMA200 {p200:.0f} < {GREEN_MIN_PCT_EMA200:.0f}")
    if p50 < GREEN_MIN_PCT_SMA50:
        fails.append(f"% sobre SMA50 {p50:.0f} < {GREEN_MIN_PCT_SMA50:.0f}")
    if vix is None:
        missing.append("sin VIX")
    elif vix > GREEN_MAX_VIX:
        fails.append(f"VIX {_dec(vix)} > {GREEN_MAX_VIX:.0f}")
    if not regime:
        missing.append("sin régimen")
    elif regime == RISK_OFF:
        fails.append("régimen risk_off")
    if fails or missing:
        return YELLOW, fails + missing
    return GREEN, ["amplitud alta, VIX bajo y régimen no risk_off"]


# --------------------------------------------------------------------------- universo


async def load_universe_assets(db: Any, pool: Any, *, owner_chat_id: int | None) -> list[dict[str, Any]]:
    """Última corrida del Discovery Ledger (dueño, luego cualquiera); si no hay, universo Cocos."""
    universe = await load_latest_radar_universe(pool, owner_chat_id=owner_chat_id)
    if not universe and owner_chat_id is not None:
        universe = await load_latest_radar_universe(pool, owner_chat_id=None)
    if not universe:
        universe = [
            {"ticker": a["ticker"], "asset_type": a.get("asset_type")}
            for a in await db.get_cocos_universe_assets()
        ]
    return universe


def usd_symbols(assets: Sequence[Mapping[str, Any]]) -> set[str]:
    return {s for a in assets for s in [usd_symbol_for(a.get("ticker"), a.get("asset_type"))[0]] if s}


# --------------------------------------------------------------------------- ledger


BREADTH_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS market_breadth_daily (
    id BIGSERIAL PRIMARY KEY,
    owner_chat_id BIGINT NOT NULL DEFAULT 0,
    captured_at TIMESTAMPTZ NOT NULL,
    captured_session DATE NOT NULL,
    as_of_session DATE,
    protocol_version TEXT NOT NULL,
    universe_count INTEGER NOT NULL,
    n_sma50 INTEGER NOT NULL,
    above_sma50 INTEGER NOT NULL,
    pct_above_sma50 FLOAT,
    n_ema200 INTEGER NOT NULL,
    above_ema200 INTEGER NOT NULL,
    pct_above_ema200 FLOAT,
    n_rs INTEGER NOT NULL,
    rs_gt_70 INTEGER NOT NULL,
    n_volume INTEGER NOT NULL,
    unusual_volume INTEGER NOT NULL,
    vix FLOAT,
    regime TEXT,
    light TEXT NOT NULL,
    light_reasons JSONB NOT NULL DEFAULT '[]'::jsonb,
    parameters JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_market_breadth_daily_owner_session
    ON market_breadth_daily(owner_chat_id, captured_session DESC);
"""
BREADTH_SCHEMA_SQL += rekey_by_close_sql(
    "market_breadth_daily", "owner_chat_id, as_of_session, protocol_version", "uq_market_breadth_daily_close"
)

BREADTH_PARAMETERS: dict[str, Any] = {
    "benchmark": RS_BENCHMARK,
    "sma_short": SMA_SHORT,
    "ema_long": EMA_LONG,
    "rs_strong_threshold": RS_STRONG_THRESHOLD,
    "volume_avg_sessions": VOLUME_AVG_SESSIONS,
    "volume_unusual_multiple": VOLUME_UNUSUAL_MULTIPLE,
    "min_universe": MIN_BREADTH_UNIVERSE,
    "green": {"min_pct_ema200": GREEN_MIN_PCT_EMA200, "min_pct_sma50": GREEN_MIN_PCT_SMA50, "max_vix": GREEN_MAX_VIX},
    "red": {"max_pct_ema200": RED_MAX_PCT_EMA200, "max_pct_sma50": RED_MAX_PCT_SMA50, "min_vix": RED_MIN_VIX},
    "price_basis": "usd_underlying_yfinance_adjusted",
    "affects_radar_ranking": False,
    "affects_analysis": False,
    "affects_execution": False,
}


class MarketBreadthStore:
    """Tabla aditiva: una fila por cierre de mercado (`as_of_session`); la primera captura gana."""

    def __init__(self, pool: Any):
        self.pool = pool

    async def ensure_schema(self) -> None:
        async with self.pool.acquire() as conn:
            await conn.execute(BREADTH_SCHEMA_SQL)

    async def save(
        self,
        *,
        owner_chat_id: int | None,
        captured_at: datetime,
        breadth: Breadth,
        vix: float | None,
        regime: str | None,
        light: str,
        reasons: Sequence[str],
    ) -> dict[str, Any]:
        if breadth.as_of is None:  # sin fecha de cierre no hay nada que medir
            return {"inserted": 0, "session": None, "as_of": None}
        await self.ensure_schema()
        captured = captured_at if captured_at.tzinfo else captured_at.replace(tzinfo=timezone.utc)
        session = captured.astimezone(ART_TZ).date()
        b = breadth
        async with self.pool.acquire() as conn:
            result = await conn.execute(
                """
                INSERT INTO market_breadth_daily (
                    owner_chat_id, captured_at, captured_session, as_of_session, protocol_version,
                    universe_count, n_sma50, above_sma50, pct_above_sma50,
                    n_ema200, above_ema200, pct_above_ema200, n_rs, rs_gt_70,
                    n_volume, unusual_volume, vix, regime, light, light_reasons, parameters
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20::jsonb,$21::jsonb)
                ON CONFLICT (owner_chat_id, as_of_session, protocol_version) DO NOTHING
                """,
                int(owner_chat_id or 0), captured, session, b.as_of, BREADTH_PROTOCOL_VERSION,
                b.universe_count, b.n_sma50, b.above_sma50, b.pct_above_sma50,
                b.n_ema200, b.above_ema200, b.pct_above_ema200, b.n_rs, b.rs_strong,
                b.n_volume, b.unusual_volume, vix, regime, light,
                json.dumps(list(reasons), ensure_ascii=False), json.dumps(BREADTH_PARAMETERS),
            )
        return {"inserted": int(str(result).endswith(" 1")), "session": session, "as_of": b.as_of}


# --------------------------------------------------------------------------- Telegram


def _pct_line(label: str, num: int, den: int, pct: float | None) -> str:
    if pct is None:
        return f"• {label}: s/d (n={den})"
    return f"• {label}: <b>{pct:.0f}%</b> ({num}/{den})"


def render_breadth_report(
    b: Breadth,
    *,
    vix: float | None,
    regime: str | None,
    light: str,
    reasons: Sequence[str],
    saved: int | None = None,
) -> str:
    when = b.as_of.strftime("%d/%m/%Y") if b.as_of else "s/d"
    lines = [
        "<b>🌡️ Amplitud del mercado</b>",
        f"<i>Universo del radar en USD sobre el subyacente · cierre {when} · n={b.universe_count}</i>",
        "",
        f"{LIGHT_ICON[light]} <b>Semáforo: {escape(light)}</b>",
        *[f"  – {escape(r)}" for r in reasons],
        "",
        _pct_line("Sobre SMA50", b.above_sma50, b.n_sma50, b.pct_above_sma50),
        _pct_line("Sobre EMA200", b.above_ema200, b.n_ema200, b.pct_above_ema200),
        f"• RS &gt; {RS_STRONG_THRESHOLD:.0f}: <b>{b.rs_strong}</b> de {b.n_rs}",
        f"• Volumen inusual (&gt; {_dec(VOLUME_UNUSUAL_MULTIPLE)}× prom. {VOLUME_AVG_SESSIONS} ruedas): "
        f"<b>{b.unusual_volume}</b> de {b.n_volume}",
    ]
    if b.leaders_volume:
        lines.append(f"  <i>mayor volumen relativo: {escape(', '.join(b.leaders_volume))}</i>")
    vix_txt = _dec(vix) if vix is not None else "s/d"
    lines.append(f"• VIX {vix_txt} · régimen {escape(regime or 's/d')}")
    footer = ["", "<i>Reglas del semáforo:</i>", *[f"<i>{escape(r)}</i>" for r in LIGHT_RULES]]
    if saved is not None:
        footer.append(f"<i>Ledger amplitud: {saved} fila nueva.</i>" if saved == 1 else "<i>Ledger amplitud: la rueda ya estaba guardada.</i>")
    footer.append(f"<i>{DISCLAIMER}</i>")
    return fit_lines(lines, footer=footer)
