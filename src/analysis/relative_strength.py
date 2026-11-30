"""Fuerza relativa (RS) por acción contra SPY, en USD sobre el subyacente.

Solo lectura y auditoría: no genera órdenes, no escribe en decision_log y no
alimenta scoring, umbrales, planes ni el Radar operativo.

Definición (determinista):
- exceso_63 = retorno 63 ruedas del subyacente − retorno 63 ruedas de SPY
  (misma fórmula que `sector_rotation.relative_change`, que se reutiliza).
- RS = percentil 0–100 de exceso_63 dentro del universo (rango promedio en empates).
- rs_delta_1w = RS de hoy − RS de hace 5 ruedas (de SPY), con el mismo universo.
- Cuadrante según RS_LEADER_THRESHOLD y RS_DELTA_IMPROVING_THRESHOLD.

Sin precio USD válido se devuelve None con su motivo; nunca se inventa un valor.
Pensado para reutilizarse desde /rs, /ticker v2, /mercado, /scan rs y /comparar.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
from functools import lru_cache
import json
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence
from zoneinfo import ZoneInfo

import pandas as pd

from src.analysis.sector_rotation import fetch_closes_yfinance, relative_change
from src.analysis.sentiment_symbols import underlying_map

ART_TZ = ZoneInfo("America/Argentina/Buenos_Aires")

RS_PROTOCOL_VERSION = "relative-strength-ledger-v1"
RS_BENCHMARK = "SPY"
RS_LOOKBACK_SESSIONS = 63
RS_DELTA_SESSIONS = 5
RS_LEADER_THRESHOLD = 50.0          # RS >= umbral → líder
RS_DELTA_IMPROVING_THRESHOLD = 0.0  # delta > umbral → mejorando
RS_MIN_UNIVERSE = 20                # con menos símbolos válidos el percentil no se calcula
RS_HISTORY_PERIOD = "1y"

LEADER_IMPROVING = "líder mejorando"
LEADER_WEAKENING = "líder debilitándose"
LAGGARD_IMPROVING = "rezagada mejorando"
LAGGARD = "rezagada"
QUADRANT_ORDER = (LEADER_IMPROVING, LEADER_WEAKENING, LAGGARD_IMPROVING, LAGGARD)

# Acciones locales de BYMA con ADR en EE.UU. (retorno USD del ADR = subyacente).
# Una acción local fuera de esta lista queda sin RS, con motivo explícito.
LOCAL_ADR_MAP: dict[str, str] = {
    "BBAR": "BBAR",
    "BMA": "BMA",
    "CEPU": "CEPU",
    "CRES": "CRESY",
    "EDN": "EDN",
    "GGAL": "GGAL",
    "IRSA": "IRS",
    "LOMA": "LOMA",
    "PAMP": "PAM",
    "SUPV": "SUPV",
    "TECO2": "TEO",
    "TGSU2": "TGS",
    "VIST": "VIST",
    "YPFD": "YPF",
}

REASON_NO_UNDERLYING_LOCAL = "acción local sin ADR mapeado"
REASON_NOT_EQUITY = "sin subyacente USD (tipo {asset_type})"
REASON_NO_USD_DATA = "sin precios USD del subyacente"
REASON_SHORT_HISTORY = "historia USD insuficiente (63 ruedas)"
REASON_STALE = "sin cierre USD en la última rueda de SPY"
REASON_NO_PREV = "sin RS de hace 5 ruedas"
REASON_SMALL_UNIVERSE = "universo USD chico para percentil"
REASON_NO_BENCHMARK = "sin precios de SPY"

FetchFn = Callable[[Iterable[str], str], pd.DataFrame]


# --------------------------------------------------------------------------- símbolos

CEDEAR_SYMBOLS_PATH = Path(__file__).resolve().parents[2] / "config" / "cedear_usd_symbols.json"


@lru_cache(maxsize=1)
def cedear_symbol_config() -> tuple[dict[str, str], dict[str, str]]:
    """(mapa BYMA→USD, {ticker: motivo sin subyacente}) desde config; vacío si no existe."""
    try:
        raw = json.loads(CEDEAR_SYMBOLS_PATH.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}, {}
    mapping = {str(k).upper(): str(v).upper() for k, v in (raw.get("map") or {}).items() if k and v}
    missing = {str(k).upper(): str(v) for k, v in (raw.get("sin_subyacente") or {}).items() if k}
    return mapping, missing


def usd_symbol_for(ticker: str, asset_type: str | None) -> tuple[str | None, str | None]:
    """Devuelve (símbolo USD, motivo si no hay)."""
    t = str(ticker or "").upper().strip()
    kind = str(asset_type or "").upper().strip()
    if not t:
        return None, REASON_NO_USD_DATA
    mapping, missing = cedear_symbol_config()
    if t in missing:
        return None, f"sin subyacente USD ({missing[t]})"
    if t in mapping:
        return mapping[t], None
    if "CEDEAR" in kind or kind in ("ETF", "STOCK", "COMMON_STOCK"):
        return underlying_map().get(t, t), None
    if "ACCION" in kind:
        sym = LOCAL_ADR_MAP.get(t)
        return (sym, None) if sym else (None, REASON_NO_UNDERLYING_LOCAL)
    if kind in ("", "UNKNOWN"):
        if t in LOCAL_ADR_MAP:
            return LOCAL_ADR_MAP[t], None
        return None, REASON_NOT_EQUITY.format(asset_type=kind or "desconocido")
    return None, REASON_NOT_EQUITY.format(asset_type=kind)


# --------------------------------------------------------------------------- cálculo


def quadrant_for(rs: float | None, delta: float | None) -> str | None:
    if rs is None or delta is None:
        return None
    leader = rs >= RS_LEADER_THRESHOLD
    improving = delta > RS_DELTA_IMPROVING_THRESHOLD
    if leader:
        return LEADER_IMPROVING if improving else LEADER_WEAKENING
    return LAGGARD_IMPROVING if improving else LAGGARD


def percentile_ranks(values: Mapping[str, float]) -> dict[str, float]:
    """Percentil 0–100 por rango promedio: el mínimo vale 0 y el máximo 100."""
    if not values:
        return {}
    s = pd.Series(values, dtype=float)
    if len(s) == 1:
        return {s.index[0]: 50.0}
    ranks = s.rank(method="average")
    return {k: float((r - 1.0) / (len(s) - 1.0) * 100.0) for k, r in ranks.items()}


@dataclass(frozen=True)
class SymbolRS:
    symbol: str
    rs: float | None
    rs_prev: float | None
    rs_delta_1w: float | None
    excess_63: float | None
    quadrant: str | None
    null_reason: str | None


@dataclass(frozen=True)
class RSPanel:
    as_of: date | None
    prev_as_of: date | None
    benchmark: str
    universe_count: int
    by_symbol: dict[str, SymbolRS]
    warnings: tuple[str, ...] = ()

    def get(self, symbol: str | None) -> SymbolRS | None:
        return self.by_symbol.get(str(symbol or "").upper()) if symbol else None


def _excess_at(aligned: pd.DataFrame, end_pos: int, lookback: int, benchmark: str) -> tuple[dict[str, float], dict[str, str]]:
    """Exceso vs benchmark entre las ruedas end_pos-lookback y end_pos (posiciones del índice de SPY)."""
    reasons: dict[str, str] = {}
    start_pos = end_pos - lookback
    symbols = [c for c in aligned.columns if c != benchmark]
    if start_pos < 0:
        return {}, {s: REASON_SHORT_HISTORY for s in symbols}
    window = aligned.iloc[[start_pos, end_pos]]
    valid: list[str] = []
    for s in symbols:
        a, b = window[s].iloc[0], window[s].iloc[1]
        if pd.isna(b):
            reasons[s] = REASON_STALE
        elif pd.isna(a):
            reasons[s] = REASON_SHORT_HISTORY
        elif a <= 0 or b <= 0:
            reasons[s] = REASON_NO_USD_DATA
        else:
            valid.append(s)
    # Reutiliza la fórmula de /rotacion: exceso simple sobre 1 período (las 2 fechas exactas).
    excess = relative_change(window[[*valid, benchmark]], benchmark, 1) if valid else {}
    return excess, reasons


def compute_rs_panel(
    closes: pd.DataFrame,
    *,
    benchmark: str = RS_BENCHMARK,
    lookback: int = RS_LOOKBACK_SESSIONS,
    delta_sessions: int = RS_DELTA_SESSIONS,
    min_universe: int = RS_MIN_UNIVERSE,
) -> RSPanel:
    """closes: cierres diarios USD (columnas = símbolos USD, incluye el benchmark)."""
    cols = [str(c).upper() for c in closes.columns]
    closes = closes.copy()
    closes.columns = cols
    symbols = sorted({c for c in cols if c != benchmark})
    if benchmark not in cols or closes[benchmark].dropna().empty:
        empty = {s: SymbolRS(s, None, None, None, None, None, REASON_NO_BENCHMARK) for s in symbols}
        return RSPanel(None, None, benchmark, 0, empty, (REASON_NO_BENCHMARK,))

    bench_index = closes[benchmark].dropna().index
    aligned = closes.reindex(bench_index).sort_index()
    last = len(aligned) - 1
    prev = last - delta_sessions

    excess_now, reasons_now = _excess_at(aligned, last, lookback, benchmark)
    excess_prev, _ = _excess_at(aligned, prev, lookback, benchmark) if prev >= 0 else ({}, {})

    warnings: list[str] = []
    pct_now = percentile_ranks(excess_now) if len(excess_now) >= min_universe else {}
    pct_prev = percentile_ranks(excess_prev) if len(excess_prev) >= min_universe else {}
    if len(excess_now) < min_universe:
        warnings.append(f"{REASON_SMALL_UNIVERSE}: {len(excess_now)} < {min_universe}")

    out: dict[str, SymbolRS] = {}
    for s in symbols:
        if s not in excess_now:
            out[s] = SymbolRS(s, None, None, None, None, None, reasons_now.get(s, REASON_NO_USD_DATA))
            continue
        rs = pct_now.get(s)
        if rs is None:
            out[s] = SymbolRS(s, None, None, None, excess_now[s], None, REASON_SMALL_UNIVERSE)
            continue
        rs_prev = pct_prev.get(s)
        delta = None if rs_prev is None else rs - rs_prev
        out[s] = SymbolRS(
            symbol=s,
            rs=rs,
            rs_prev=rs_prev,
            rs_delta_1w=delta,
            excess_63=excess_now[s],
            quadrant=quadrant_for(rs, delta),
            null_reason=None if delta is not None else REASON_NO_PREV,
        )
    return RSPanel(
        as_of=pd.Timestamp(aligned.index[last]).date(),
        prev_as_of=pd.Timestamp(aligned.index[prev]).date() if prev >= 0 else None,
        benchmark=benchmark,
        universe_count=len(pct_now),
        by_symbol=out,
        warnings=tuple(warnings),
    )


def fetch_usd_closes(symbols: Iterable[str], *, fetch: FetchFn = fetch_closes_yfinance, period: str = RS_HISTORY_PERIOD) -> pd.DataFrame:
    wanted = sorted({str(s).upper() for s in symbols if s} | {RS_BENCHMARK})
    return fetch(wanted, period)


# --------------------------------------------------------------------------- filas por ticker


@dataclass(frozen=True)
class TickerRS:
    ticker: str
    asset_type: str
    usd_symbol: str | None
    in_portfolio: bool
    rs: float | None
    rs_delta_1w: float | None
    excess_63: float | None
    quadrant: str | None
    null_reason: str | None


def ticker_rows(
    panel: RSPanel,
    assets: Sequence[Mapping[str, Any]],
    *,
    portfolio: Iterable[str] = (),
) -> list[TickerRS]:
    """Asocia cada ticker local (con su tipo) a la RS de su subyacente USD."""
    held = {str(t).upper() for t in portfolio}
    rows: list[TickerRS] = []
    seen: set[str] = set()
    for asset in assets:
        ticker = str(asset.get("ticker") or "").upper().strip()
        if not ticker or ticker in seen:
            continue
        seen.add(ticker)
        kind = str(asset.get("asset_type") or "UNKNOWN").upper()
        symbol, reason = usd_symbol_for(ticker, kind)
        item = panel.get(symbol) if symbol else None
        if symbol and item is None:
            reason = REASON_NO_USD_DATA
        rows.append(
            TickerRS(
                ticker=ticker,
                asset_type=kind,
                usd_symbol=symbol,
                in_portfolio=ticker in held,
                rs=item.rs if item else None,
                rs_delta_1w=item.rs_delta_1w if item else None,
                excess_63=item.excess_63 if item else None,
                quadrant=item.quadrant if item else None,
                null_reason=(item.null_reason if item else reason),
            )
        )
    return rows


def weakening_transitions(
    current: Mapping[str, str | None],
    previous: Mapping[str, str | None],
) -> list[tuple[str, str | None]]:
    """Tickers que pasan a 'líder debilitándose' respecto de la última corrida guardada.

    Sin corrida previa para el ticker no hay aviso (no se asume el estado anterior).
    """
    out: list[tuple[str, str | None]] = []
    for ticker, quad in sorted(current.items()):
        if quad != LEADER_WEAKENING or ticker not in previous:
            continue
        before = previous[ticker]
        if before != LEADER_WEAKENING:
            out.append((ticker, before))
    return out


# --------------------------------------------------------------------------- ledger


RS_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS relative_strength_snapshots (
    id BIGSERIAL PRIMARY KEY,
    owner_chat_id BIGINT NOT NULL DEFAULT 0,
    captured_at TIMESTAMPTZ NOT NULL,
    captured_session DATE NOT NULL,
    as_of_session DATE,
    protocol_version TEXT NOT NULL,
    ticker TEXT NOT NULL,
    asset_type TEXT NOT NULL DEFAULT 'UNKNOWN',
    usd_symbol TEXT,
    in_portfolio BOOLEAN NOT NULL DEFAULT FALSE,
    rs FLOAT,
    rs_delta_1w FLOAT,
    quadrant TEXT,
    excess_63 FLOAT,
    null_reason TEXT,
    universe_count INTEGER NOT NULL DEFAULT 0,
    parameters JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_relative_strength_snapshots_ticker
    ON relative_strength_snapshots(ticker, captured_session DESC);
CREATE INDEX IF NOT EXISTS idx_relative_strength_snapshots_owner_session
    ON relative_strength_snapshots(owner_chat_id, captured_session DESC);
"""


def rekey_by_close_sql(table: str, columns: str, index_name: str) -> str:
    """Una fila por cierre de mercado: quita las UNIQUE viejas (por día de corrida) y crea la nueva.

    Idempotente: después de la primera vez no quedan UNIQUE en pg_constraint (el índice único
    no es una constraint), así que el bloque no hace nada. Las filas existentes no se tocan.
    """
    return f"""
DO $$
DECLARE c record;
BEGIN
    FOR c IN SELECT conname FROM pg_constraint
             WHERE conrelid = '{table}'::regclass AND contype = 'u'
    LOOP
        EXECUTE format('ALTER TABLE {table} DROP CONSTRAINT %I', c.conname);
    END LOOP;
END $$;
CREATE UNIQUE INDEX IF NOT EXISTS {index_name} ON {table}({columns});
"""


RS_CONFLICT_COLUMNS = "owner_chat_id, as_of_session, protocol_version, ticker"
RS_SCHEMA_SQL += rekey_by_close_sql(
    "relative_strength_snapshots", RS_CONFLICT_COLUMNS, "uq_relative_strength_snapshots_close"
)

RS_PARAMETERS: dict[str, Any] = {
    "benchmark": RS_BENCHMARK,
    "lookback_sessions": RS_LOOKBACK_SESSIONS,
    "delta_sessions": RS_DELTA_SESSIONS,
    "leader_threshold": RS_LEADER_THRESHOLD,
    "delta_improving_threshold": RS_DELTA_IMPROVING_THRESHOLD,
    "min_universe": RS_MIN_UNIVERSE,
    "price_basis": "usd_underlying_yfinance_adjusted",
    "affects_radar_ranking": False,
    "affects_analysis": False,
    "affects_execution": False,
}


def _aware(value: datetime) -> datetime:
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


class RelativeStrengthStore:
    """Tabla aditiva: una fila por ticker y cierre de mercado (`as_of_session`); la primera captura gana.

    La clave es la fecha de cierre de los datos y no el día de la corrida: un /rs a la madrugada
    guarda el cierre anterior y no le quita el lugar al cierre del día.
    """

    def __init__(self, pool: Any):
        self.pool = pool

    async def ensure_schema(self) -> None:
        async with self.pool.acquire() as conn:
            await conn.execute(RS_SCHEMA_SQL)

    async def save_rows(
        self,
        *,
        owner_chat_id: int | None,
        captured_at: datetime,
        as_of: date | None,
        universe_count: int,
        rows: Sequence[TickerRS],
    ) -> dict[str, Any]:
        if not rows or as_of is None:  # sin fecha de cierre no hay nada que medir
            return {"inserted": 0, "session": None, "as_of": as_of}
        await self.ensure_schema()
        captured = _aware(captured_at)
        session = captured.astimezone(ART_TZ).date()
        owner = int(owner_chat_id or 0)
        params = json.dumps(RS_PARAMETERS)
        inserted = 0
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                for row in rows:
                    result = await conn.execute(
                        """
                        INSERT INTO relative_strength_snapshots (
                            owner_chat_id, captured_at, captured_session, as_of_session,
                            protocol_version, ticker, asset_type, usd_symbol, in_portfolio,
                            rs, rs_delta_1w, quadrant, excess_63, null_reason,
                            universe_count, parameters
                        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16::jsonb)
                        ON CONFLICT (owner_chat_id, as_of_session, protocol_version, ticker)
                        DO NOTHING
                        """,
                        owner, captured, session, as_of, RS_PROTOCOL_VERSION,
                        row.ticker, row.asset_type, row.usd_symbol, row.in_portfolio,
                        row.rs, row.rs_delta_1w, row.quadrant, row.excess_63, row.null_reason,
                        int(universe_count), params,
                    )
                    if str(result).endswith(" 1"):
                        inserted += 1
        return {"inserted": inserted, "session": session, "as_of": as_of}

    async def previous_quadrants(
        self,
        *,
        owner_chat_id: int | None,
        before_as_of: date | None,
        tickers: Sequence[str],
    ) -> dict[str, str | None]:
        """Cuadrante del último cierre guardado anterior a `before_as_of`, por ticker."""
        if not tickers or before_as_of is None:
            return {}
        await self.ensure_schema()
        async with self.pool.acquire() as conn:
            records = await conn.fetch(
                """
                SELECT DISTINCT ON (ticker) ticker, quadrant
                FROM relative_strength_snapshots
                WHERE owner_chat_id = $1
                  AND protocol_version = $2
                  AND as_of_session < $3
                  AND ticker = ANY($4::text[])
                ORDER BY ticker, as_of_session DESC, captured_at DESC
                """,
                int(owner_chat_id or 0),
                RS_PROTOCOL_VERSION,
                before_as_of,
                [str(t).upper() for t in tickers],
            )
        return {str(r["ticker"]): r["quadrant"] for r in records}


async def load_latest_radar_universe(pool: Any, *, owner_chat_id: int | None) -> list[dict[str, Any]]:
    """Universo de la última corrida del Discovery Ledger (solo lectura, sin controles SPY/QQQ)."""
    async with pool.acquire() as conn:
        exists = await conn.fetchval("SELECT to_regclass('public.radar_discovery_runs') IS NOT NULL")
        if not exists:
            return []
        run_id = await conn.fetchval(
            """
            SELECT run_id FROM radar_discovery_runs
            WHERE ($1::bigint IS NULL OR owner_chat_id = $1)
            ORDER BY captured_at DESC LIMIT 1
            """,
            owner_chat_id,
        )
        if run_id is None:
            return []
        records = await conn.fetch(
            """
            SELECT ticker, asset_type FROM radar_discovery_snapshots
            WHERE run_id = $1 AND ticker NOT IN ('SPY', 'QQQ')
            ORDER BY ticker
            """,
            run_id,
        )
    return [{"ticker": r["ticker"], "asset_type": r["asset_type"]} for r in records]


# --------------------------------------------------------------------------- Telegram


DISCLAIMER = "Lectura, no recomendación; no cambia planes."
TELEGRAM_LIMIT = 4000  # margen bajo el tope de 4096
_QUADRANT_ICON = {
    LEADER_IMPROVING: "🟢",
    LEADER_WEAKENING: "🟡",
    LAGGARD_IMPROVING: "🔵",
    LAGGARD: "🔴",
}


def _esc(value: Any) -> str:
    from html import escape

    return escape(str(value), quote=False)


def signed_int(value: float) -> str:
    """Entero con signo sin '-0' ni '+0': un delta que redondea a 0 se muestra como 0."""
    n = int(round(value))
    return "0" if n == 0 else f"{n:+d}"


def _fmt_rs(row: TickerRS) -> str:
    delta = "" if row.rs_delta_1w is None else f" ({signed_int(row.rs_delta_1w)})"
    alias = f" [{_esc(row.usd_symbol)}]" if row.usd_symbol and row.usd_symbol != row.ticker else ""
    return f"<b>{_esc(row.ticker)}</b>{alias} RS {row.rs:.0f}{delta}"


def fit_lines(lines: list[str], *, limit: int = TELEGRAM_LIMIT, footer: Sequence[str] = ()) -> str:
    """Une líneas sin pasar `limit`; si sobra, corta y avisa cuántas quedaron afuera."""
    tail = "\n".join(footer)
    budget = limit - len(tail) - 40
    kept: list[str] = []
    used = 0
    for i, line in enumerate(lines):
        if used + len(line) + 1 > budget:
            kept.append(f"<i>… y {len(lines) - i} líneas más</i>")
            break
        kept.append(line)
        used += len(line) + 1
    body = "\n".join(kept)
    return f"{body}\n{tail}" if tail else body


def render_rs_report(
    rows: Sequence[TickerRS],
    *,
    as_of: date | None,
    prev_as_of: date | None,
    universe_count: int,
    transitions: Sequence[tuple[str, str | None]] = (),
    warnings: Sequence[str] = (),
    saved: int | None = None,
) -> str:
    held = [r for r in rows if r.in_portfolio]
    lines = ["<b>📈 Fuerza relativa de la cartera vs SPY</b>"]
    when = as_of.strftime("%d/%m/%Y") if as_of else "s/d"
    prev = prev_as_of.strftime("%d/%m") if prev_as_of else "s/d"
    lines.append(f"<i>63 ruedas, USD sobre el subyacente · cierre {when} · delta vs {prev} · universo n={universe_count}</i>")
    for w in warnings:
        lines.append(f"⚠️ {_esc(w)}")
    if transitions:
        lines.append("")
        lines.append("<b>⚠️ Pasaron a líder debilitándose</b>")
        for ticker, before in transitions:
            lines.append(f"• <b>{_esc(ticker)}</b> (antes: {_esc(before or 'sin cuadrante')})")
    if not held:
        lines.append("")
        lines.append("Sin posiciones para medir.")
    for quad in QUADRANT_ORDER:
        group = sorted((r for r in held if r.quadrant == quad), key=lambda r: -(r.rs or 0))
        if not group:
            continue
        lines.append("")
        lines.append(f"{_QUADRANT_ICON[quad]} <b>{_esc(quad.capitalize())}</b>")
        lines.extend(f"• {_fmt_rs(r)}" for r in group)
    missing = sorted((r for r in held if r.quadrant is None), key=lambda r: r.ticker)
    if missing:
        lines.append("")
        lines.append("⚪ <b>Sin cuadrante</b>")
        for r in missing:
            rs = f" RS {r.rs:.0f}" if r.rs is not None else ""
            lines.append(f"• <b>{_esc(r.ticker)}</b>{rs}: {_esc(r.null_reason or 's/d')}")
    footer = [
        "",
        "<i>RS = percentil del exceso de retorno vs SPY en el universo del radar (0–100). "
        f"Líder: RS ≥ {RS_LEADER_THRESHOLD:.0f}; mejorando: delta &gt; {RS_DELTA_IMPROVING_THRESHOLD:.0f}.</i>",
    ]
    if saved is not None:
        footer.append(f"<i>Ledger RS: {saved} filas nuevas.</i>")
    footer.append(f"<i>{DISCLAIMER}</i>")
    return fit_lines(lines, footer=footer)
