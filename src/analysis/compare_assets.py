"""/comparar A B: dos acciones lado a lado, en USD sobre el subyacente.

Solo lectura: no escribe en la base ni en decision_log; no alimenta scoring,
planes ni Radar. Reutiliza `relative_strength` y `stock_scans`.

Filas:
- RS 1 mes: percentil del exceso vs SPY en 21 ruedas, y su Δ contra hace 5 ruedas.
- RS 63 ruedas (la de /rs) como contexto.
- Checklist de tendencia: SMA50 > SMA200, pendiente SMA200 > 0, precio > SMA50.
- Extensión: (precio − SMA50) / ATR14.
- Setup: compresión (percentil del ancho de Bollinger en 126 ruedas) y RSI14.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from html import escape
from typing import Mapping, Sequence

from src.analysis.relative_strength import DISCLAIMER, RSPanel, SymbolRS, signed_int
from src.analysis.stock_scans import COMPRESSION_MAX_PERCENTILE, RSI_NEUTRAL, Features

RS_MONTH_LOOKBACK = 21
RSI_OVERBOUGHT, RSI_OVERSOLD = 70.0, 30.0
COL = 11  # ancho de cada columna en la tabla <pre>


@dataclass(frozen=True)
class Side:
    ticker: str
    symbol: str | None
    reason: str | None
    rs_month: SymbolRS | None
    rs_63: SymbolRS | None
    features: Features | None


def _num(v: float | None, fmt: str = "{:.0f}") -> str:
    return "s/d" if v is None else fmt.format(v).replace(".", ",")


def _signed(v: float | None) -> str:
    return "s/d" if v is None else signed_int(v)


def _check(v: bool | None) -> str:
    return "s/d" if v is None else ("sí" if v else "no")


def rsi_label(v: float | None) -> str:
    if v is None:
        return "s/d"
    if v >= RSI_OVERBOUGHT:
        return "sobrecompra"
    if v <= RSI_OVERSOLD:
        return "sobreventa"
    if RSI_NEUTRAL[0] <= v <= RSI_NEUTRAL[1]:
        return "neutral"
    return "intermedio"


def build_side(
    ticker: str,
    symbol: str | None,
    reason: str | None,
    *,
    month: RSPanel,
    rs63: RSPanel,
    feats: Mapping[str, Features],
) -> Side:
    if not symbol:
        return Side(ticker, None, reason, None, None, None)
    f = feats.get(symbol)
    return Side(
        ticker=ticker,
        symbol=symbol,
        reason=reason if f else (reason or "sin precios USD del subyacente"),
        rs_month=month.get(symbol),
        rs_63=rs63.get(symbol),
        features=f,
    )


def comparison_rows(a: Side, b: Side) -> list[tuple[str, str, str]]:
    def both(fn):
        return fn(a), fn(b)

    def rs(side: Side, which: str, attr: str):
        item = getattr(side, which)
        return None if item is None else getattr(item, attr)

    def feat(side: Side, attr: str):
        return None if side.features is None else getattr(side.features, attr)

    def trend(side: Side, key: str):
        return None if side.features is None else side.features.trend_checks[key]

    rows = [
        ("RS 1 mes", *both(lambda s: _num(rs(s, "rs_month", "rs")))),
        ("Δ RS 1m (5r)", *both(lambda s: _signed(rs(s, "rs_month", "rs_delta_1w")))),
        ("RS 63r", *both(lambda s: _num(rs(s, "rs_63", "rs")))),
        ("SMA50>SMA200", *both(lambda s: _check(trend(s, "SMA50 &gt; SMA200")))),
        ("Pend. SMA200", *both(lambda s: _check(trend(s, "pendiente SMA200 &gt; 0")))),
        ("Precio>SMA50", *both(lambda s: _check(trend(s, "precio &gt; SMA50")))),
        ("Extensión ATR", *both(lambda s: _num(feat(s, "ext_atr"), "{:+.1f}"))),
        ("Compresión pct", *both(lambda s: _num(feat(s, "bb_width_pct")))),
        ("Comprimida", *both(lambda s: _check(None if s.features is None else s.features.compressed))),
        ("RSI14", *both(lambda s: _num(feat(s, "rsi14")))),
        ("Lectura RSI", *both(lambda s: rsi_label(feat(s, "rsi14")))),
    ]
    return rows


def _cell(text: str, width: int = COL) -> str:
    text = text if len(text) <= width else text[: width - 1] + "…"
    return text.ljust(width) + " "


def render_comparison(
    a: Side,
    b: Side,
    *,
    as_of: date | None,
    earnings: Mapping[str, date],
    universe_count: int,
) -> str:
    when = as_of.strftime("%d/%m/%Y") if as_of else "s/d"
    head = f"{'':<15}{_cell(a.ticker)}{_cell(b.ticker)}"
    body = [head, "-" * len(head)]
    for label, va, vb in comparison_rows(a, b):
        body.append(f"{label:<15}{_cell(va)}{_cell(vb)}")
    lines = [
        f"<b>⚖️ {escape(a.ticker)} vs {escape(b.ticker)}</b>",
        f"<i>USD sobre el subyacente · cierre {when} · universo n={universe_count}</i>",
        "<pre>" + escape("\n".join(body)) + "</pre>",
    ]
    for side in (a, b):
        if side.symbol and side.symbol != side.ticker:
            lines.append(f"<i>{escape(side.ticker)} se mide con {escape(side.symbol)}.</i>")
        if side.reason:
            lines.append(f"⚪ {escape(side.ticker)}: {escape(side.reason)}")
        dates = [earnings[t] for t in (side.ticker, side.symbol or "") if t in earnings]
        if dates:
            lines.append(f"⚠️ {escape(side.ticker)} reporta el {min(dates):%d/%m} (≤ 5 ruedas)")
    lines += [
        "",
        f"<i>RS 1 mes = percentil del exceso vs SPY en {RS_MONTH_LOOKBACK} ruedas. Extensión = (precio − SMA50)/ATR14. "
        f"Comprimida = ancho de Bollinger en el {COMPRESSION_MAX_PERCENTILE:.0f}% más bajo de 126 ruedas.</i>",
        f"<i>{DISCLAIMER}</i>",
    ]
    return "\n".join(lines)


def resolve_inputs(raw: Sequence[str]) -> list[str]:
    """Normaliza 2 tickers distintos; ValueError con mensaje de uso si no."""
    import re

    tickers = [re.sub(r"[^A-Za-z0-9.\-]", "", str(t or "")).upper() for t in raw]
    if len(tickers) != 2 or not all(1 <= len(t) <= 12 for t in tickers) or tickers[0] == tickers[1]:
        raise ValueError("Uso: /comparar A B (dos tickers distintos, ej. /comparar NVDA AMD)")
    return tickers
