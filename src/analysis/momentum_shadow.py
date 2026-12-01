"""Momentum 12-1 diversificado (`momentum-a-v1`): la única regla de compra que pasó fuera de muestra.

Origen (01/12/2026): /ashadow mostró que el técnico de días no tiene ventaja; el momentum 12-1 sí, y la
misma regla pasó en 2017–2022 (nunca vista): +225% vs SPY +62,5% e igual peso +67,4%. Las protecciones
probadas (filtro de mercado, stops) costaron más de lo que salvaron, así que quedan afuera.

Regla A (sin cambios respecto de la que pasó):
- Puntaje: retorno de t−252 a t−21. Lista = top 10% del universo del radar con dato (mínimo 5 papeles,
  universo mínimo 20). Nunca entran apalancados, inversos, volatilidad, SPY ni QQQ.
- Igual peso, rebalanceo cada 21 ruedas: entran los nuevos al peso objetivo, salen los que dejan la lista;
  los que siguen solo se ajustan si se desvían más de 25% del peso objetivo.
- Señal al cierre t, operación al cierre t+1, 0,75% por lado. USD sobre el subyacente. Sin stops.

Usos (solo lectura respecto del producto; no genera órdenes ni escribe en decision_log):
- Shadow post mercado: lista de compra y venta del día de rebalanceo, cartera en papel desde 01/12/2026.
- Backtest independiente: últimas N ruedas desde un capital en efectivo.
- /backtest buy_gate=MOMENTUM: las compras del planner se limitan a la lista y la lista entra como compras
  externas; las ventas siguen siendo las del bot.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
import json
import math
from typing import Any, Iterable, Mapping, Sequence

import numpy as np
import pandas as pd

from src.analysis.relative_strength import RS_BENCHMARK, fit_lines, usd_symbol_for

MOMENTUM_VERSION = "momentum-a-v1"
PAPER_START = date(2026, 12, 1)
LOOKBACK, SKIP, HOLD = 252, 21, 21
TOP, MIN_NAMES, MIN_UNIVERSE = 0.10, 5, 20
COST_SIDE = 0.0075
WEIGHT_BAND = 0.25
INITIAL_CAPITAL = 4_000_000.0
OOS_START, OOS_END = date(2017, 12, 1), date(2022, 12, 1)
NOT_LONGS = frozenset({
    "TQQQ", "SQQQ", "SPXL", "SPXS", "UPRO", "SPXU", "SOXL", "SOXS", "QLD", "QID", "SSO", "SDS", "SH", "PSQ",
    "TECL", "TECS", "VXX", "UVXY", "SVXY", "VIXY", "TNA", "TZA", "FAS", "FAZ", "NUGT", "DUST", "LABU", "LABD",
    "TMF", "TBT", "SPY", "QQQ",
})

PARAMETERS: dict[str, Any] = {
    "version": MOMENTUM_VERSION, "paper_start": PAPER_START.isoformat(), "lookback": LOOKBACK, "skip": SKIP,
    "hold": HOLD, "top": TOP, "min_names": MIN_NAMES, "min_universe": MIN_UNIVERSE, "cost_side": COST_SIDE,
    "weight_band": WEIGHT_BAND, "price_basis": "usd_underlying_yfinance_adjusted",
    "execution": "señal al cierre t, ejecución al cierre t+1", "stops": "ninguno",
    "affects_analysis": False, "affects_execution": False,
}


# --------------------------------------------------------------------------- señal


def momentum_scores(close: pd.DataFrame, *, benchmark: str = RS_BENCHMARK) -> pd.DataFrame:
    syms = [c for c in close.columns if c != benchmark and c not in NOT_LONGS]
    c = close[syms]
    return (c.shift(SKIP) / c.shift(LOOKBACK) - 1).where(c.notna())


def select_top(scores: pd.Series) -> list[str]:
    s = scores.dropna()
    if len(s) < MIN_UNIVERSE:
        return []
    k = max(MIN_NAMES, int(math.ceil(TOP * len(s))))
    return list(s.sort_values(ascending=False).index[:k])


# --------------------------------------------------------------------------- simulación diaria


@dataclass
class PortfolioRun:
    nav: pd.Series
    trades: list[dict[str, Any]]
    rebalances: list[dict[str, Any]]
    exposure: pd.Series
    holdings: dict[str, float]
    metrics: dict[str, Any] = field(default_factory=dict)


def simulate(close: pd.DataFrame, start: int, end: int, *, capital: float = INITIAL_CAPITAL,
             cost_side: float = COST_SIDE, benchmark: str = RS_BENCHMARK,
             selections: Mapping[int, Sequence[str]] | None = None) -> PortfolioRun:
    """NAV diario desde efectivo entre las posiciones `start` y `end`.

    `selections` congela listas por posición de señal (papel); si falta, se calcula el ranking.
    """
    scores = momentum_scores(close, benchmark=benchmark)
    px = close.ffill()
    cash, qty = float(capital), {}
    pending: list[str] | None = None
    last_signal = None
    navs, expo, trades, rebals = [], [], [], []
    for i in range(start, end + 1):
        prices = px.iloc[i]
        if pending is not None and i > start:
            day = close.index[i].date()
            valid = [s for s in pending if not pd.isna(prices.get(s))]
            equity = cash + sum(q * prices[s] for s, q in qty.items() if not pd.isna(prices.get(s)))
            target = equity / len(valid) if valid else 0.0
            for s in list(qty):
                if s not in valid and not pd.isna(prices.get(s)):
                    val = qty.pop(s) * prices[s]
                    cash += val * (1 - cost_side)
                    trades.append(dict(date=day, symbol=s, side="SELL", value=val, reason="sale de la lista"))
            for s in valid:
                cur = qty.get(s, 0.0) * prices[s]
                if s in qty and target and abs(target - cur) / target <= WEIGHT_BAND:
                    continue
                if cur > target:
                    q = (cur - target) / prices[s]
                    qty[s] -= q
                    cash += (cur - target) * (1 - cost_side)
                    trades.append(dict(date=day, symbol=s, side="SELL", value=cur - target, reason="peso"))
            for s in valid:
                cur = qty.get(s, 0.0) * prices[s]
                if s in qty and target and abs(target - cur) / target <= WEIGHT_BAND:
                    continue
                diff = min(target - cur, cash / (1 + cost_side))
                if diff > 1e-6:
                    qty[s] = qty.get(s, 0.0) + diff / prices[s]
                    cash -= diff * (1 + cost_side)
                    trades.append(dict(date=day, symbol=s, side="BUY", value=diff,
                                       reason="entra a la lista" if cur == 0 else "peso"))
            pending = None
        invested = sum(q * prices[s] for s, q in qty.items() if not pd.isna(prices.get(s)))
        navs.append(cash + invested)
        expo.append(invested / (cash + invested) if cash + invested else 0.0)
        # La señal del último cierre también se registra (se opera al cierre siguiente, fuera de la ventana).
        if last_signal is None or i - last_signal >= HOLD:
            names = list(selections[i]) if selections is not None and i in selections else select_top(scores.iloc[i])
            if names:
                pending = names
                last_signal = i
                rebals.append(dict(signal=close.index[i].date(), names=names))
    nav = pd.Series(navs, index=close.index[start:start + len(navs)])
    run = PortfolioRun(nav, trades, rebals, pd.Series(expo, index=nav.index), dict(qty))
    run.metrics = path_metrics(nav, close[benchmark].iloc[start:start + len(navs)])
    run.metrics.update(trades=len(trades), exposure=float(run.exposure.mean()),
                       costs=float(sum(t["value"] for t in trades) * cost_side))
    return run


def path_metrics(nav: pd.Series, spy: pd.Series) -> dict[str, Any]:
    n = max(len(nav) - 1, 1)

    def stats(s: pd.Series):
        s = s.ffill().dropna()
        tot = float(s.iloc[-1] / s.iloc[0] - 1)
        cagr = (1 + tot) ** (252 / n) - 1 if tot > -1 else None
        return tot, cagr, float((s / s.cummax() - 1).min())

    tot, cagr, dd = stats(nav)
    st, sc, sd = stats(spy)
    return dict(total=tot, cagr=cagr, max_dd=dd, calmar=(cagr / -dd) if cagr is not None and dd < 0 else None,
                spy_total=st, spy_cagr=sc, spy_dd=sd, start=nav.index[0].date(), end=nav.index[-1].date(),
                sessions=n, final=float(nav.iloc[-1]), initial=float(nav.iloc[0]))


def equal_weight_return(close: pd.DataFrame, start: int, end: int, *, benchmark: str = RS_BENCHMARK) -> float | None:
    syms = [c for c in close.columns if c != benchmark and c not in NOT_LONGS]
    a, b = close[syms].iloc[start], close[syms].iloc[end]
    ok = a.notna() & b.notna() & (a > 0)
    return float((b[ok] / a[ok]).mean() - 1) if ok.any() else None


# --------------------------------------------------------------------------- historia y backtest


@dataclass
class History:
    oos: PortfolioRun | None
    seen: PortfolioRun | None
    universe: int


def run_history(close: pd.DataFrame) -> History:
    idx = close.index
    s_oos = max(LOOKBACK + 1, int(idx.searchsorted(pd.Timestamp(OOS_START))))
    e_oos = min(len(idx) - 1, int(idx.searchsorted(pd.Timestamp(OOS_END))))
    oos = simulate(close, s_oos, e_oos) if e_oos - s_oos > HOLD else None
    seen = simulate(close, e_oos, len(idx) - 1) if len(idx) - 1 - e_oos > HOLD else None
    return History(oos, seen, len([c for c in close.columns if c not in NOT_LONGS]))


@dataclass
class BacktestResult:
    run: PortfolioRun
    ew: float | None
    capital: float


def run_backtest(close: pd.DataFrame, *, sessions: int, capital: float) -> BacktestResult:
    end = len(close) - 1
    start = end - sessions
    if start < LOOKBACK + 1:
        raise ValueError(f"historia insuficiente: hacen falta {sessions + LOOKBACK + 1} ruedas")
    run = simulate(close, start, end, capital=capital)
    return BacktestResult(run, equal_weight_return(close, start, end), capital)


# --------------------------------------------------------------------------- papel

PAPER_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS momentum_paper_rebalances (
    id BIGSERIAL PRIMARY KEY,
    owner_chat_id BIGINT NOT NULL DEFAULT 0,
    version TEXT NOT NULL,
    variant TEXT NOT NULL,
    signal_session DATE NOT NULL,
    kind TEXT NOT NULL,
    names JSONB NOT NULL DEFAULT '[]'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_momentum_paper_rebalances
    ON momentum_paper_rebalances(owner_chat_id, version, variant, signal_session, kind);
"""


class PaperStore:
    """Congela cada rebalanceo en papel (la primera captura gana): la lista no se reescribe después."""

    def __init__(self, pool: Any):
        self.pool = pool

    async def load(self, owner_chat_id: int | None) -> dict[date, list[str]]:
        async with self.pool.acquire() as conn:
            await conn.execute(PAPER_SCHEMA_SQL)
            rows = await conn.fetch(
                "SELECT signal_session, names FROM momentum_paper_rebalances "
                "WHERE owner_chat_id = $1 AND version = $2 AND variant = 'A' AND kind = 'rebalanceo' "
                "ORDER BY signal_session", int(owner_chat_id or 0), MOMENTUM_VERSION)
        return {r["signal_session"]: list(r["names"] if isinstance(r["names"], list) else json.loads(r["names"]))
                for r in rows}

    async def save(self, owner_chat_id: int | None, run: PortfolioRun) -> list[date]:
        new: list[date] = []
        async with self.pool.acquire() as conn:
            await conn.execute(PAPER_SCHEMA_SQL)
            for r in run.rebalances:
                res = await conn.execute(
                    "INSERT INTO momentum_paper_rebalances (owner_chat_id, version, variant, signal_session, kind, names) "
                    "VALUES ($1,$2,'A',$3,'rebalanceo',$4::jsonb) ON CONFLICT DO NOTHING",
                    int(owner_chat_id or 0), MOMENTUM_VERSION, r["signal"], json.dumps(r["names"]))
                if str(res).endswith(" 1"):
                    new.append(r["signal"])
        return new


@dataclass
class PaperView:
    as_of: date
    current: list[str]
    previous: list[str]
    run: PortfolioRun | None
    ew: float | None
    spy_since: float | None
    next_rebalance: int | None
    rebalance_today: bool


def paper_view(close: pd.DataFrame, *, frozen: Mapping[date, Sequence[str]], start: date = PAPER_START,
               benchmark: str = RS_BENCHMARK) -> PaperView:
    idx = close.index
    end = len(idx) - 1
    current = select_top(momentum_scores(close, benchmark=benchmark).iloc[end])
    s_pos = int(idx.searchsorted(pd.Timestamp(start)))
    run = ew = spy_since = nxt = None
    today = False
    prev = list(sorted(frozen.items())[-1][1]) if frozen else []
    if s_pos <= end:
        sel = {int(idx.searchsorted(pd.Timestamp(d))): n for d, n in frozen.items()}
        run = simulate(close, s_pos, end, selections=sel)
        if run.rebalances:
            last = run.rebalances[-1]
            last_pos = int(idx.searchsorted(pd.Timestamp(last["signal"])))
            nxt = max(0, HOLD - (end - last_pos))
            today = last["signal"] == idx[end].date()
            if today:
                current = list(last["names"])
                prev = list(run.rebalances[-2]["names"]) if len(run.rebalances) > 1 else prev
        if s_pos < end:
            ew = equal_weight_return(close, s_pos, end)
            spy_since = float(close[benchmark].iat[end] / close[benchmark].iat[s_pos] - 1)
    return PaperView(idx[end].date(), current, prev, run, ew, spy_since, nxt, today)


# --------------------------------------------------------------------------- /backtest buy_gate=MOMENTUM


class MomentumCalendar:
    """Lista de momentum point-in-time para el replay: usa solo ruedas USD anteriores al día del corte."""

    def __init__(self, close: pd.DataFrame, symbol_map: Mapping[str, str] | None = None):
        self.index = pd.DatetimeIndex(close.index)
        scores = momentum_scores(close)
        self._lists = [select_top(scores.iloc[i]) for i in range(len(self.index))]
        self.symbol_map = {str(k).upper(): str(v).upper() for k, v in (symbol_map or {}).items()}
        self.local: dict[str, list[str]] = {}
        for t, s in self.symbol_map.items():
            self.local.setdefault(s, []).append(t)

    def symbol(self, ticker: str) -> str | None:
        t = str(ticker or "").upper().strip()
        return self.symbol_map.get(t) or usd_symbol_for(t, "CEDEAR")[0]

    def list_before(self, day: date) -> list[str]:
        pos = int(self.index.searchsorted(pd.Timestamp(day))) - 1   # última rueda completa antes del corte
        return list(self._lists[pos]) if pos >= 0 else []

    def tickers_before(self, day: date) -> list[str]:
        return [t for s in self.list_before(day) for t in sorted(self.local.get(s, []))]

    @classmethod
    def from_file(cls, path) -> "MomentumCalendar":
        from pathlib import Path

        from src.analysis.buy_triggers import deserialize_panel

        panel, symbols = deserialize_panel(json.loads(Path(path).read_text()))
        return cls(panel["Close"], symbols)


# --------------------------------------------------------------------------- render


def _pct(v: float | None, nd: int = 1) -> str:
    if v is None:
        return "s/d"
    return f"{round(v * 100, nd) + 0.0:+.{nd}f}%".replace(".", ",")


def _money(v: float) -> str:
    return f"{v:,.0f}".replace(",", ".")


def _local(names: Mapping[str, Sequence[str]]):
    from html import escape

    return lambda s: escape((names.get(s) or [s])[0])


def render_paper(view: PaperView, *, names: Mapping[str, Sequence[str]] | None = None, only_changes: bool = False) -> str:
    local = _local(names or {})
    added = [s for s in view.current if view.previous and s not in view.previous]
    removed = [s for s in view.previous if s not in view.current]
    head = "🔔 <b>Momentum · rebalanceo de hoy</b>" if view.rebalance_today else "🚀 <b>Momentum 12-1 · shadow</b>"
    lines = [f"{head} ({MOMENTUM_VERSION}) · cierre {view.as_of.strftime('%d/%m/%Y')}",
             "Regla que pasó fuera de muestra: top 10% por momentum 12-1, igual peso, rebalanceo cada 21 ruedas, sin stops."]
    if view.rebalance_today:
        lines += ["", "<b>Operar al próximo cierre (papel):</b>"]
        if not view.previous:
            lines.append(f"🟢 Comprar (arranque, igual peso): {', '.join(local(s) for s in view.current)}")
        else:
            lines.append("🟢 Comprar: " + (", ".join(local(s) for s in added) or "nada nuevo"))
            lines.append("🔴 Vender: " + (", ".join(local(s) for s in removed) or "nada"))
            lines.append(f"⚖️ Mantener: {len([s for s in view.current if s in view.previous])} papeles (se ajustan si se desvían &gt;25%)")
    else:
        lines += ["", f"<b>Lista hoy</b> (n={len(view.current)}): " + ", ".join(("🆕" if s in added else "") + local(s) for s in view.current)]
        if removed:
            lines.append("Saldrían en el próximo rebalanceo: " + ", ".join(local(s) for s in removed))
    lines.append("")
    if view.run is None:
        lines.append(f"Papel: arranca con la señal del cierre del {PAPER_START.strftime('%d/%m/%Y')}.")
    else:
        m = view.run.metrics
        lines.append(f"<b>Papel desde {m['start'].strftime('%d/%m/%Y')}</b> (4M desde efectivo, 0,75% por lado): "
                     f"{_pct(m['total'])} · caída máx. {_pct(m['max_dd'])} · SPY {_pct(view.spy_since)} · igual peso {_pct(view.ew)}")
        if view.next_rebalance is not None and not view.rebalance_today:
            lines.append(f"Próximo rebalanceo: en {view.next_rebalance} ruedas.")
    lines.append("Shadow en papel: no son órdenes ni cambian el planner.")
    return fit_lines(lines)


def render_history(h: History) -> str:
    lines = [f"📚 <b>Momentum 12-1 · historia</b> ({MOMENTUM_VERSION}) · universo n={h.universe}",
             "Igual peso · rebalanceo 21 ruedas · 0,75% por lado · NAV diario · sin stops"]
    for title, r in (("Fuera de muestra 2017–2022", h.oos), ("Ya visto 2022 →", h.seen)):
        lines.append("")
        if r is None:
            lines.append(f"<b>{title}</b>: sin historia")
            continue
        m = r.metrics
        lines += [f"<b>{title}</b> {m['start'].strftime('%m/%Y')} → {m['end'].strftime('%m/%Y')}",
                  f"• Momentum: {_pct(m['total'], 0)} (anual {_pct(m['cagr'])}) · caída máx. {_pct(m['max_dd'])} · {m['trades']} operaciones",
                  f"• SPY: {_pct(m['spy_total'], 0)} (anual {_pct(m['spy_cagr'])}) · caída máx. {_pct(m['spy_dd'])}"]
    lines += ["", "Universo = radar actual (sesgo de supervivencia). Investigación: no cambia planes ni órdenes."]
    return fit_lines(lines)


def render_backtest(bt: BacktestResult, *, names: Mapping[str, Sequence[str]] | None = None,
                    export_dir: str | None = None) -> str:
    local = _local(names or {})
    m = bt.run.metrics
    hold = sorted(bt.run.holdings, key=lambda s: -bt.run.holdings[s])
    lines = [f"🧪 <b>Backtest momentum</b> ({MOMENTUM_VERSION}) · {m['sessions']} ruedas desde efectivo",
             f"{m['start'].strftime('%d/%m/%Y')} → {m['end'].strftime('%d/%m/%Y')} · capital {_money(bt.capital)} (ARS a CCL constante; USD sobre el subyacente)",
             "",
             f"<b>Neto: {_pct(m['total'])}</b> → {_money(m['final'])} (resultado {_money(m['final'] - bt.capital)})",
             f"SPY {_pct(m['spy_total'])} · igual peso del universo {_pct(bt.ew)} · caída máx. {_pct(m['max_dd'])} (SPY {_pct(m['spy_dd'])})",
             f"{m['trades']} operaciones · costos {_money(m['costs'])} · exposición media {m['exposure'] * 100:.0f}% · {len(bt.run.rebalances)} rebalanceos",
             "Abiertas al final: " + (", ".join(local(s) for s in hold) or "ninguna"),
             "",
             "Señal con el cierre: correrlo 3 veces por día no cambia la regla (rebalancea cada 21 ruedas).",
             "Universo = radar actual (sesgo de supervivencia). Sin CCL, spread ni liquidez real."]
    if export_dir:
        from html import escape
        lines.append(f"CSV: <code>{escape(export_dir)}</code>")
    lines.append("Investigación: no cambia planes ni órdenes.")
    return fit_lines(lines)
