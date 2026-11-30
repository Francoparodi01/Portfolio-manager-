"""/semana: scorecard del top 10 semanal del radar contra SPY, desde el Discovery Ledger.

Solo lectura: lee radar_discovery_runs / _snapshots / _outcomes; no escribe nada,
no toca decision_log, scoring, planes ni el Radar operativo.

Definición (determinista):
- Semana = lunes a viernes de `captured_session` (ART).
- Top 10 de la semana = `rank_position` 1..10 de la última corrida de esa semana,
  para la versión de scoring vigente (no se mezclan versiones), sin controles SPY/QQQ.
- Resultado en la semana siguiente = outcome a 5 ruedas del Ledger: `forward_return`
  y `excess_vs_spy` (SPY CEDEAR de la misma corrida, precios Cocos en ARS; el CCL se
  compensa en el exceso). Bruto: los costos teóricos se informan aparte.
- Calidad: se excluyen filas con precio MISSING o *_STALE (misma regla del Ledger).
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from html import escape
from statistics import median
from typing import Any, Mapping, Sequence

from src.analysis.radar_discovery import (
    BENCHMARK_TICKERS,
    DEFAULT_THEORETICAL_COST_BPS,
    _quality_is_comparable,
)

WEEKLY_TOP_N = 10
WEEKLY_HORIZON_SESSIONS = 5
MIN_SAMPLE = 30
DISCLAIMER = "Lectura, no recomendación; no cambia planes."

WEEKLY_ROWS_SQL = """
WITH weekly AS (
    SELECT DISTINCT ON (date_trunc('week', r.captured_session))
           r.run_id,
           date_trunc('week', r.captured_session)::date AS week_start,
           r.captured_session
    FROM radar_discovery_runs r
    WHERE r.scoring_version = $1
      AND ($2::bigint IS NULL OR r.owner_chat_id = $2)
    ORDER BY date_trunc('week', r.captured_session), r.captured_session DESC, r.captured_at DESC
)
SELECT w.week_start, w.captured_session, s.ticker, s.rank_position, s.price_quality_flag,
       o.forward_return, o.spy_benchmark_return, o.excess_vs_spy
FROM weekly w
JOIN radar_discovery_snapshots s ON s.run_id = w.run_id
LEFT JOIN radar_discovery_outcomes o
       ON o.snapshot_id = s.id AND o.horizon_sessions = $3
WHERE s.rank_position IS NOT NULL
  AND s.rank_position <= $4
  AND s.ticker <> ALL($5::text[])
ORDER BY w.week_start, s.rank_position
"""


@dataclass(frozen=True)
class PickResult:
    week_start: date
    captured_session: date
    ticker: str
    rank_position: int
    forward_return: float | None
    spy_return: float | None
    excess_vs_spy: float | None
    comparable: bool

    @property
    def resolved(self) -> bool:
        return self.comparable and self.forward_return is not None and self.excess_vs_spy is not None


@dataclass(frozen=True)
class Stats:
    n: int
    weeks: int
    median_return: float | None
    median_excess: float | None
    pct_positive: float | None
    pct_beat_spy: float | None

    @property
    def small_sample(self) -> bool:
        return self.n < MIN_SAMPLE


@dataclass(frozen=True)
class Scorecard:
    scoring_version: str | None
    last_week: tuple[PickResult, ...]
    last_week_stats: Stats | None
    pending_week: date | None
    cumulative: Stats


def _f(value: Any) -> float | None:
    return None if value is None else float(value)


def rows_to_picks(rows: Sequence[Mapping[str, Any]]) -> list[PickResult]:
    out = []
    for r in rows:
        fwd, spy, exc = _f(r.get("forward_return")), _f(r.get("spy_benchmark_return")), _f(r.get("excess_vs_spy"))
        out.append(
            PickResult(
                week_start=r["week_start"],
                captured_session=r["captured_session"],
                ticker=str(r["ticker"]).upper(),
                rank_position=int(r["rank_position"]),
                forward_return=fwd,
                spy_return=spy,
                excess_vs_spy=exc,
                comparable=_quality_is_comparable(r.get("price_quality_flag")),
            )
        )
    return out


def stats_for(picks: Sequence[PickResult]) -> Stats:
    done = [p for p in picks if p.resolved]
    n = len(done)
    if not n:
        return Stats(0, 0, None, None, None, None)
    return Stats(
        n=n,
        weeks=len({p.week_start for p in done}),
        median_return=median(p.forward_return for p in done),
        median_excess=median(p.excess_vs_spy for p in done),
        pct_positive=sum(p.forward_return > 0 for p in done) / n * 100.0,
        pct_beat_spy=sum(p.excess_vs_spy > 0 for p in done) / n * 100.0,
    )


def build_scorecard(picks: Sequence[PickResult], *, scoring_version: str | None) -> Scorecard:
    """Semana anterior = la más reciente con todo el top comparable resuelto a 5 ruedas.

    El acumulado usa solo semanas completas, para no sesgar con semanas a medio resolver.
    """
    by_week: dict[date, list[PickResult]] = {}
    for p in picks:
        by_week.setdefault(p.week_start, []).append(p)
    complete = sorted(
        w for w, items in by_week.items()
        if any(p.comparable for p in items) and all(p.resolved for p in items if p.comparable)
    )
    pending = sorted(w for w in by_week if w not in complete)
    last = complete[-1] if complete else None
    last_items = tuple(sorted(by_week.get(last, []), key=lambda p: p.rank_position)) if last else ()
    cumulative = stats_for([p for w in complete for p in by_week[w]])
    return Scorecard(
        scoring_version=scoring_version,
        last_week=last_items,
        last_week_stats=stats_for(last_items) if last_items else None,
        pending_week=pending[-1] if pending and (last is None or pending[-1] > last) else None,
        cumulative=cumulative,
    )


async def load_weekly_picks(pool: Any, *, owner_chat_id: int | None) -> tuple[str | None, list[PickResult]]:
    async with pool.acquire() as conn:
        exists = await conn.fetchval("SELECT to_regclass('public.radar_discovery_outcomes') IS NOT NULL")
        if not exists:
            return None, []
        version = await conn.fetchval(
            """
            SELECT scoring_version FROM radar_discovery_runs
            WHERE ($1::bigint IS NULL OR owner_chat_id = $1)
            ORDER BY captured_at DESC LIMIT 1
            """,
            owner_chat_id,
        )
        if version is None:
            return None, []
        rows = await conn.fetch(
            WEEKLY_ROWS_SQL,
            version,
            owner_chat_id,
            WEEKLY_HORIZON_SESSIONS,
            WEEKLY_TOP_N,
            sorted(BENCHMARK_TICKERS),
        )
    return str(version), rows_to_picks([dict(r) for r in rows])


# --------------------------------------------------------------------------- Telegram


def _pp(value: float | None, *, signed: bool = True) -> str:
    if value is None:
        return "s/d"
    txt = f"{value * 100:+.1f}%" if signed else f"{value * 100:.1f}%"
    return txt.replace(".", ",")


def _share(value: float | None) -> str:
    return "s/d" if value is None else f"{value:.0f}%"


def _stats_lines(s: Stats) -> list[str]:
    cost = DEFAULT_THEORETICAL_COST_BPS / 10000.0
    net = None if s.median_excess is None else s.median_excess - cost
    return [
        f"• n={s.n} posiciones en {s.weeks} semanas",
        f"• Mediana: {_pp(s.median_return)} · vs SPY {_pp(s.median_excess)} "
        f"(neto de {DEFAULT_THEORETICAL_COST_BPS} pb: {_pp(net)})",
        f"• Positivas: {_share(s.pct_positive)} · le ganan a SPY: {_share(s.pct_beat_spy)}",
    ]


def render_scorecard(card: Scorecard) -> str:
    lines = ["<b>🗓️ Scorecard semanal del radar</b>"]
    lines.append(
        f"<i>Top {WEEKLY_TOP_N} de la última corrida de cada semana vs SPY, {WEEKLY_HORIZON_SESSIONS} ruedas después · "
        f"versión {escape(card.scoring_version or 's/d')}</i>"
    )
    if card.last_week:
        first = card.last_week[0]
        lines += ["", f"<b>Semana del {first.week_start:%d/%m}</b> (corrida {first.captured_session:%d/%m})"]
        for p in card.last_week:
            if p.resolved:
                mark = "✅" if p.excess_vs_spy > 0 else "❌"
                lines.append(f"{p.rank_position}. <b>{escape(p.ticker)}</b> {_pp(p.forward_return)} · vs SPY {_pp(p.excess_vs_spy)} {mark}")
            else:
                lines.append(f"{p.rank_position}. <b>{escape(p.ticker)}</b> excluida (precio no comparable)")
        spy = next((p.spy_return for p in card.last_week if p.spy_return is not None), None)
        lines.append(f"<i>SPY en esa ventana: {_pp(spy)}</i>")
        if card.last_week_stats:
            lines += _stats_lines(card.last_week_stats)
    else:
        lines += ["", "Todavía no hay una semana con el top 10 resuelto a 5 ruedas."]
    if card.pending_week:
        lines.append(f"<i>Semana del {card.pending_week:%d/%m}: outcomes a 5 ruedas pendientes.</i>")
    c = card.cumulative
    lines += ["", "<b>Acumulado histórico</b>"]
    if c.n:
        lines += _stats_lines(c)
        if c.small_sample:
            lines.append(f"⚠️ <b>Muestra chica</b> (n &lt; {MIN_SAMPLE}): no alcanza para sacar conclusiones.")
    else:
        lines.append("Sin semanas completas todavía.")
    lines += [
        "",
        "<i>Retornos brutos en precios Cocos (ARS); el exceso vs SPY CEDEAR compensa el CCL.</i>",
        f"<i>{DISCLAIMER}</i>",
    ]
    return "\n".join(lines)  # top 10 acotado: siempre entra en un mensaje (ver tests)
