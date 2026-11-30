"""Tests deterministas (sin red ni DB) de /semana."""
from __future__ import annotations

import asyncio
from datetime import date, timedelta
from pathlib import Path
import re

import pytest

from src.analysis.weekly_scorecard import (
    WEEKLY_ROWS_SQL,
    build_scorecard,
    load_weekly_picks,
    render_scorecard,
    rows_to_picks,
    stats_for,
)
from src.core.telegram_format import validate_telegram_html

ROOT = Path(__file__).resolve().parents[1]


def _week(start: date, rets, spy=0.01, quality="OK", resolved=True):
    rows = []
    for i, r in enumerate(rets, start=1):
        rows.append({
            "week_start": start,
            "captured_session": start + timedelta(days=4),
            "ticker": f"T{i}",
            "rank_position": i,
            "price_quality_flag": quality,
            "forward_return": r if resolved else None,
            "spy_benchmark_return": spy if resolved else None,
            "excess_vs_spy": (r - spy) if resolved else None,
        })
    return rows


W1, W2, W3 = date(2026, 11, 9), date(2026, 11, 16), date(2026, 11, 23)


def test_stats_median_and_shares():
    picks = rows_to_picks(_week(W1, [0.05, -0.02, 0.01, 0.03], spy=0.01))
    s = stats_for(picks)
    assert (s.n, s.weeks) == (4, 1)
    assert s.median_return == pytest.approx(0.02)
    assert s.median_excess == pytest.approx(0.01)
    assert s.pct_positive == pytest.approx(75.0)
    assert s.pct_beat_spy == pytest.approx(50.0)     # 0.01 vs 0.01 no le gana
    assert s.small_sample


def test_scorecard_uses_latest_complete_week_and_flags_pending():
    rows = _week(W1, [0.01] * 10) + _week(W2, [0.02 * (i % 3 - 1) for i in range(10)]) + _week(W3, [0.0] * 10, resolved=False)
    card = build_scorecard(rows_to_picks(rows), scoring_version="v1")
    assert card.last_week[0].week_start == W2 and len(card.last_week) == 10
    assert card.pending_week == W3
    assert card.cumulative.n == 20 and card.cumulative.weeks == 2   # la semana pendiente no entra


def test_partially_resolved_week_is_not_complete():
    rows = _week(W1, [0.01] * 10) + _week(W2, [0.01] * 9)
    rows += _week(W2, [0.0], resolved=False)[:1]
    rows[-1]["rank_position"] = 10
    card = build_scorecard(rows_to_picks(rows), scoring_version="v1")
    assert card.last_week[0].week_start == W1 and card.pending_week == W2


def test_non_comparable_prices_are_excluded_not_counted():
    rows = _week(W1, [0.01] * 9) + _week(W1, [0.5], quality="COCOS_STALE")
    rows[-1]["rank_position"] = 10
    card = build_scorecard(rows_to_picks(rows), scoring_version="v1")
    assert card.cumulative.n == 9 and card.last_week_stats.n == 9
    assert "excluida (precio no comparable)" in render_scorecard(card)


def test_empty_ledger_renders_without_inventing():
    text = render_scorecard(build_scorecard([], scoring_version=None))
    assert "Todavía no hay una semana" in text and "Sin semanas completas" in text
    assert validate_telegram_html(text)[0]


def test_render_small_sample_warning_html_and_length():
    rows = _week(W2, [0.03, -0.01, 0.02, 0.0, 0.04, -0.03, 0.01, 0.02, 0.05, -0.02], spy=0.007)
    for r in rows:
        r["ticker"] = "X<Y" + "Z" * 20
    text = render_scorecard(build_scorecard(rows_to_picks(rows), scoring_version="ver<1>"))
    assert len(text) < 4096
    assert "Muestra chica" in text and "n &lt; 30" in text
    assert "X&lt;Y" in text and "ver&lt;1&gt;" in text and "<Y" not in text
    assert "SPY en esa ventana: +0,7%" in text and "neto de 75 pb" in text
    assert "Lectura, no recomendación; no cambia planes." in text
    ok, errors = validate_telegram_html(text)
    assert ok, errors


def test_large_sample_has_no_warning():
    rows = []
    for k in range(4):
        rows += _week(W1 + timedelta(weeks=k), [0.01] * 10)
    card = build_scorecard(rows_to_picks(rows), scoring_version="v1")
    assert card.cumulative.n == 40 and not card.cumulative.small_sample
    assert "Muestra chica" not in render_scorecard(card)


# ---------------------------------------------------------------- lectura del Ledger


class _Pool:
    def __init__(self, rows):
        self.rows, self.log = rows, []

    def acquire(self):
        pool = self

        class _Conn:
            async def fetchval(self, sql, *args):
                pool.log.append((sql, args))
                return True if "to_regclass" in sql else "radar-v9"

            async def fetch(self, sql, *args):
                pool.log.append((sql, args))
                return pool.rows

        class _Ctx:
            async def __aenter__(self):
                return _Conn()

            async def __aexit__(self, *exc):
                return False

        return _Ctx()


def test_load_weekly_picks_filters_version_top10_horizon5_and_controls():
    pool = _Pool(_week(W1, [0.01] * 3))
    version, picks = asyncio.run(load_weekly_picks(pool, owner_chat_id=7))
    assert version == "radar-v9" and len(picks) == 3
    sql, args = pool.log[-1]
    assert sql == WEEKLY_ROWS_SQL
    assert args == ("radar-v9", 7, 5, 10, ["QQQ", "SPY"])
    assert all(re.search(r"\b(INSERT|UPDATE|DELETE|DROP|ALTER)\b", s, re.I) is None for s, _ in pool.log)


def test_weekly_sql_takes_last_run_of_each_week():
    sql = " ".join(WEEKLY_ROWS_SQL.split())
    assert "DISTINCT ON (date_trunc('week', r.captured_session))" in sql
    assert "ORDER BY date_trunc('week', r.captured_session), r.captured_session DESC, r.captured_at DESC" in sql
    assert "o.horizon_sessions = $3" in sql and "s.rank_position <= $4" in sql


def test_sources_are_read_only():
    for path in ("src/analysis/weekly_scorecard.py", "scripts/run_weekly_scorecard.py"):
        text = (ROOT / path).read_text(encoding="utf-8")
        assert re.search(r"(INTO|UPDATE|FROM|JOIN|TABLE)\s+decision_log", text, re.I) is None
        assert re.search(r"\b(INSERT INTO|UPDATE \w+ SET|DELETE FROM)\b", text) is None


# ---------------------------------------------------------------- bot y job


def test_bot_registers_semana_outside_native_menu():
    import scripts.telegram_bot as bot

    assert callable(bot.weekly_scorecard_handler)
    assert "semana" not in {c for c, _ in bot.BOT_COMMAND_SPECS}
    assert "<code>/semana</code>" in bot.help_text() and len(bot.help_text()) < 4096
    assert 'CommandHandler("semana",' in (ROOT / "scripts/telegram_bot.py").read_text(encoding="utf-8")


def test_weekly_job_flag_defaults_off_and_runs_after_outcomes():
    source = (ROOT / "src/scheduler/runner.py").read_text(encoding="utf-8")
    assert 'os.getenv("WEEKLY_RADAR_SCORECARD_ENABLED", "false")' in source
    assert 'CronTrigger(day_of_week="fri", hour=21, minute=50, timezone=TIMEZONE)' in source


def test_weekly_job_skips_when_disabled_and_sends_when_enabled(monkeypatch):
    from src.scheduler import runner

    calls = []

    class _Proc:
        returncode = 0

        async def communicate(self):
            return b"", b""

    async def fake_exec(*cmd, **kw):
        calls.append(cmd)
        return _Proc()

    monkeypatch.setattr(runner.asyncio, "create_subprocess_exec", fake_exec)
    monkeypatch.setattr(runner, "WEEKLY_RADAR_SCORECARD_ENABLED", False)
    asyncio.run(runner.run_weekly_scorecard_job())
    assert calls == []
    monkeypatch.setattr(runner, "WEEKLY_RADAR_SCORECARD_ENABLED", True)
    asyncio.run(runner.run_weekly_scorecard_job())
    assert calls[0][1:] == ("scripts/run_weekly_scorecard.py",)   # sin --no-telegram: envía el mensaje
