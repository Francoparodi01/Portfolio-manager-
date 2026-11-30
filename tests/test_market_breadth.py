"""Tests deterministas (sin red ni DB) de /amplitud."""
from __future__ import annotations

import asyncio
from datetime import date, datetime, timezone
import json
from pathlib import Path
import re

import numpy as np
import pandas as pd
import pytest

from src.analysis import market_breadth as mb
from src.analysis.market_breadth import (
    GREEN,
    NO_LIGHT,
    RED,
    YELLOW,
    Breadth,
    MarketBreadthStore,
    compute_breadth,
    render_breadth_report,
    traffic_light,
)
from src.core.telegram_format import validate_telegram_html

ROOT = Path(__file__).resolve().parents[1]
SESSIONS = 260


def _fixture():
    idx = pd.bdate_range("2025-11-03", periods=SESSIONS)
    t = np.arange(SESSIONS, dtype=float)
    closes = {"SPY": 500 + t}
    for i in range(20):                        # 20 en tendencia alcista: sobre SMA50 y EMA200
        closes[f"UP{i:02d}"] = 50 + (i + 1) * 0.1 * t
    for i in range(10):                        # 10 en tendencia bajista: debajo de ambas
        closes[f"DN{i:02d}"] = 200 - (i + 1) * 0.05 * t
    closes = pd.DataFrame(closes, index=idx)
    closes.loc[: idx[-61], "UP19"] = np.nan    # 60 cierres: cuenta en SMA50, no en EMA200
    closes["STALE"] = 100 + t
    closes.loc[idx[-1], "STALE"] = np.nan      # sin cierre en la última rueda: fuera de todo
    volumes = pd.DataFrame(1000.0, index=idx, columns=closes.columns)
    volumes.loc[idx[-1], ["UP00", "UP01", "DN00"]] = 2000.0   # > 1,5×
    volumes.loc[idx[-1], "UP02"] = 1500.0                     # = 1,5×: no es inusual
    return closes, volumes


def _breadth(**kw) -> Breadth:
    base = dict(as_of=date(2026, 11, 27), universe_count=100, n_sma50=100, above_sma50=60,
                n_ema200=100, above_ema200=70, n_rs=100, rs_strong=30, n_volume=100, unusual_volume=5)
    base.update(kw)
    return Breadth(**base)


# ---------------------------------------------------------------- cálculo


def test_compute_breadth_counts_and_denominators():
    closes, volumes = _fixture()
    b = compute_breadth(closes, volumes, symbols=list(closes.columns))
    assert b.as_of == closes.index[-1].date()
    assert b.universe_count == 31                       # sin SPY
    assert (b.n_sma50, b.above_sma50) == (30, 20)       # STALE afuera
    assert (b.n_ema200, b.above_ema200) == (29, 19)     # UP19 sin 200 cierres
    assert b.pct_above_sma50 == pytest.approx(20 / 30 * 100)
    assert (b.n_volume, b.unusual_volume) == (30, 3)
    assert b.leaders_volume == ("DN00", "UP00", "UP01")
    assert b.n_rs == 29                                  # UP19 (<63 ruedas) y STALE sin RS
    assert b.rs_strong == 9                              # percentil > 70 con n=29: rangos 21..29


def test_rs_strong_matches_relative_strength_module():
    from src.analysis.relative_strength import compute_rs_panel

    closes, volumes = _fixture()
    b = compute_breadth(closes, volumes, symbols=list(closes.columns))
    panel = compute_rs_panel(closes.reindex(closes["SPY"].dropna().index))
    expected = [s.rs for s in panel.by_symbol.values() if s.rs is not None]
    assert b.n_rs == len(expected)
    assert b.rs_strong == sum(v > mb.RS_STRONG_THRESHOLD for v in expected)


def test_compute_breadth_without_volume_and_small_universe():
    closes, _ = _fixture()
    small = closes[["SPY", "UP00", "DN00"]]
    b = compute_breadth(small, None, symbols=["UP00", "DN00"])
    assert b.n_volume == 0 and b.unusual_volume == 0
    assert b.pct_above_sma50 is None and b.pct_above_ema200 is None
    assert traffic_light(b, vix=15, regime="neutral")[0] == NO_LIGHT


def test_compute_breadth_is_deterministic():
    closes, volumes = _fixture()
    assert compute_breadth(closes, volumes, symbols=closes.columns) == compute_breadth(closes, volumes, symbols=closes.columns)


# ---------------------------------------------------------------- semáforo


@pytest.mark.parametrize(
    ("kw", "vix", "regime", "expected"),
    [
        ({}, 15.0, "neutral", GREEN),
        ({}, 22.0, "neutral", YELLOW),                         # VIX entre 20 y 28
        ({}, 15.0, "risk_off", YELLOW),
        ({"above_ema200": 50}, 15.0, "neutral", YELLOW),
        ({"above_ema200": 39}, 15.0, "neutral", RED),
        ({"above_sma50": 29}, 15.0, "neutral", RED),
        ({}, 28.5, "neutral", RED),
        ({}, None, "neutral", YELLOW),                         # sin VIX no hay verde
        ({"above_sma50": 10}, None, None, RED),                # rojo no necesita VIX
        ({"above_ema200": 60, "above_sma50": 50}, 20.0, "neutral", GREEN),   # bordes inclusivos
        ({"above_ema200": 40, "above_sma50": 30}, 28.0, "neutral", YELLOW),  # bordes del rojo
    ],
)
def test_traffic_light_rules(kw, vix, regime, expected):
    light, reasons = traffic_light(_breadth(**kw), vix=vix, regime=regime)
    assert light == expected and reasons


def test_traffic_light_reasons_name_missing_data():
    light, reasons = traffic_light(_breadth(), vix=None, regime=None)
    assert light == YELLOW and "sin VIX" in reasons and "sin régimen" in reasons


def test_light_thresholds_are_named_constants():
    assert (mb.GREEN_MIN_PCT_EMA200, mb.GREEN_MIN_PCT_SMA50, mb.GREEN_MAX_VIX) == (60.0, 50.0, 20.0)
    assert (mb.RED_MAX_PCT_EMA200, mb.RED_MAX_PCT_SMA50, mb.RED_MIN_VIX) == (40.0, 30.0, 28.0)
    assert (mb.VOLUME_UNUSUAL_MULTIPLE, mb.VOLUME_AVG_SESSIONS, mb.RS_STRONG_THRESHOLD) == (1.5, 20, 70.0)


# ---------------------------------------------------------------- Telegram


def test_render_breadth_report_html_length_and_disclaimer():
    b = _breadth(leaders_volume=("A<B", "NVDA"))
    light, reasons = traffic_light(b, vix=22.0, regime="neutral")
    text = render_breadth_report(b, vix=22.0, regime="neu<tral", light=light, reasons=reasons, saved=1)
    assert len(text) < 4096
    assert "Semáforo: amarillo" in text and "VIX 22,0 &gt; 20" in text
    assert "Sobre SMA50: <b>60%</b> (60/100)" in text and "RS &gt; 70: <b>30</b> de 100" in text
    assert "1,5×" in text and "A&lt;B" in text and "neu&lt;tral" in text
    assert "Reglas del semáforo" in text and "Lectura, no recomendación; no cambia planes." in text
    ok, errors = validate_telegram_html(text)
    assert ok, errors


def test_render_without_data():
    b = _breadth(n_sma50=3, above_sma50=1, n_ema200=3, above_ema200=1, as_of=None)
    light, reasons = traffic_light(b, vix=None, regime=None)
    text = render_breadth_report(b, vix=None, regime=None, light=light, reasons=reasons)
    assert "sin semáforo" in text and "s/d (n=3)" in text and "VIX s/d" in text
    assert validate_telegram_html(text)[0]


# ---------------------------------------------------------------- ledger


class _Pool:
    def __init__(self):
        self.log = []

    def acquire(self):
        log = self.log

        class _Conn:
            async def execute(self, sql, *args):
                log.append((sql, args))
                return "INSERT 0 1"

        class _Ctx:
            async def __aenter__(self):
                return _Conn()

            async def __aexit__(self, *exc):
                return False

        return _Ctx()


def test_store_saves_one_additive_row_per_session():
    pool = _Pool()
    b = _breadth()
    light, reasons = traffic_light(b, vix=None, regime=None)
    result = asyncio.run(
        MarketBreadthStore(pool).save(
            owner_chat_id=None, captured_at=datetime(2026, 11, 30, 2, 30, tzinfo=timezone.utc),
            breadth=b, vix=None, regime=None, light=light, reasons=reasons,
        )
    )
    assert result == {"inserted": 1, "session": date(2026, 11, 29), "as_of": date(2026, 11, 27)}
    sql, args = [x for x in pool.log if "INSERT INTO market_breadth_daily" in x[0]][0]
    assert "ON CONFLICT (owner_chat_id, as_of_session, protocol_version) DO NOTHING" in sql
    assert args[3] == date(2026, 11, 27)
    assert args[16] is None and args[17] is None and args[18] == YELLOW   # VIX/régimen NULL, no inventados
    assert json.loads(args[19]) == reasons and "&lt;" not in args[19]
    assert all("decision_log" not in s for s, _ in pool.log)


def test_store_skips_when_there_is_no_close_date():
    pool = _Pool()
    b = _breadth(as_of=None)
    res = asyncio.run(MarketBreadthStore(pool).save(
        owner_chat_id=1, captured_at=datetime(2026, 11, 30, tzinfo=timezone.utc),
        breadth=b, vix=None, regime=None, light=NO_LIGHT, reasons=[]))
    assert res == {"inserted": 0, "session": None, "as_of": None} and pool.log == []


def test_schema_additive_and_read_only_sources():
    sql = mb.BREADTH_SCHEMA_SQL
    assert "CREATE TABLE IF NOT EXISTS market_breadth_daily" in sql
    assert "UNIQUE (" not in sql
    assert "CREATE UNIQUE INDEX IF NOT EXISTS uq_market_breadth_daily_close ON market_breadth_daily(owner_chat_id, as_of_session, protocol_version)" in sql
    assert re.search(r"DROP\s+(TABLE|COLUMN|INDEX)|DELETE\s+FROM|TRUNCATE", sql, re.I) is None
    pglast = pytest.importorskip("pglast")
    assert len(pglast.parse_sql(sql)) == 4
    for path in ("src/analysis/market_breadth.py", "scripts/run_market_breadth.py"):
        text = (ROOT / path).read_text(encoding="utf-8")
        assert re.search(r"(INTO|UPDATE|FROM|JOIN|TABLE)\s+decision_log", text, re.I) is None


# ---------------------------------------------------------------- bot


def test_bot_registers_amplitud_and_keeps_mercado():
    import scripts.telegram_bot as bot

    assert callable(bot.market_breadth_handler)
    visible = {c for c, _ in bot.BOT_COMMAND_SPECS}
    assert "amplitud" not in visible and "mercado" in visible
    help_text = bot.help_text()
    assert "<code>/amplitud</code>" in help_text and len(help_text) < 4096
    source = (ROOT / "scripts/telegram_bot.py").read_text(encoding="utf-8")
    assert 'CommandHandler("amplitud",' in source
    assert 'CommandHandler("mercado",          market_context_handler)' in source


# ---------------------------------------------------------------- job diario (flag apagado por defecto)


def test_market_breadth_job_flag_defaults_off():
    source = (ROOT / "src/scheduler/runner.py").read_text(encoding="utf-8")
    assert 'os.getenv("MARKET_BREADTH_LEDGER_ENABLED", "false")' in source


def test_market_breadth_job_skips_when_disabled(monkeypatch):
    from src.scheduler import runner

    async def boom(*a, **k):
        raise AssertionError("no debería lanzar el script")

    monkeypatch.setattr(runner, "MARKET_BREADTH_LEDGER_ENABLED", False)
    monkeypatch.setattr(runner.asyncio, "create_subprocess_exec", boom)
    asyncio.run(runner.run_market_breadth_job())


def test_market_breadth_job_runs_script_without_telegram(monkeypatch):
    from src.scheduler import runner

    calls = []

    class _Proc:
        returncode = 0

        async def communicate(self):
            return b"", b""

    async def fake_exec(*cmd, **kw):
        calls.append(cmd)
        return _Proc()

    monkeypatch.setattr(runner, "MARKET_BREADTH_LEDGER_ENABLED", True)
    monkeypatch.setattr(runner, "_is_business_day", lambda *a, **k: True)
    monkeypatch.setattr(runner.asyncio, "create_subprocess_exec", fake_exec)
    asyncio.run(runner.run_market_breadth_job())
    assert len(calls) == 1 and calls[0][1:] == ("scripts/run_market_breadth.py", "--no-telegram")
