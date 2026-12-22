"""Pausa de thesis y learning (22/12/2026): nada muestra pronósticos viejos como actuales."""

import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from scripts import run_opportunity, run_thesis_shadow
from src.analysis.thesis_shadow import MAX_AS_OF_LAG_DAYS, is_stale_forecast

NOW = datetime(2026, 12, 21, 20, 0, tzinfo=timezone.utc)


def test_forecast_is_stale_only_after_the_allowed_lag():
    assert not is_stale_forecast(NOW, now=NOW)
    assert not is_stale_forecast(NOW - timedelta(days=MAX_AS_OF_LAG_DAYS), now=NOW)
    assert is_stale_forecast(NOW - timedelta(days=MAX_AS_OF_LAG_DAYS + 1), now=NOW)
    assert is_stale_forecast(datetime(2026, 12, 4, tzinfo=timezone.utc), now=NOW)


def _load(monkeypatch, rows):
    class Conn:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return None

        async def fetch(self, *args):
            return rows

    class Db:
        def __init__(self, url):
            pass

        async def connect(self):
            return None

        async def close(self):
            return None

        async def get_pool(self):
            return SimpleNamespace(acquire=Conn)

    monkeypatch.setattr(run_opportunity, "PortfolioDatabase", Db)
    cfg = SimpleNamespace(database=SimpleNamespace(url="x"))
    return asyncio.run(run_opportunity._load_latest_shadow_contexts(cfg, ["MU", "NU"], owner_chat_id=1))


def test_radar_drops_old_forecasts_and_keeps_current_ones(monkeypatch):
    now = datetime.now(timezone.utc)
    rows = [
        {"ticker": "MU", "as_of_ts": now - timedelta(days=17), "expected_return_20": 0.1},
        {"ticker": "NU", "as_of_ts": now - timedelta(days=1), "expected_return_20": 0.1},
    ]

    assert set(_load(monkeypatch, rows)) == {"NU"}


@pytest.mark.parametrize("days, expected", [(1, ""), (17, "Shadow en pausa")])
def test_shadow_command_says_when_the_last_run_is_old(days, expected):
    notice = run_thesis_shadow.stale_notice([SimpleNamespace(as_of_ts=NOW - timedelta(days=days))], now=NOW)

    assert (expected in notice) if expected else notice == ""


def test_shadow_command_without_runs_has_no_notice():
    assert run_thesis_shadow.stale_notice([], now=NOW) == ""


def test_thesis_and_learning_are_paused_unless_the_environment_turns_them_on():
    import os
    import subprocess
    import sys

    code = "from src.scheduler import runner as r; print(r.THESIS_SHADOW_ENABLED, r.LEARNING_SHADOW_ENABLED)"
    env = {k: v for k, v in os.environ.items() if k not in ("THESIS_SHADOW_ENABLED", "LEARNING_SHADOW_ENABLED")}

    def flags(extra):
        out = subprocess.run([sys.executable, "-c", code], env={**env, **extra}, capture_output=True, text=True,
                             check=True, cwd=run_thesis_shadow.os.path.dirname(run_thesis_shadow.__file__) + "/..")
        return out.stdout.split()[-2:]

    assert flags({}) == ["False", "False"]
    assert flags({"THESIS_SHADOW_ENABLED": "true", "LEARNING_SHADOW_ENABLED": "true"}) == ["True", "True"]
