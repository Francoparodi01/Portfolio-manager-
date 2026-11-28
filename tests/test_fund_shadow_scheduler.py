"""Cableado del fondo sombra en el scheduler y el bot: apagado por defecto y sin tocar el menú principal."""
from __future__ import annotations

import asyncio

from scripts import telegram_bot as bot
from src.fund_shadow import jobs as fund_shadow_jobs
from src.scheduler import runner


class FakeScheduler:
    def __init__(self):
        self.jobs = {}

    def add_job(self, fn, trigger, **kw):
        self.jobs[kw["id"]] = (fn, trigger, kw)


def test_jobs_registered_with_expected_ids():
    s = FakeScheduler()
    runner._register_fund_shadow_jobs(s)
    assert set(s.jobs) == {"fund_shadow_x", "fund_shadow_daily", "fund_shadow_pm", "fund_shadow_gems",
                           "fund_shadow_vigia_1200", "fund_shadow_vigia_1630"}
    assert all(kw["max_instances"] == 1 for _, _, kw in s.jobs.values())
    assert s.jobs["fund_shadow_pm"][2]["kwargs"] == {"kind": "pm"}


def test_job_is_noop_when_disabled(monkeypatch):
    monkeypatch.delenv("FUND_SHADOW_ENABLED", raising=False)
    called = []
    monkeypatch.setattr(fund_shadow_jobs, "daily_job_full", lambda: called.append(1))
    asyncio.run(runner.run_fund_shadow_job("daily"))
    assert called == []


def test_job_runs_without_telegram_when_only_engine_enabled(monkeypatch):
    monkeypatch.setenv("FUND_SHADOW_ENABLED", "true")
    monkeypatch.delenv("FUND_SHADOW_TELEGRAM_ENABLED", raising=False)
    monkeypatch.setattr(fund_shadow_jobs, "daily_job_full", lambda: {"text": "ok", "report": None})
    sent = []
    monkeypatch.setattr(runner, "TelegramNotifier", lambda *a, **k: sent.append(a))
    asyncio.run(runner.run_fund_shadow_job("daily"))
    assert sent == []


def test_bot_commands_registered_but_not_in_primary_menu():
    assert callable(bot.fund_shadow_handler) and callable(bot.fund_shadow_x_handler)
    visible = {c for c, _ in bot.BOT_COMMAND_SPECS}
    assert "fondo" not in visible and "x" not in visible


def test_scheduler_flag_defaults_off(monkeypatch):
    monkeypatch.delenv("FUND_SHADOW_ENABLED", raising=False)
    assert fund_shadow_jobs.enabled() is False
