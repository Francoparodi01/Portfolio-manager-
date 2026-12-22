"""Loop de cuenta: qué hace el scheduler cuando vence la sesión de Cocos.

Antes, una sesión vencida dejaba la cartera caída durante horas (09/12/2026:
15:01 a 18:42 ART). El loop corre de verdad, con scraper, base y reloj falsos.
"""

import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from src.collector.cocos_scraper import CocosAuthenticationError, CocosSessionExpiredError
from src.scheduler import runner

COOLDOWN = runner.COCOS_AUTH_FAILURE_COOLDOWN_SECONDS
SNAPSHOT = SimpleNamespace(
    positions=(1, 2), confidence_score=1.0, scraped_at=datetime(2026, 12, 21, tzinfo=timezone.utc)
)


class Harness:
    """`plan`: resultado de cada lectura de cartera, en orden; después, siempre OK."""

    def __init__(self, monkeypatch, plan, *, login_errors=(), fills=False):
        self.clock = 10_000.0
        self.plan = list(plan)
        self.login_errors = list(login_errors)
        self.logins = []
        self.closed = 0
        self.reads = 0
        self.responses = []
        self.requests = []
        self.health_events = []
        harness = self

        class FakeScraper:
            def __init__(self, cfg):
                pass

            async def __aenter__(self):
                return self

            async def __aexit__(self, *exc):
                harness.closed += 1

            async def login(self, *, force_credentials=False):
                harness.logins.append(force_credentials)
                if harness.login_errors:
                    error = harness.login_errors.pop(0)
                    if error is not None:
                        raise error
                return True

            async def scrape_portfolio(self, *, force_refresh=False):
                harness.reads += 1
                result = harness.plan.pop(0) if harness.plan else None
                if result is not None:
                    raise result
                return SNAPSHOT

            async def poll_portfolio_movements(self):
                return []

        db = MagicMock()
        for name in (
            "connect", "close", "save_snapshot", "existing_broker_movement_keys", "save_broker_movements",
            "save_broker_fills", "reconcile_broker_fills", "materialize_unmatched_broker_fills",
        ):
            setattr(db, name, AsyncMock(return_value=0))
        db.existing_broker_movement_keys.return_value = set()

        async def pop():
            return self.requests.pop(0) if self.requests else None

        async def complete(request, result):
            self.responses.append(result)

        self.sleeps_left = 0

        async def sleep(seconds):
            self.clock += seconds
            self.sleeps_left -= 1
            if self.sleeps_left <= 0:
                self.manager._running = False

        patch = lambda name, value: monkeypatch.setattr(runner, name, value)  # noqa: E731
        patch("CocosCapitalScraper", FakeScraper)
        patch("PortfolioDatabase", lambda url: db)
        patch("pop_portfolio_refresh_request", pop)
        patch("complete_portfolio_refresh_request", complete)
        patch("_redis_set", AsyncMock())
        patch("_redis_delete", AsyncMock())
        patch("_cache_snapshot", AsyncMock())
        patch("_assign_configured_snapshot_owner", lambda *a: None)
        patch("_registered_fill_owner_chat_id", AsyncMock(return_value=1))
        patch("_reconcile_radar_setup_followed_fills", AsyncMock(return_value=0))
        patch("_is_market_window", lambda *a: True)
        patch("_should_scrape_portfolio", lambda *a: True)
        patch("_get_scraper_lock", lambda: self.lock)
        patch("COCOS_SYNC_FILLS", fills)
        patch("time", SimpleNamespace(monotonic=lambda: self.clock, time=lambda: self.clock))
        patch("asyncio", SimpleNamespace(sleep=sleep, CancelledError=asyncio.CancelledError))
        monkeypatch.setattr(runner.scraper_health, "write_health", lambda state: None)
        monkeypatch.setattr(runner.scraper_health, "append_incident_event", self.health_events.append)

        self.manager = runner.IntradayManager.__new__(runner.IntradayManager)
        self.manager.cfg = SimpleNamespace(
            scraper=SimpleNamespace(telegram_chat_id="1"),
            database=SimpleNamespace(url="x"),
            multiuser_enabled=False,
        )
        self.manager.notifier = MagicMock()

    def request(self):
        self.requests.append(
            SimpleNamespace(
                requester="test", request_id="r", owner_chat_id="1", include_fills=False,
                include_market=False, bypass_cooldown=False,
            )
        )

    def run(self, iterations):
        async def main():
            self.lock = asyncio.Lock()
            self.manager._running = True
            self.sleeps_left = iterations
            await self.manager._scraper_loop()

        asyncio.run(main())


def expired():
    return CocosSessionExpiredError("La sesion persistente vencio")


def test_expired_session_logs_in_again_and_answers_the_same_request(monkeypatch):
    h = Harness(monkeypatch, [expired()])
    h.request()

    h.run(1)

    assert h.logins == [False, True]  # el reingreso no revalida la sesión que ya venció
    assert h.reads == 2
    assert h.responses[0]["ok"] is True
    assert h.health_events == []  # no abre incidente
    h.manager.notifier.send_raw.assert_not_called()


def test_only_one_relogin_per_window_when_it_worked_and_expired_again(monkeypatch):
    # Reingreso OK y, a los 10 minutos, otro vencimiento: algo anda mal, se pausa.
    h = Harness(monkeypatch, [expired(), None, expired()])
    minutes = 20
    assert minutes * 60 < COOLDOWN

    h.run(int(minutes * 60 / runner.PORTFOLIO_REFRESH_REQUEST_POLL_SECONDS))

    assert h.logins == [False, True]
    assert h.reads == 3
    assert [e["event"] for e in h.health_events] == ["opened"]


def test_relogin_that_lands_on_an_expired_session_pauses_instead_of_looping(monkeypatch):
    h = Harness(monkeypatch, [expired() for _ in range(50)])

    h.run(100)

    assert h.clock - 10_000.0 < COOLDOWN  # todo pasa dentro de la pausa
    assert h.logins == [False, True]
    assert h.reads == 2
    assert [e["event"] for e in h.health_events] == ["opened"]
    assert h.health_events[0]["signature"] == "auth_failed"


def test_second_expiry_after_the_window_logs_in_again(monkeypatch):
    h = Harness(monkeypatch, [expired(), None, None, None, None, expired()])

    h.run(int(4 * COOLDOWN / runner.PORTFOLIO_REFRESH_REQUEST_POLL_SECONDS))

    assert h.logins == [False, True, True]
    assert h.health_events == []


def test_rejected_login_after_expiry_keeps_the_cooldown(monkeypatch):
    h = Harness(monkeypatch, [expired()], login_errors=[None, CocosAuthenticationError("rechazado")])
    h.request()

    h.run(20)

    assert h.logins == [False, True]
    assert h.responses[0] == {"ok": False, "error": "cocos_authentication_failed"}


@pytest.mark.parametrize("fills", [False, True])
def test_session_is_recycled_after_three_portfolio_failures_even_with_movement_polls(monkeypatch, fills):
    h = Harness(monkeypatch, [TimeoutError("Timeout 60000ms exceeded.") for _ in range(3)], fills=fills)

    h.run(int(1800 / runner.PORTFOLIO_REFRESH_REQUEST_POLL_SECONDS))

    assert h.logins == [False, False]  # recicló una vez
    assert h.closed == 2  # al reciclar y al terminar
    assert h.reads >= 4
