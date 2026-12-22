"""Guardia 07/12/2026: sesion de Cocos vencida clasificada como timeout.

Desde 15:31 ART el scraper navegaba a Portfolio y Cocos mostraba el formulario
de login (screenshots/portfolio_timeout_20261207_*.png). El chequeo de login era
solo por URL justo despues de goto(), asi que la espera de Portfolio agotaba
3 x 60 s y la falla quedaba como `timeout` (sin re-login) indefinidamente.
"""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from src.collector.cocos_scraper import (
    SELECTORS,
    CocosAuthenticationError,
    CocosCapitalScraper,
    PlaywrightTimeout,
)
from src.core.config import ScraperConfig

PORTFOLIO_URL = "https://app.cocos.capital/portfolio"


class _VisibleInput:
    async def is_visible(self):
        return True

    async def bounding_box(self):
        return {"x": 0, "y": 0, "width": 300, "height": 40}


def _page(*, url: str = PORTFOLIO_URL, login_form: bool = False, body_text: str = ""):
    async def query_selector_all(selector):
        if login_form and selector in (
            SELECTORS["login"]["username"],
            SELECTORS["login"]["password"],
        ):
            return [_VisibleInput()]
        return []

    page = MagicMock()
    page.url = url
    page.goto = AsyncMock(return_value=SimpleNamespace(status=200))
    page.wait_for_load_state = AsyncMock()
    page.wait_for_timeout = AsyncMock()
    page.query_selector_all = AsyncMock(side_effect=query_selector_all)
    page.locator = lambda selector: SimpleNamespace(inner_text=AsyncMock(return_value=body_text))
    return page


def _scraper(page) -> CocosCapitalScraper:
    scraper = CocosCapitalScraper(ScraperConfig(retry_attempts=3, retry_backoff_s=0))
    scraper._page = page
    scraper._is_logged_in = True
    scraper.login = AsyncMock(return_value=True)
    scraper._raise_if_access_blocked = AsyncMock()
    scraper._screenshot = AsyncMock()
    scraper._wait_for_portfolio_loaded = AsyncMock(
        side_effect=PlaywrightTimeout("Page.wait_for_function: Timeout 60000ms exceeded.")
    )
    return scraper


def test_login_form_on_portfolio_route_raises_auth_error_without_retries():
    scraper = _scraper(_page(login_form=True))

    with pytest.raises(CocosAuthenticationError, match="sesion persistente vencio"):
        asyncio.run(scraper.scrape_portfolio(force_refresh=True))

    assert scraper._is_logged_in is False
    assert scraper._wait_for_portfolio_loaded.await_count == 1
    scraper._screenshot.assert_awaited_once_with("portfolio_session_expired")


def test_login_url_after_client_redirect_raises_auth_error():
    page = _page()

    async def redirect_then_timeout(*, timeout):
        page.url = "https://app.cocos.capital/sign-in"
        raise PlaywrightTimeout("Page.wait_for_function: Timeout 60000ms exceeded.")

    scraper = _scraper(page)
    scraper._wait_for_portfolio_loaded = AsyncMock(side_effect=redirect_then_timeout)

    with pytest.raises(CocosAuthenticationError):
        asyncio.run(scraper.scrape_portfolio(force_refresh=True))

    assert scraper._wait_for_portfolio_loaded.await_count == 1


def test_plain_timeout_keeps_retry_and_timeout_classification():
    scraper = _scraper(_page(login_form=False))

    with pytest.raises(PlaywrightTimeout):
        asyncio.run(scraper.scrape_portfolio(force_refresh=True))

    assert scraper._is_logged_in is True
    assert scraper._wait_for_portfolio_loaded.await_count == 3
    scraper._screenshot.assert_awaited_once_with("portfolio_timeout")


def test_email_without_password_is_not_a_login_screen():
    async def only_email(selector):
        if selector == SELECTORS["login"]["username"]:
            return [_VisibleInput()]
        return []

    page = _page()
    page.query_selector_all = AsyncMock(side_effect=only_email)
    scraper = _scraper(page)

    assert asyncio.run(scraper._is_login_screen()) is False


def test_saved_session_is_not_accepted_when_portfolio_route_shows_login():
    scraper = CocosCapitalScraper(ScraperConfig())
    scraper._page = _page(login_form=True)

    assert asyncio.run(scraper._is_authenticated_page()) is False


def test_portfolio_route_without_login_form_is_still_authenticated():
    scraper = CocosCapitalScraper(ScraperConfig())
    scraper._page = _page(login_form=False)

    assert asyncio.run(scraper._is_authenticated_page()) is True
