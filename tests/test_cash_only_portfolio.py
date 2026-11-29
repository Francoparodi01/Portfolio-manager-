from __future__ import annotations

import asyncio
from copy import deepcopy
from datetime import datetime, timezone
from decimal import Decimal

import pytest

from src.collector.cocos_scraper import CocosCapitalScraper
from src.collector.data.models import PortfolioSnapshot


class _CashOnlyPage:
    async def query_selector_all(self, selector: str):
        assert selector == "[class*='assetWrapper']"
        return []

    async def inner_text(self, selector: str):
        assert selector == "body"
        return """
        $ 1.623.432,28
        Tenencia valorizada
        $ 0,00
        Total dinero
        Dinero
        Peso Argentino
        AR$ 1.623.432,28
        Instrumentos
        Hacé una inversión
        Ir al mercado
        """


def test_cash_only_portfolio_extracts_zero_positions_with_valid_confidence():
    scraper = object.__new__(CocosCapitalScraper)
    scraper._page = _CashOnlyPage()

    positions, confidence = asyncio.run(scraper._extract_positions())

    assert positions == []
    assert confidence.parsed_ratio == 1.0
    assert confidence.is_acceptable(0.8) is True


def test_cash_only_portfolio_snapshot_is_valid():
    snapshot = PortfolioSnapshot(
        scraped_at=datetime(2026, 6, 23, 20, 5, tzinfo=timezone.utc),
        positions=[],
        total_value_ars=0,
        cash_ars=1_623_432.28,
        confidence_score=1.0,
        dom_hash="dom",
        raw_html_hash="raw",
    )

    assert snapshot.validate() == []


def test_portfolio_api_extracts_positions_from_settlements():
    payload = {
        "holdings": [
            {
                "ticker": "NVDA",
                "name": "Cedear Nvidia Corp.",
                "type": "CEDEARS",
                "currencyId": "ARS",
                "price": 14390,
                "priceFactor": 1,
                "allocation": 0.13294208996984289,
                "settlements": [
                    {"period": "CI", "amount": 302190, "quantity": 21},
                    {"period": "24hs", "amount": 302190, "quantity": 21},
                    {"period": "INF", "amount": 302190, "quantity": 21},
                ],
            }
        ]
    }

    positions, confidence = CocosCapitalScraper._extract_positions_from_portfolio_api(
        payload
    )

    assert confidence.is_acceptable(0.8) is True
    assert len(positions) == 1
    assert positions[0].ticker == "NVDA"
    assert float(positions[0].quantity) == 21.0
    assert float(positions[0].current_price) == 14390.0
    assert float(positions[0].market_value) == 302190.0


def test_portfolio_api_extracts_totals_from_balance_payload():
    portfolio_payload = {"cash": 15}
    balance_payload = {
        "totalBalance": 303205,
        "holdingsBalance": 302190,
        "cashBalance": 1015,
    }

    total, cash = CocosCapitalScraper._extract_totals_from_portfolio_api(
        portfolio_payload,
        balance_payload,
    )

    assert float(total) == 302190.0
    assert float(cash) == 1015.0


def test_portfolio_total_is_normalized_to_position_ledger_after_ui_change():
    payload = {
        "holdings": [
            {
                "ticker": "NVDA",
                "type": "CEDEARS",
                "currencyId": "ARS",
                "settlements": [
                    {"period": "24hs", "amount": 373500, "quantity": 25},
                ],
            },
            {
                "ticker": "AMD",
                "type": "CEDEARS",
                "currencyId": "ARS",
                "settlements": [
                    {"period": "24hs", "amount": 78600, "quantity": 1},
                ],
            },
        ]
    }
    positions, _ = CocosCapitalScraper._extract_positions_from_portfolio_api(payload)

    total, cash = CocosCapitalScraper._normalize_portfolio_totals(
        positions,
        total=Decimal("5849"),
        cash=Decimal("0"),
    )

    assert float(total) == 452100.0
    assert float(cash) == 0.0


def _v2_holding(ticker="NVDA", quantity=32, value=510400):
    return {
        "domain": "BROKER", "ticker": ticker, "instrumentType": "CEDEARS",
        "currencyId": "ARS", "quantity": quantity,
        "current": {"ars": {"lastPrice": 15950, "holdingValue": value}},
        "settlements": [
            {"period": "CI", "quantity": quantity, "holdingValue": {"ars": value, "usd": 329.35}},
            {"period": "24hs", "quantity": quantity, "holdingValue": {"ars": value, "usd": 329.35}},
        ],
    }


def test_v2_portfolio_preserves_ars_values_and_ignores_closed_positions():
    active = _v2_holding()
    closed = _v2_holding("AL30", 0, 0)
    fractional = _v2_holding("ARSCABLE", 0.32, 495.902306648)
    other_domain = {**_v2_holding("OTHER"), "domain": "WALLET"}
    payload = {"data": [active, closed, fractional, other_domain]}
    original = deepcopy(payload)
    positions, confidence = CocosCapitalScraper._extract_positions_from_portfolio_api(payload)
    assert payload == original
    assert confidence.score == 1.0
    assert confidence.expected_positions == 2
    assert [p.ticker for p in positions] == ["NVDA", "ARSCABLE"]
    assert positions[0].quantity == Decimal("32")
    assert positions[0].current_price == Decimal("15950")
    assert positions[0].market_value == Decimal("510400")
    assert positions[1].quantity == Decimal("0.32")
    assert positions[1].market_value == Decimal("495.902306648")


def test_v2_portfolio_missing_ars_valuation_fails_confidence():
    missing = _v2_holding("AMD")
    for settlement in missing["settlements"]:
        del settlement["holdingValue"]["ars"]
    positions, confidence = CocosCapitalScraper._extract_positions_from_portfolio_api(
        {"data": [_v2_holding(), missing]}
    )
    assert len(positions) == 1
    assert confidence.is_acceptable(0.8) is False


@pytest.mark.parametrize("cash", [0, 3384.14])
def test_v2_cash_uses_only_ars(cash):
    payload = {"data": [], "cash": [
        {"ticker": "USD", "settlements": [{"period": "24hs", "amount": 999}]},
        {"ticker": "ARS", "settlements": [{"period": "24hs", "amount": cash}]},
    ]}
    _, parsed_cash = CocosCapitalScraper._extract_totals_from_portfolio_api(payload, None)
    assert parsed_cash == Decimal(str(cash))


@pytest.mark.parametrize("path,kind", [
    ("/api/v2/portfolio?period=MAX&include=costBasis,allocation,cash", "portfolio"),
    ("/api/portfolio?currency=ARS&from=BROKER", "portfolio"),
    ("/api/portfolio/balance?currency=ARS&period=MAX", "balance"),
    ("/api/portfolio/history?period=MAX", None),
])
def test_portfolio_endpoint_versions(path, kind):
    assert CocosCapitalScraper._portfolio_api_endpoint_kind("https://api.cocos.capital" + path) == kind
