"""Incidente 04/12/2026: la web de Cocos pasó a /api/v3/portfolio y el scraper no lo reconocía.

Fixture: esquema de la respuesta del 07/12/2026 con tickers, cantidades y montos inventados.
"""

import json
from decimal import Decimal
from pathlib import Path

from src.collector import cocos_scraper as cs

S = cs.CocosCapitalScraper
FIXTURES = Path(__file__).parent / "fixtures" / "cocos" / "20261207"
V3_URL = "https://api.cocos.capital/api/v3/portfolio?period=MAX&domain=BROKER&include=costBasis,allocation,cash,composition"


def _load(name):
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


def test_v3_endpoint_is_recognized_and_old_ones_still_are():
    assert S._portfolio_api_endpoint_kind(V3_URL) == "portfolio"
    assert S._portfolio_api_endpoint_kind("https://api.cocos.capital/api/v2/portfolio") == "portfolio"
    assert S._portfolio_api_endpoint_kind("https://api.cocos.capital/api/portfolio?currency=ARS") == "portfolio"
    assert S._portfolio_api_endpoint_kind("https://api.cocos.capital/api/portfolio/balance?x=1") == "balance"
    assert S._portfolio_api_endpoint_kind("https://api.cocos.capital/api/portfolio/history?x=1") is None


def test_v3_fallback_is_tried_before_the_legacy_endpoint():
    assert cs.PORTFOLIO_API_FALLBACK_URLS[0] == V3_URL
    assert "from=BROKER" in cs.PORTFOLIO_API_FALLBACK_URLS[-1]


def test_v3_payload_parses_every_held_position_and_matches_cocos_total():
    positions, confidence = S._extract_positions_from_portfolio_api(_load("portfolio_v3.json"))
    balance = _load("portfolio_balance.json")

    assert {p.ticker for p in positions} == {
        "KO", "PEP", "JNJ", "PG", "WMT", "MCD", "XOM", "CVX", "TGSU2", "DIS", "IBM",
    }
    assert sum(p.market_value for p in positions) == Decimal(str(balance["holdingsBalance"]))
    assert confidence.score >= 0.99
    ibm = next(p for p in positions if p.ticker == "IBM")
    assert ibm.quantity == 40 and ibm.current_price == Decimal("7500")


def test_v3_totals_and_snapshot_validation_pass():
    payload, balance = _load("portfolio_v3.json"), _load("portfolio_balance.json")
    positions, confidence = S._extract_positions_from_portfolio_api(payload)
    total, cash = S._extract_totals_from_portfolio_api(payload, balance)
    assert total == Decimal(str(balance["holdingsBalance"]))
    assert cash == Decimal(str(balance["cashBalance"]))

    snapshot = cs.PortfolioSnapshot(
        scraped_at=cs.utcnow(),
        positions=tuple(positions),
        total_value_ars=total,
        cash_ars=cash,
        confidence_score=confidence.score,
        dom_hash="x",
        raw_html_hash="x",
    )
    assert snapshot.validate() == []
