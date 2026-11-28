"""Analista de Gemas: XBRL PIT, TTM con Q4 derivado, filtro, puntaje e integración con el PM. Sin red."""
from __future__ import annotations

import json
import math
from datetime import date, datetime, timedelta
from decimal import Decimal

import pytest

from src.fund_shadow.config import FundConfig
from src.fund_shadow.engine import FundEngine
from src.fund_shadow.fundamentals import fundamentals, quarters, ttm_series, _facts, REVENUE
from src.fund_shadow.gems import report_md, run_gems
from src.fund_shadow.models import NY, AssetInfo, Bar, D
from src.fund_shadow.pm import build_packet, run_pm
from src.fund_shadow.prices import StaticPriceProvider
from src.fund_shadow.sec import FixtureSecSource, HttpSecSource, SecUnavailable
from src.fund_shadow.store import Store

ASOF = datetime(2026, 11, 29, 20, 0, tzinfo=NY)  # domingo
Q = [("01-01", "03-31"), ("04-01", "06-30"), ("07-01", "09-30"), ("10-01", "12-31")]


def _fact(start, end, val, filed, form="10-Q"):
    return {"start": start, "end": end, "val": val, "filed": filed, "form": form, "accn": f"x-{end}-{filed}"}


def quarterly(values: dict[int, list[float]], q3_2026_filed="2026-11-04") -> list[dict]:
    """values: {año: [q1, q2, q3, q4]} -> 10-Q de Q1-Q3 y 10-K anual (Q4 se deriva)."""
    out = []
    for y, vals in values.items():
        for i, v in enumerate(vals):
            s, e = f"{y}-{Q[i][0]}", f"{y}-{Q[i][1]}"
            if i < 3:
                filed = q3_2026_filed if (y, i) == (2026, 2) else (date.fromisoformat(e) + timedelta(days=40)).isoformat()
                out.append(_fact(s, e, v, filed))
        if len(vals) == 4:
            out.append(_fact(f"{y}-01-01", f"{y}-12-31", sum(vals), f"{y + 1}-02-25", "10-K"))
    return out


def scaled(rev: dict, k: float) -> dict:
    return {y: [round(v * k, 4) for v in vals] for y, vals in rev.items()}


def instant(end, val, filed):
    return {"end": end, "val": val, "filed": filed, "form": "10-Q"}


def company(name, rev, ni_k=0.2, ocf_k=0.25, capex_k=0.05, cash=500, debt=200, shares=100):
    return {"entityName": name, "facts": {
        "us-gaap": {
            "RevenueFromContractWithCustomerExcludingAssessedTax": {"units": {"USD": quarterly(rev)}},
            "NetIncomeLoss": {"units": {"USD": quarterly(scaled(rev, ni_k))}},
            "GrossProfit": {"units": {"USD": quarterly(scaled(rev, 0.6))}},
            "OperatingIncomeLoss": {"units": {"USD": quarterly(scaled(rev, 0.25))}},
            "NetCashProvidedByUsedInOperatingActivities": {"units": {"USD": quarterly(scaled(rev, ocf_k))}},
            "PaymentsToAcquirePropertyPlantAndEquipment": {"units": {"USD": quarterly(scaled(rev, capex_k))}},
            "CashAndCashEquivalentsAtCarryingValue": {"units": {"USD": [instant("2026-09-30", cash, "2026-11-04"),
                                                                        instant("2026-06-30", cash, "2026-08-09")]}},
            "LongTermDebt": {"units": {"USD": [instant("2026-09-30", debt, "2026-11-04"),
                                               instant("2026-06-30", debt, "2026-08-09")]}},
        },
        "dei": {"EntityCommonStockSharesOutstanding": {"units": {"shares": [instant("2026-10-25", shares, "2026-11-04")]}}},
    }}


GROW = {2024: [100, 110, 120, 130], 2025: [130, 143, 156, 169], 2026: [169, 186, 203]}
FLAT = {2024: [100, 100, 100, 100], 2025: [98, 97, 96, 95], 2026: [94, 93, 92]}


def prices(symbol, start_price, end_price, n=300, wiggle=0.02):
    d, days = date(2026, 11, 27), []
    while len(days) < n:
        if d.weekday() < 5:
            days.append(d)
        d -= timedelta(days=1)
    days.reverse()
    out, prev = [], start_price
    peak_i = int(n * 0.6)
    for i, dd in enumerate(days):
        if end_price < start_price:  # sube hasta el 60% y después cae hasta end_price
            base = start_price * (1 + 0.3 * i / peak_i) if i <= peak_i else \
                start_price * 1.3 + (end_price - start_price * 1.3) * (i - peak_i) / (n - 1 - peak_i)
        else:
            base = start_price + (end_price - start_price) * i / (n - 1)
        c = base * (1 + wiggle * math.sin(i * 1.1))
        out.append(Bar(symbol, dd, D(round(prev, 4)), D(round(max(prev, c) * 1.003, 4)),
                       D(round(min(prev, c) * 0.997, 4)), D(round(c, 4))))
        prev = c
    return out


def build(tmp_path, **gems_over):
    bars = {"SPY": prices("SPY", 500, 520), "GOOD": prices("GOOD", 10, 9), "DEBT": prices("DEBT", 10, 9),
            "SLOW": prices("SLOW", 10, 9), "RICH": prices("RICH", 10, 13)}
    info = {s: AssetInfo(s, "EQUITY", s) for s in bars} | {"SPY": AssetInfo("SPY", "ETF", "SPDR")}
    cfg = FundConfig.model_validate({
        "db_path": str(tmp_path / "output" / "fs.sqlite3"), "start_date": "2026-11-30", "slippage_pct": "0",
        "accounts": [{"account_id": "BENCH_SPY", "core_pct": "100"}, {"account_id": "RULES_100", "core_pct": "0"},
                     {"account_id": "AGENTS_100", "core_pct": "0"}],
        "pm": {"universe": ["RICH"], "assignments": {"RULES_100": "rules", "AGENTS_100": "llm"}},
        "gems": {"universe": ["GOOD", "DEBT", "SLOW", "RICH", "NOPE"], "top_n": 3, **gems_over},
    })
    now = [ASOF]
    eng = FundEngine(cfg, Store(cfg.db_path), StaticPriceProvider(bars, {}, info), lambda: now[0])
    eng.init_accounts()
    sec = FixtureSecSource(
        {"GOOD": 1, "DEBT": 2, "SLOW": 3, "RICH": 4},
        {1: company("Good Corp", GROW), 2: company("Debt Corp", GROW, ocf_k=0.06, capex_k=0.05, cash=10, debt=5000),
         3: company("Slow Corp", FLAT), 4: company("Rich Corp", GROW)},
        {1: {"name": "GOOD CORP", "sicDescription": "Semiconductors & Related Devices"}})
    return eng, sec, now


# ---------------------------------------------------------------- XBRL
def test_q4_derived_and_ttm_growth():
    f = _facts(company("x", GROW), REVENUE, date(2026, 11, 29))
    qs = quarters(f)
    q4_2025 = [v for s, e, v in qs if e == date(2025, 12, 31)][0]
    assert q4_2025 == Decimal("169")  # 598 - (130 + 143 + 156)
    end, ttm = ttm_series(f)[-1]
    assert end == date(2026, 9, 30) and ttm == Decimal("727")
    fu = fundamentals(company("x", GROW), date(2026, 11, 29))
    assert fu["revenue_growth"] == pytest.approx(Decimal(727) / Decimal(559) - 1)
    assert fu["fcf_ttm"] == pytest.approx(Decimal("727") * Decimal("0.20"))
    assert fu["net_debt"] == Decimal("-300") and fu["shares"] == Decimal("100")


def test_pit_ignores_filings_after_asof():
    fu = fundamentals(company("x", GROW), date(2026, 11, 1))  # el 10-Q de Q3 2026 se presentó el 4/11
    assert fu["period_end"] == "2026-06-30"
    assert fu["shares"] is None and "SIN_ACCIONES_EN_CIRCULACION" in fu["flags"]


def test_restatement_uses_version_vigente():
    cf = company("x", GROW)
    rows = cf["facts"]["us-gaap"]["RevenueFromContractWithCustomerExcludingAssessedTax"]["units"]["USD"]
    rows.append(_fact("2026-07-01", "2026-09-30", 300, "2026-12-15"))  # reexpresión futura
    assert fundamentals(cf, date(2026, 11, 29))["revenue_ttm"] == Decimal("727")
    assert fundamentals(cf, date(2026, 12, 20))["revenue_ttm"] == Decimal("824")


def test_non_usd_or_ifrs_issuer_has_no_data():
    fu = fundamentals({"entityName": "IFRS SA", "facts": {"ifrs-full": {"Revenue": {"units": {"TWD": []}}}}},
                      date(2026, 11, 29))
    assert fu["flags"] == ["SIN_INGRESOS_USD_GAAP"]


# ---------------------------------------------------------------- screener
def test_gems_screen_rank_and_report(tmp_path):
    eng, sec, _ = build(tmp_path)
    r = run_gems(eng, sec)
    assert r["status"] == "OK" and r["top"] == ["GOOD"]
    cards = {c["symbol"]: c for c in eng.store.q("SELECT * FROM gem_cards")}
    assert json.loads(cards["DEBT"]["reasons_json"]) == ["DEUDA_ALTA"]
    assert "CRECIMIENTO_BAJO" in json.loads(cards["SLOW"]["reasons_json"])
    assert json.loads(cards["RICH"]["reasons_json"]) == ["NO_CASTIGADA"]
    assert r["errors"] == {"NOPE": "SIN_CIK"}
    good = json.loads(cards["GOOD"]["card_json"])
    assert good["sic"] == "Semiconductors & Related Devices" and good["zone"]
    assert any("caída propia" in x for x in good["why_down"])
    md = report_md(eng.store, r["run_id"])
    assert "GOOD" in md and "Por qué cayó" in md and "Descartadas" in md and "NOPE (SIN_CIK)" in md
    assert run_gems(eng, sec)["status"] == "ALREADY_RUN"
    with pytest.raises(Exception, match="append-only"):
        eng.store.x("UPDATE gem_cards SET passed=1")


def test_sec_unavailable_is_reported_not_zero(tmp_path):
    eng, _, _ = build(tmp_path)

    class Down(FixtureSecSource):
        def ticker_map(self):
            raise SecUnavailable("HTTP 403 company_tickers.json")

    r = run_gems(eng, Down({}, {}))
    assert r["status"] == "SEC_UNAVAILABLE"
    assert eng.store.q("SELECT status FROM gem_runs")[0][0] == "SEC_UNAVAILABLE"


def test_http_sec_requires_user_agent(tmp_path, monkeypatch):
    monkeypatch.delenv("SEC_USER_AGENT", raising=False)
    with pytest.raises(SecUnavailable, match="NO_SEC_USER_AGENT"):
        HttpSecSource(tmp_path / "c").ticker_map()


# ---------------------------------------------------------------- integración con el PM
def test_pm_universe_includes_gems_with_fundamentals(tmp_path):
    eng, sec, now = build(tmp_path)
    run_gems(eng, sec)
    now[0] = datetime(2026, 11, 30, 18, 15, tzinfo=NY)
    eng.run()
    pk = build_packet(eng, "AGENTS_100", now[0])
    by = {c["symbol"]: c for c in pk["candidates"]}
    assert set(by) == {"RICH", "GOOD"} and pk["gems_run"] == "2026-W48-gems"
    fu = by["GOOD"]["fundamentals"]
    assert fu["gem_passed"] is True and fu["gem_rank"] == 1 and Decimal(fu["revenue_growth"]) > Decimal("0.29")
    assert by["RICH"]["fundamentals"]["gem_reasons"] == ["NO_CASTIGADA"]
    r = run_pm(eng, "RULES_100")
    assert r["status"] == "VALID"
    assert {c["symbol"] for c in json.loads(eng.store.q(
        "SELECT packet_json FROM agent_runs WHERE account_id='RULES_100'")[0][0])["candidates"]} == {"RICH", "GOOD"}


def test_feed_pm_off_keeps_fixed_universe(tmp_path):
    eng, sec, now = build(tmp_path, feed_pm=False)
    run_gems(eng, sec)
    now[0] = datetime(2026, 11, 30, 18, 15, tzinfo=NY)
    pk = build_packet(eng, "AGENTS_100", now[0])
    assert [c["symbol"] for c in pk["candidates"]] == ["RICH"]


def ytd_cashflows(values: dict[int, list[float]]) -> list[dict]:
    """Como los 10-Q reales: flujo de caja acumulado desde el inicio del año fiscal (3, 6, 9 meses) + anual."""
    out = []
    for y, vals in values.items():
        acc = 0
        for i, v in enumerate(vals):
            acc += v
            e = f"{y}-{Q[i][1]}"
            filed = (date.fromisoformat(e) + timedelta(days=40 if i < 3 else 55)).isoformat()
            out.append(_fact(f"{y}-01-01", e, acc, filed, "10-Q" if i < 3 else "10-K"))
    return out


def test_cash_flow_ttm_from_ytd_filings():
    cf = company("x", GROW)
    cf["facts"]["us-gaap"]["NetCashProvidedByUsedInOperatingActivities"]["units"]["USD"] = ytd_cashflows(
        {2024: [25, 27.5, 30, 32.5], 2025: [32.5, 35.75, 39, 42.25], 2026: [42.25, 46.5, 50.75]})
    cf["facts"]["us-gaap"]["PaymentsToAcquirePropertyPlantAndEquipment"]["units"]["USD"] = ytd_cashflows(
        {2024: [5, 5.5, 6, 6.5], 2025: [6.5, 7.15, 7.8, 8.45], 2026: [8.45, 9.3, 10.15]})
    fu = fundamentals(cf, date(2026, 11, 29))
    assert fu["period_end"] == "2026-09-30"
    assert fu["ocf_ttm"] == Decimal("181.75")  # 42.25 (Q4 2025) + 42.25 + 46.5 + 50.75
    assert fu["fcf_ttm"] == Decimal("181.75") - Decimal("36.35")


def test_gross_margin_from_cost_of_revenue_when_no_gross_profit():
    cf = company("x", GROW)
    del cf["facts"]["us-gaap"]["GrossProfit"]
    cf["facts"]["us-gaap"]["CostOfRevenue"] = {"units": {"USD": quarterly(scaled(GROW, 0.4))}}
    assert fundamentals(cf, date(2026, 11, 29))["gross_margin"] == pytest.approx(Decimal("0.6"))


def test_missing_debt_is_flagged_not_zero():
    cf = company("x", GROW)
    del cf["facts"]["us-gaap"]["LongTermDebt"]
    fu = fundamentals(cf, date(2026, 11, 29))
    assert fu["debt"] is None and fu["net_debt"] is None and "DEUDA_NO_INFORMADA" in fu["flags"]


def test_debt_from_noncurrent_current_and_commercial_paper():
    cf = company("x", GROW)
    g = cf["facts"]["us-gaap"]
    del g["LongTermDebt"]
    g["LongTermDebtNoncurrent"] = {"units": {"USD": [instant("2026-09-30", 900, "2026-11-04")]}}
    g["LongTermDebtCurrent"] = {"units": {"USD": [instant("2026-09-30", 100, "2026-11-04")]}}
    g["CommercialPaper"] = {"units": {"USD": [instant("2026-09-30", 50, "2026-11-04")]}}
    fu = fundamentals(cf, date(2026, 11, 29))
    assert fu["debt"] == Decimal("1050") and fu["net_debt"] == Decimal("550")
