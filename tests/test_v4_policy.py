from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from src.analysis import optimizer_core, opportunity_screener, technical
from src.analysis.holdout_contract import _excess, load_contract
from src.analysis.indicators import rsi_simple
from src.analysis.stock_scans import compute_features
from src.analysis.ticker_technical_report import _rsi as chart_rsi


@pytest.mark.parametrize("vix, expected", [(None, "NORMAL"), (25, "NORMAL"),
    (25.01, "CAUTIOUS"), (28, "CAUTIOUS"), (38, "CAUTIOUS"), (38.01, "BLOCKED")])
def test_vix_boundary_is_shared_by_optimizer_and_radar(vix, expected, monkeypatch):
    monkeypatch.setattr(technical, "analyze_portfolio_from_frames", lambda *a, **k: [])
    monkeypatch.setattr(opportunity_screener, "screen_universe", lambda *a, **k: [])
    gate, _ = optimizer_core._get_risk_gate_state(vix, 0.0, {"market": "neutral"})
    report = opportunity_screener.run_opportunity_analysis(
        [], [], SimpleNamespace(vix=vix), {"market": "neutral"}, no_sentiment=True,
        history_frames={})
    assert gate == report.gate_state == expected
    if expected == "CAUTIOUS":
        assert optimizer_core._select_method({"market": "neutral"}, vix, gate)[0] == "MIN_VARIANCE"


def test_rsi_arithmetic_means_and_causality():
    close = pd.Series([10.0, 12.0, 11.0, 14.0, 1.0])
    # First three changes: gains 2+3, loss 1; RSI = 100*5/(5+1).
    result = rsi_simple(close, 3)
    assert result.iloc[:3].isna().all()
    assert result.iloc[3] == pytest.approx(100 * 5 / 6)
    pd.testing.assert_series_equal(result.iloc[:4], rsi_simple(close.iloc[:4], 3))


@pytest.mark.parametrize("values", [[100.0] * 20, list(range(20)), list(range(20, 0, -1)),
    [100, 102, 99, 103, 98, 104, 97, 105, 96, 106] * 3,
    [100, 102, 99, 103, 98, 104, 97, 105, 96, 106] * 2 + [100, np.nan, 99, 103]])
def test_rsi_consumers_share_values_and_missingness(values):
    close = pd.Series(values, index=pd.bdate_range("2026-01-01", periods=len(values)), dtype=float)
    expected = rsi_simple(close)
    pd.testing.assert_series_equal(technical._rsi(close), expected)
    pd.testing.assert_series_equal(chart_rsi(close), expected)
    actual = compute_features("TEST", close).rsi14
    scan = rsi_simple(close.dropna()).iloc[-1]  # /scan descarta ruedas sin precio
    assert actual is None if pd.isna(scan) else actual == scan


def test_ticker_does_not_replace_missing_current_rsi_with_an_old_value():
    from src.analysis.ticker_technical_report import _rsi_value
    close = pd.Series([100, 102, 99, 103, 98, 104, 97, 105, 96, 106] * 2 + list(range(110, 130)))
    assert rsi_simple(close).notna().any()
    assert pd.isna(rsi_simple(close).iloc[-1])
    assert _rsi_value(close) is None


def test_ashadow_keeps_the_wilder_rsi_of_its_preregistered_protocol():
    from src.analysis.buy_triggers import PROTOCOL_VERSION, _rsi_frame
    close = pd.Series([100, 102, 99, 103, 98, 104, 97, 105, 96, 106] * 3, dtype=float)
    delta = close.diff()
    gain = delta.clip(lower=0).ewm(alpha=1 / 14, adjust=False, min_periods=14).mean()
    loss = (-delta.clip(upper=0)).ewm(alpha=1 / 14, adjust=False, min_periods=14).mean()
    assert PROTOCOL_VERSION == "buy-triggers-v1"
    assert _rsi_frame(close.to_frame("T"))["T"].iloc[-1] == pytest.approx(100 - 100 / (1 + gain / loss).iloc[-1])


@pytest.mark.parametrize("decision, sign, primary, sensitivity", [
    ("BUY", 1, 0.0150, 0.0200),    # dos órdenes: entrar y salir
    ("SELL", -1, 0.0075, 0.0100),  # una orden: la venta
])
def test_holdout_charges_each_order_once(decision, sign, primary, sensitivity):
    contract = load_contract()
    rows = pd.DataFrame({"decision": [decision], "effective_outcome_5d": [0.03], "benchmark_return_5d": [0.01]})
    assert _excess(rows, "5d", contract["primary"]).iloc[0] == pytest.approx(0.03 - primary - sign * 0.01)
    assert _excess(rows, "5d", contract["sensitivity"]).iloc[0] == pytest.approx(0.03 - sensitivity - sign * 0.01)


def test_contract_v1_total_cost_still_applies_to_every_decision():
    rows = pd.DataFrame({"decision": ["BUY", "SELL"], "effective_outcome_5d": [0.03, 0.03],
                         "benchmark_return_5d": [0.0, 0.0]})
    assert _excess(rows, "5d", {"cost_bps": 75}).tolist() == pytest.approx([0.0225, 0.0225])
