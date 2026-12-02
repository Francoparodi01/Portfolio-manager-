"""Gestión de exposición sobre SPY: mecánica, lookahead, calibración y poder del test nulo."""
from __future__ import annotations

import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("exposure_spy_t", ROOT / "scripts" / "exposure_spy.py")
X = importlib.util.module_from_spec(spec)
spec.loader.exec_module(X)


def series(seed=3, start="1993-01-29", end="2026-11-30", drift=0.0003, vol=0.012, regime=False):
    idx = pd.bdate_range(start, end)
    rng = np.random.default_rng(seed)
    mu = drift
    if regime:
        mu = np.repeat(rng.choice([0.0012, -0.0012], size=len(idx) // 300 + 1, p=[0.65, 0.35]), 300)[:len(idx)]
    return pd.Series(100 * np.exp(np.cumsum(rng.normal(mu, vol, len(idx)))), index=idx)


def test_constant_full_exposure_is_buy_and_hold_minus_entry_cost():
    px = series().to_numpy()
    run = X.simulate(px, 300, 2000, lambda t: 1.0, 0.0075)
    assert run["nav"][-1] == pytest.approx(px[2000] / px[301] / (1 + 0.0075), rel=1e-9)
    assert run["held"][1:].min() == pytest.approx(1.0)
    half = X.simulate(px, 300, 2000, lambda t: 0.5, 0.0075)
    execs = np.arange(301, 2001, X.EVERY) - 300
    assert half["held"][execs] == pytest.approx(0.5)              # peso exacto después de cada rebalanceo
    assert (half["nav"] > 0).all()


def test_trend_in_uptrend_is_always_invested_and_volt_is_capped():
    px = np.exp(np.linspace(0, 2, 3000)) * 100
    assert np.nanmin(X.targets(px, "TREND")[X.SMA:]) == 1.0
    assert np.nanmax(X.targets(series().to_numpy(), "VOLT")) <= 1.0


def test_lookahead_check_ok_and_catches_leak(monkeypatch):
    px = series().to_numpy()
    assert X.lookahead_check(px, samples=10) == []
    real = X.targets
    monkeypatch.setattr(X, "targets", lambda p, s: np.append(real(p, s)[1:], np.nan))
    assert X.lookahead_check(px, samples=10)


def test_evaluate_shapes_and_halves():
    res = X.evaluate(series(), series(seed=9, start="1927-12-30", end="1993-01-28"), null_reps=20)
    for sig in X.SIGNALS:
        s = res["signals"][sig]
        assert set(s["criteria"]) == {"E1", "E2", "E3", "E4", "E5"}
        assert 0 < s["runs"]["cost_0.0075"]["avg_exposure"] <= 1
        assert s["oos"]["window"].startswith("1950")


def test_null_calibrated_on_random_walks():
    ps = []
    for seed in (1, 2, 3, 4, 5, 6):
        res = X.evaluate(series(seed=seed), None, null_reps=60)
        ps += [res["signals"][k]["null"]["p"] for k in X.SIGNALS]
    assert sum(p < X.P_MAX for p in ps) <= 1


def test_null_has_power_for_trend_on_persistent_regimes():
    hits = sum(X.evaluate(series(seed=s, regime=True), None, null_reps=60)["signals"]["TREND"]["null"]["p"] < 0.05
               for s in (1, 3, 4))
    assert hits >= 2
