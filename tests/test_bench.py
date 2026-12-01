"""Banco de pruebas estándar: regresión contra v5, control de lookahead y baja volatilidad."""
from __future__ import annotations

from dataclasses import replace
import numpy as np
import pandas as pd
import pytest

from research.bench import core as B


def panel(seed: int = 4, n_syms: int = 30) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    idx = pd.bdate_range("2015-06-01", "2026-11-30")
    n = len(idx)
    vols = np.linspace(0.008, 0.04, n_syms)
    cols = {f"T{k:02d}": 50 * np.exp(np.cumsum(rng.normal(0.0004, vols[k], n))) for k in range(n_syms)}
    cols["SPY"] = 200 * np.exp(np.cumsum(rng.normal(0.0003, 0.01, n)))
    close = pd.DataFrame(cols, index=idx)
    mask = rng.random((n, n_syms + 1)) < 0.003
    mask[:, -1] = False
    return close.mask(mask)


def test_momentum_in_bench_reproduces_v5_local():
    close = panel()
    members = {c for c in close.columns if c != "SPY"}
    h = B.load_hypothesis("momentum_12_1")
    res = B.run(close, lambda d: members, h, cost_side=0.0075, reps=0)
    ref = B.DATA.run(close, lambda d: members, cost_side=0.0075, reps=0, label="T")
    assert [r[2] for r in res["_rebalances"]] == [r[2] for r in ref["_rebalances"]]
    for per in ("full", "p1", "p2"):
        for k in ("MOM", "EW", "MIX", "SPY"):
            assert res["summary"][per][k]["cagr"] == pytest.approx(ref["summary"][per][k]["cagr"], rel=1e-12)


def test_lookahead_check_catches_leaks():
    close = panel(n_syms=12)
    good = B.load_hypothesis("momentum_12_1")
    assert B.lookahead_check(close, good, samples=4) == []
    assert B.lookahead_check(close, B.load_hypothesis("lowvol_252"), samples=4) == []
    leaky = replace(good, score=lambda c: c.shift(-5) / c - 1)
    assert B.lookahead_check(close, leaky, samples=4)


def test_lowvol_buys_the_calmest_quarterly():
    close = panel()
    members = {c for c in close.columns if c != "SPY"}
    h = B.load_hypothesis("lowvol_252")
    res = B.run(close, lambda d: members, h, cost_side=0.0075, reps=0)
    first = res["_rebalances"][0][2]
    assert len(first) == 6                                 # ceil(20% de 30)
    assert set(first) <= {f"T{k:02d}" for k in range(9)}  # los de menor volatilidad del panel
    gaps = np.diff([pd.Timestamp(r[0]) for r in res["_rebalances"]]).astype("timedelta64[D]").astype(int)
    assert gaps.min() >= 85                                # 63 ruedas ≈ 3 meses
    assert res["kind"] == "riesgo" and "sharpe_excess_vs_ew" in res["criteria"]


def test_select_direction_and_minimums():
    h = B.load_hypothesis("lowvol_252")
    scores = {f"S{k}": float(k) for k in range(40)} | {"NA": float("nan")}
    assert B.select(scores, h) == [f"S{k}" for k in range(8)]
    assert B.select({f"S{k}": float(k) for k in range(10)}, h) == []


def test_decide_branches():
    def res(c1, c2, c2b, cov=0.9):
        return {"coverage": {"min": cov - 0.05, "median": cov}, "criteria": {"C1": c1, "C2": c2, "C2b": c2b},
                "bootstrap": {"cagr_mom_ew": {"lo": 0.01}}}
    assert "rechaza la hipótesis" in B.decide(res(False, True, True), None)
    assert "no paga su riesgo" in B.decide(res(True, False, False), None)
    assert "papel prospectivo" in B.decide(res(True, True, False), res(True, True, False))
    assert "no sostiene" in B.decide(res(True, True, False), res(True, False, True))
    assert "cobertura" in B.decide(res(True, True, True, cov=0.5), None)


def test_lookahead_full_dates_catch_point_leak():
    """Una filtración en una sola fecha se le puede escapar a la muestra, pero no al control de todas las señales."""
    close = panel(n_syms=12)
    good = B.load_hypothesis("momentum_12_1")
    leak_day = close.index[2000]

    def leaky(c):
        s = good.score(c)
        if len(c) > 2001:                     # solo con el panel completo: usa el cierre del día siguiente
            s.loc[leak_day] = c.iloc[2001]
        return s

    h = replace(good, score=leaky)
    assert B.lookahead_check(close, h, dates=[close.index[1990], leak_day]) == [str(leak_day.date())]


def test_turnover_on_equity_coverage_scored_and_sharpe_ci():
    close = panel()
    members = {c for c in close.columns if c != "SPY"} | {"NOPX"}
    h = B.load_hypothesis("momentum_12_1")
    res = B.run(close, lambda d: members, h, cost_side=0.0075, reps=50)
    t = res["turnover_per_year"]
    assert t["STRAT"] > t["EW"] > 0
    assert res["coverage_scored"]["median"] <= res["coverage"]["median"] < 1.0
    assert "sharpe_mom_ew" in res["bootstrap"]
    assert "Evidencia" not in B.decide({"coverage": {"min": 0.9, "median": 0.95},
                                        "criteria": {"C1": True, "C2": True, "C2b": False},
                                        "bootstrap": {"sharpe_mom_ew": {"lo": 0.05}, "cagr_mom_ew": {"lo": -0.1}}},
                                       {"criteria": {"C1": True, "C2": True}}, "riesgo")


def test_recent_windows_and_last_list():
    close = panel()
    members = {c for c in close.columns if c != "SPY"}
    res = B.run(close, lambda d: members, B.load_hypothesis("momentum_12_1"), cost_side=0.0075, reps=0)
    rec = res["recent"]
    spy = close["SPY"].loc[:B.END]
    assert rec["SPY"]["12m"] == pytest.approx(spy.iloc[-1] / spy.iloc[-253] - 1)
    base = spy[spy.index.year < spy.index[-1].year].iloc[-1]
    assert rec["SPY"]["ytd"] == pytest.approx(spy.iloc[-1] / base - 1)
    assert set(rec) >= {"STRAT", "EW", "MIX", "SPY", "as_of"}
    assert res["last_list"]["names"] == res["_rebalances"][-1][2]
