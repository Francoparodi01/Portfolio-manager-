"""v5: métricas, criterios, comparación P0 y decisión pre-registrada (sin LEAN)."""
from __future__ import annotations

import importlib.util
import json
from pathlib import Path
import sys

import numpy as np
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]


def _load(path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


S = _load(ROOT / "research" / "v5_momentum" / "lean" / "stats.py", "v5_stats_t")
D = _load(ROOT / "scripts" / "v5_decide.py", "v5_decide_t")
C = _load(ROOT / "scripts" / "v5_compare_p0.py", "v5_compare_t")


def _series(seed: int, mom_drift: float, mom_vol: float = 0.015):
    rng = np.random.default_rng(seed)
    dates = [d.date() for d in pd.bdate_range("2016-12-30", "2026-11-30")]
    n = len(dates)
    spy = 100 * np.cumprod(1 + rng.normal(0.0004, 0.01, n))
    ew = 100 * np.cumprod(1 + rng.normal(0.0004, 0.011, n))
    mom = 100 * np.cumprod(1 + rng.normal(mom_drift, mom_vol, n))
    mix = (mom + spy) / 2
    return dates, {"MOM": mom, "EW": ew, "MIX": mix, "SPY": spy}


def test_path_stats_known_values():
    nav = np.array([100.0, 110.0, 99.0, 121.0])
    st = S.path_stats(nav)
    assert st["total"] == pytest.approx(0.21)
    assert st["max_dd"] == pytest.approx(-0.10)
    assert st["sessions"] == 3


def test_subperiod_uses_previous_close_as_base():
    dates, series = _series(1, 0.0006)
    summ = S.summarize(dates, series)
    assert summ["p2"]["from"] == "2021-12-31"
    assert summ["full"]["from"] == "2017-01-02"


def test_criteria_and_bootstrap_shapes():
    dates, series = _series(2, 0.0012)
    summ = S.summarize(dates, series)
    crit = S.criteria(summ)
    assert set(crit) >= {"C1", "C2", "C2b", "excess_vs_ew"}
    b = S.bootstrap(series, reps=60, chunk=25)
    assert b["cagr_mom_ew"]["reps"] == 60
    assert b["cagr_mom_ew"]["lo"] <= b["cagr_mom_ew"]["hi"]


def _run(universe, cost, stress, c1, c2, c2b, lo=0.01, end="2026-11-30", cov=0.99, lag=0):
    s = {"universe": universe, "cost_side": cost, "delist_stress": stress, "start": "2017-01-03", "end": end,
         "first": "2017-01-03", "last": end, "hist_lag": lag,
         "pit_coverage": {"min": cov - 0.01, "median": cov, "signals": 120},
         "summary": {"full": {"MOM": {"cagr": 0.14}}},
         "criteria": {"C1": c1, "C2": c2, "C2b": c2b, "excess_vs_ew": 0.03, "excess_p1": 0.01, "excess_p2": 0.02},
         "bootstrap": {"cagr_mom_ew": {"lo": lo, "hi": 0.05, "p_pos": 0.9}}}
    return "x V5SUMMARY|" + json.dumps(s)


REB = "t V5REB|2017-01-03|1000000.00|AAA BBB CCC\nt V5REB|2017-02-02|1010000.00|AAA BBB CCC"
QCSV = "signal,nav_mom,names\n2017-01-03,1000000.00,AAA BBB CCC\n2017-02-02,1010000.00,AAA BBB CCC\n"
C3 = [("SP500_PIT", 0.01, "BASE"), ("SP500_PIT", 0.0075, -0.3), ("SP500_PIT", 0.0075, -1.0)]


def _decide(tmp_path, lines, p0=True):
    f = tmp_path / "log.txt"
    radar = [REB, _run("RADAR_FIXED", 0.0075, "BASE", True, True, True)] if p0 else []
    f.write_text("\n".join(radar + lines))
    q = tmp_path / "q.csv"
    q.write_text(QCSV)
    return D.decide(D.load([f]), q)


@pytest.mark.parametrize("c1,c2,c2b,extra,expected", [
    (False, True, True, [], "rechaza v5"),
    (True, False, False, [], "BUY por defecto = SPY"),
    (True, True, False, [], "falta C3"),
    (True, True, False, [(u, c, s, True, True, False) for u, c, s in C3], "MOM pasa C1, C2 y C3"),
    (True, False, True, [(u, c, s, True, False, True) for u, c, s in C3], "MIX pasa C1, C2b y C3"),
    # C3 no puede cambiar de variante: la principal pasa por MOM (C2) y las de robustez solo por MIX (C2b).
    (True, True, False, [(u, c, s, True, False, True) for u, c, s in C3], "MOM no sostiene"),
])
def test_decision_branches(tmp_path, c1, c2, c2b, extra, expected):
    lines = [_run("SP500_PIT", 0.0075, "BASE", c1, c2, c2b)] + [_run(*e) for e in extra]
    assert expected in _decide(tmp_path, lines)


def test_smoke_does_not_override_primary(tmp_path):
    lines = [_run("SP500_PIT", 0.0075, "BASE", False, False, False),
             _run("SP500_PIT", 0.0075, "BASE", True, True, True, end="2017-06-30")]
    assert "rechaza v5" in _decide(tmp_path, lines)
    lines.reverse()
    assert "rechaza v5" in _decide(tmp_path, lines)


@pytest.mark.parametrize("kwargs,p0,expected", [
    ({}, False, "P0: falta"),
    ({"cov": 0.90}, True, "cobertura insuficiente"),
    ({"lag": 2}, True, "historia desfasada"),
])
def test_gates_block_verdict(tmp_path, kwargs, p0, expected):
    out = _decide(tmp_path, [_run("SP500_PIT", 0.0075, "BASE", True, True, True, **kwargs)], p0=p0)
    assert "Sin veredicto" in out and expected in out


def test_weak_evidence_flag(tmp_path):
    out = _decide(tmp_path, [_run("SP500_PIT", 0.0075, "BASE", True, False, False, lo=-0.01)])
    assert "Evidencia estadística débil" in out


def test_compare_p0_detects_first_divergence(tmp_path):
    lean = tmp_path / "lean.txt"
    lean.write_text("t V5REB|2017-01-03|1000000.00|AAA BBB CCC\nt V5REB|2017-02-02|1010000.00|AAA BBB DDD\n")
    q = tmp_path / "q.csv"
    q.write_text("signal,nav_mom,names\n2017-01-03,1000000.00,AAA BBB CCC\n2017-02-02,1012000.00,AAA BBB CCC\n")
    r = C.compare(C.parse_lean(lean), C.parse_quantia(q))
    assert r["common"] == 2 and r["identical"] == 0.5
    assert r["first"][0] == "2017-02-02" and r["first"][2] == ["DDD"]
    assert r["period_ret_diff_mean"] == pytest.approx(-0.002)


def test_reconcile_control_matches_diagnostic():
    """El puente D0' (reimplementación) reproduce buy_triggers.momentum_backtest exacto: los puentes son creíbles."""
    from tests.test_v5_engine_parity import synthetic_panel

    R = _load(ROOT / "scripts" / "v5_reconcile_diag.py", "v5_reconcile_t")
    close = synthetic_panel(5, n_syms=60, n_days=1100)
    rows = dict(R.reconcile(close, str(close.index[300].date()), str(close.index[1000].date())))
    assert rows["D0' reimplementación (control)"]["total"] == pytest.approx(rows["D0 diagnóstico tal cual"]["total"])
    assert set(rows) >= {"D1 sin mirar el futuro", "D2 + costo sobre notional", "E2 diario banda 25% (= papel)"}


def test_local_run_matches_momentum_shadow():
    """v5_local.run (modo Quantia, sin estricto) reproduce momentum_shadow.simulate sobre 2017–2026."""
    from src.analysis import momentum_shadow as M

    L = _load(ROOT / "scripts" / "v5_local.py", "v5_local_t")
    rng = np.random.default_rng(4)
    idx = pd.bdate_range("2015-06-01", "2026-11-30")
    n = len(idx)
    cols = {f"T{k:02d}": 50 * np.exp(np.cumsum(rng.normal(0.0004, 0.02, n))) for k in range(30)}
    cols["SPY"] = 200 * np.exp(np.cumsum(rng.normal(0.0003, 0.01, n)))
    close = pd.DataFrame(cols, index=idx)
    close.iloc[rng.random((n, 31)) < 0.005] = np.nan
    close["SPY"] = cols["SPY"]
    members = {c for c in close.columns if c != "SPY"}
    res = L.run(close, lambda d: members, reps=0, label="T", strict=False)
    start = int(idx.searchsorted(pd.Timestamp(L.START)))
    ref = M.simulate(close, start, len(idx) - 1, capital=L.CAPITAL)
    assert [r[2] for r in res["_rebalances"]] == [list(r["names"]) for r in ref.rebalances]
    assert res["summary"]["full"]["MOM"]["total"] == pytest.approx(float(ref.nav.iloc[-1] / ref.nav.iloc[0] - 1))
    assert 0 < res["coverage"]["min"] <= res["coverage"]["median"] <= 1.0
    strict = L.run(close, lambda d: members, reps=0, label="T")
    assert sum(strict["deferred"].values()) > 0


def test_reused_ticker_gap_detection():
    L = _load(ROOT / "scripts" / "v5_local.py", "v5_local_t2")
    idx = pd.bdate_range("2016-01-04", periods=400)
    s = pd.Series(np.arange(400, dtype=float) + 1, index=idx)
    reused = s.copy()
    reused.iloc[100:200] = np.nan
    close = pd.DataFrame({"OK": s, "LATE": s.where(s.index > idx[150]), "REUSED": reused, "SPY": s})
    assert L.reused_tickers(close) == ["REUSED"]
    assert L.price_key("FB") == "META" and L.price_key("BRK.B") == "BRK-B" and L.price_key("AAPL") == "AAPL"


def test_french_block_parser():
    L = _load(ROOT / "scripts" / "v5_local.py", "v5_local_t3")
    lines = ["This file was created by CMPT_ME_PRIOR_RETS_DAILY using the 202609 CRSP database.", "",
             "  Average Value Weighted Returns -- Daily",
             ",SMALL LoPRIOR,ME1 PRIOR2,SMALL HiPRIOR,BIG LoPRIOR,ME2 PRIOR2,BIG HiPRIOR",
             "20170103,   0.50,   0.20,   1.00,  -0.10,   0.30,   1.50",
             "20170104,  -0.50,   0.10,   0.00,   0.20,   0.10,  -1.00",
             "", "  Equal Weighted Returns -- Daily", ",SMALL LoPRIOR,ME1 PRIOR2"]
    df = L.french_block(lines, "HIPRIOR")
    assert list(df.columns)[-1] == "BIG HiPRIOR" and len(df) == 2
    assert df["BIG HiPRIOR"].iloc[0] == pytest.approx(0.015)
