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


def _run(universe, cost, stress, c1, c2, c2b, lo=0.01):
    s = {"universe": universe, "cost_side": cost, "delist_stress": stress, "first": "2017-01-03",
         "last": "2026-11-30", "summary": {"full": {"MOM": {"cagr": 0.14}}},
         "criteria": {"C1": c1, "C2": c2, "C2b": c2b, "excess_vs_ew": 0.03, "excess_p1": 0.01, "excess_p2": 0.02},
         "bootstrap": {"cagr_mom_ew": {"lo": lo, "hi": 0.05, "p_pos": 0.9}}}
    return "x V5SUMMARY|" + json.dumps(s)


@pytest.mark.parametrize("c1,c2,c2b,extra,expected", [
    (False, True, True, [], "rechaza v5"),
    (True, False, False, [], "BUY por defecto = SPY"),
    (True, True, False, [], "falta C3"),
    (True, True, False, [("SP500_PIT", 0.01, "BASE"), ("SP500_PIT", 0.0075, -0.3), ("SP500_PIT", 0.0075, -1.0)],
     "papel prospectivo"),
])
def test_decision_branches(tmp_path, c1, c2, c2b, extra, expected):
    lines = [_run("SP500_PIT", 0.0075, "BASE", c1, c2, c2b)] + [_run(u, c, s, True, True, False) for u, c, s in extra]
    f = tmp_path / "log.txt"
    f.write_text("\n".join(lines))
    assert expected in D.decide(D.load([f]))


def test_weak_evidence_flag(tmp_path):
    f = tmp_path / "log.txt"
    f.write_text(_run("SP500_PIT", 0.0075, "BASE", True, False, False, lo=-0.01))
    assert "Evidencia estadística débil" in D.decide(D.load([f]))


def test_compare_p0_detects_first_divergence(tmp_path):
    lean = tmp_path / "lean.txt"
    lean.write_text("t V5REB|2017-01-03|1000000.00|AAA BBB CCC\nt V5REB|2017-02-02|1010000.00|AAA BBB DDD\n")
    q = tmp_path / "q.csv"
    q.write_text("signal,nav_mom,names\n2017-01-03,1000000.00,AAA BBB CCC\n2017-02-02,1012000.00,AAA BBB CCC\n")
    r = C.compare(C.parse_lean(lean), C.parse_quantia(q))
    assert r["common"] == 2 and r["identical"] == 0.5
    assert r["first"][0] == "2017-02-02" and r["first"][2] == ["DDD"]
    assert r["period_ret_diff_mean"] == pytest.approx(-0.002)
