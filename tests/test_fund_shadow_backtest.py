"""Backtest del PM de reglas: corre PIT, sólo reglas, y deja todas las salidas."""
from __future__ import annotations

import json
import math
from datetime import date, timedelta

import pytest

from src.fund_shadow.backtest import ACCOUNTS, Params, block_bootstrap, build_config, replay
from src.fund_shadow.models import AssetInfo, Bar, D
from src.fund_shadow.prices import StaticPriceProvider


def _prov():
    days, d = [], date(2025, 3, 3)
    while d <= date(2025, 12, 31):
        if d.weekday() < 5:
            days.append(d)
        d += timedelta(days=1)
    bars = {}
    for k, (s, g) in enumerate([("SPY", 0.0005), ("XLK", 0.0012), ("XLE", -0.0004), ("XLU", 0.0006)]):
        prev, out = 100.0, []
        for i, d in enumerate(days):
            c = 100 * (1 + g) ** i * (1 + 0.025 * math.sin(i * 1.3 + k))
            out.append(Bar(s, d, D(round(prev, 4)), D(round(max(prev, c) * 1.004, 4)),
                           D(round(min(prev, c) * 0.996, 4)), D(round(c, 4))))
            prev = c
        bars[s] = out
    return StaticPriceProvider(bars, {}, {s: AssetInfo(s, "ETF", s) for s in bars})


def test_backtest_replay_outputs_and_rules_only(tmp_path):
    p = Params(start=date(2025, 7, 1), end=date(2025, 10, 31), symbols=["XLK", "XLE", "XLU"], bootstrap=200)
    s = replay(p, _prov(), tmp_path / "bt")
    for f in ("report.md", "summary.json", "nav_daily.csv", "trades.csv", "backtest.sqlite3"):
        assert (tmp_path / "bt" / f).exists()
    assert s["blocked"] is None
    assert {r["account_id"] for r in s["pm_runs"]} == {"RULES_100", "CORE_SAT_RULES"}
    assert all(r["status"] == "VALID" for r in s["pm_runs"])
    acc = s["accounts"]
    assert acc["BENCH_SPY"]["deposits"] == acc["RULES_100"]["deposits"] == acc["CORE_SAT_RULES"]["deposits"]
    assert "excess" in acc["RULES_100"] and acc["RULES_100"]["excess"]["weeks"] > 10
    assert json.loads((tmp_path / "bt" / "summary.json").read_text())["bias_warning"].startswith("universo manual")
    with pytest.raises(FileExistsError):
        replay(p, _prov(), tmp_path / "bt")


def test_backtest_config_has_no_llm_accounts(tmp_path):
    cfg = build_config(Params(start=date(2025, 1, 2), end=date(2025, 6, 30)), str(tmp_path / "x.sqlite3"))
    assert set(cfg.pm.assignments.values()) == {"rules"}
    assert [a.account_id for a in cfg.accounts] == [a for a, _ in ACCOUNTS]


def test_block_bootstrap_centered():
    x = [0.01, -0.01] * 30
    bs = block_bootstrap(x, 4, 300, 1)
    assert len(bs) == 300 and abs(sum(bs) / len(bs)) < 0.002


def test_variants_walk_forward(tmp_path, monkeypatch):
    from src.fund_shadow import backtest as bt
    monkeypatch.setattr(bt, "IN_SAMPLE_END", date(2025, 8, 29))
    monkeypatch.setattr(bt, "OUT_OF_SAMPLE_START", date(2025, 9, 1))
    monkeypatch.setattr(bt, "VARIANTS", {"sin_estacionar": {"park": False}, "base": {}, "max4": {"max_new": 4}})
    p = Params(start=date(2025, 6, 2), end=date(2025, 11, 28), symbols=["XLK", "XLE", "XLU"], bootstrap=100)
    rows = bt.run_variants(p, _prov(), tmp_path / "v", workers=1)
    assert {(r["variant"], r["split"]) for r in rows} == {(v, s) for v in ("sin_estacionar", "base", "max4")
                                                         for s in ("in_sample", "out_of_sample")}
    md = (tmp_path / "v" / "variants.md").read_text()
    assert "validación fuera de muestra" in md and "| max4 |" in md
    by = {(r["variant"], r["split"]): r for r in rows}
    assert by[("base", "in_sample")]["exposure"] > by[("sin_estacionar", "in_sample")]["exposure"]
