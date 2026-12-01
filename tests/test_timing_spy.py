"""Timing de entrada sobre SPY: reglas, placebo y control de lookahead."""
from __future__ import annotations

import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("timing_spy_t", ROOT / "scripts" / "timing_spy.py")
T = importlib.util.module_from_spec(spec)
spec.loader.exec_module(T)


def series(seed=3, start="1993-01-29", end="2026-11-30", drift=0.0003, vol=0.012):
    idx = pd.bdate_range(start, end)
    rng = np.random.default_rng(seed)
    return pd.Series(100 * np.exp(np.cumsum(rng.normal(drift, vol, len(idx)))), index=idx)


def test_rules_on_constructed_paths():
    up = np.linspace(100, 200, 600)
    c = T.conditions(up)
    assert T.first_buy(c["R2_confirmacion"], 300) == 301          # en tendencia: compra inmediata
    assert T.first_buy(c["R1_correccion"], 300) == 300 + T.CAP    # nunca corrige: compra forzada
    dip = up.copy()
    dip[350:] = dip[350:] * 0.95                                   # caída de 5% en la rueda 350
    assert T.first_buy(T.conditions(dip)["R1_correccion"], 300) == 351


def test_evaluate_shapes_lookahead_and_immediate_zero():
    res = T.evaluate(series(), null_reps=50)
    assert res["lookahead_bad"] == []
    assert res["arrivals"] > 350
    r0 = res["rules"]["R0_inmediata"]
    assert r0["mean"] == 0 and r0["immediate_share"] == 1
    for name in ("R1_correccion", "R2_confirmacion"):
        r = res["rules"][name]
        assert 0 <= r["null"]["p"] <= 1 and r["null"]["null_p5"] <= r["null"]["null_p95"]
        assert 0 <= r["forced_share"] <= 1 and r["delay_mean"] <= T.CAP
    assert len(T.verdict(res)) == 2


def test_null_is_calibrated_on_random_walks():
    """Sin estructura que predecir, el test T2 no tiene que dar falsos positivos."""
    ps = []
    for s in (1, 2, 3, 4, 5, 6):
        r = T.evaluate(series(seed=s), null_reps=100)["rules"]
        ps += [r["R1_correccion"]["null"]["p"], r["R2_confirmacion"]["null"]["p"]]
    assert sum(p < 0.05 for p in ps) <= 1


def test_null_has_power_on_persistent_trends():
    """Con tendencias persistentes de ~1 año, la confirmación de tendencia tiene que detectarse."""
    idx = pd.bdate_range("1993-01-29", "2026-11-30")
    hits = 0
    for s in (1, 3, 4):
        rng = np.random.default_rng(s)
        regime = np.repeat(rng.choice([0.0012, -0.0012], size=len(idx) // 300 + 1, p=[0.65, 0.35]), 300)[:len(idx)]
        x = pd.Series(100 * np.exp(np.cumsum(rng.normal(regime, 0.012))), index=idx)
        hits += T.evaluate(x, null_reps=100)["rules"]["R2_confirmacion"]["null"]["p"] < 0.05
    assert hits >= 2


def test_lookahead_check_catches_future_condition(monkeypatch):
    s = series()
    px = s.to_numpy()
    arr = T.arrivals(s.index)
    b = T.buys(px, arr)
    real = T.conditions

    def leaky(close):                                             # mira el cierre de mañana
        out = real(close)
        nxt = np.append(close[1:], close[-1])
        out["R2_confirmacion"] = nxt > pd.Series(close).rolling(T.SMA).mean().to_numpy()
        return out

    monkeypatch.setattr(T, "conditions", leaky)
    b_leak = T.buys(px, arr)
    assert T.lookahead_check(px, arr, b_leak)
    monkeypatch.setattr(T, "conditions", real)
    assert T.lookahead_check(px, arr, b) == []
