"""P0 fase 1 (paridad lógica): el motor puro de LEAN replica `momentum_shadow.simulate` al 100%.

Panel sintético con huecos, altas tardías, bajas (deslistadas) y un apalancado excluido.
Exige las mismas listas en cada rebalanceo y el mismo NAV diario (tolerancia 1e-9 relativa).
"""
from __future__ import annotations

import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from src.analysis import momentum_shadow as M

ENGINE_PATH = Path(__file__).resolve().parents[1] / "research" / "v5_momentum" / "lean" / "engine.py"
spec = importlib.util.spec_from_file_location("v5_engine", ENGINE_PATH)
E = importlib.util.module_from_spec(spec)
spec.loader.exec_module(E)


def synthetic_panel(seed: int, n_syms: int = 45, n_days: int = 820) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    idx = pd.bdate_range("2016-01-04", periods=n_days)
    cols = {}
    for k in range(n_syms):
        drift, vol = rng.normal(0.0004, 0.0004), rng.uniform(0.01, 0.04)
        s = 50 * np.exp(np.cumsum(rng.normal(drift, vol, n_days)))
        s[rng.random(n_days) < 0.01] = np.nan                     # huecos sueltos
        if k % 9 == 1:
            s[: rng.integers(100, 400)] = np.nan                    # alta tardía
        if k % 11 == 2:
            s[rng.integers(450, 780):] = np.nan                     # deslistada
        cols[f"S{k:02d}"] = s
    cols["TQQQ"] = 30 * np.exp(np.cumsum(rng.normal(0.003, 0.05, n_days)))   # el mejor, pero excluido
    cols["SPY"] = 200 * np.exp(np.cumsum(rng.normal(0.0003, 0.01, n_days)))
    return pd.DataFrame(cols, index=idx)


def run_engine(close: pd.DataFrame, start: int, end: int, capital: float):
    book = E.Book(capital)
    runner = E.Runner({"mom": book})
    px_all = close.ffill()
    syms = [c for c in close.columns if c != "SPY" and c not in E.NOT_LONGS]
    navs, rebals = [], []
    for i in range(start, end + 1):
        px = {s: float(v) for s, v in px_all.iloc[i].items() if not pd.isna(v)}

        def signal_fn(i=i):
            scores = {}
            for s in syms:
                c_t = close[s].iloc[i]
                c_skip = close[s].iloc[i - E.SKIP] if i - E.SKIP >= 0 else None
                c_lb = close[s].iloc[i - E.LOOKBACK] if i - E.LOOKBACK >= 0 else None
                scores[s] = E.momentum_score(None if pd.isna(c_t) else float(c_t),
                                             None if c_skip is None or pd.isna(c_skip) else float(c_skip),
                                             None if c_lb is None or pd.isna(c_lb) else float(c_lb))
            names = E.select_top(scores)
            if names:
                rebals.append((close.index[i].date(), names))
                return {"mom": [(s, None) for s in names]}
            return {}

        navs.append(runner.step(px, signal_fn)["mom"])
    return pd.Series(navs, index=close.index[start:end + 1]), rebals, book


@pytest.mark.parametrize("seed", [1, 7, 23])
def test_engine_matches_momentum_shadow(seed):
    close = synthetic_panel(seed)
    start, end = 260, len(close) - 1
    ref = M.simulate(close, start, end, capital=4_000_000.0)
    nav, rebals, book = run_engine(close, start, end, 4_000_000.0)

    assert len(ref.rebalances) == len(rebals) > 10
    for r, (d, names) in zip(ref.rebalances, rebals):
        assert r["signal"] == d
        assert list(r["names"]) == names
    assert "TQQQ" not in {n for _, names in rebals for n in names}
    np.testing.assert_allclose(nav.values, ref.nav.values, rtol=1e-9)
    assert book.trades == ref.metrics["trades"]


def test_first_window_without_history_has_no_signal():
    close = synthetic_panel(3)
    nav, rebals, _ = run_engine(close, 0, 300, 1_000_000.0)
    assert rebals and rebals[0][0] >= close.index[252].date()
    assert nav.iloc[0] == 1_000_000.0


def test_mix_weights_and_haircut():
    book = E.Book(1000.0, cost_side=0.0)
    px = {"SPY": 10.0, "A": 5.0, "B": 2.0}
    book.rebalance([("SPY", 0.5), ("A", 0.25), ("B", 0.25)], px)
    assert book.qty["SPY"] * 10 == pytest.approx(500)
    assert book.qty["A"] * 5 == pytest.approx(250)
    book.haircut("B", -1.0)
    assert "B" not in book.qty
    assert book.equity(px) == pytest.approx(750)


def test_mix_spy_returns_exactly_to_half():
    """La banda no aplica a SPY en MIX: después de una suba de SPY, el rebalanceo lo deja en 50%."""
    book = E.Book(1000.0, cost_side=0.0075)
    px = {"SPY": 100.0, "A": 10.0, "B": 10.0}
    targets = [("SPY", 0.5, 0.0), ("A", 0.25), ("B", 0.25)]
    book.rebalance(targets, px)
    px = {"SPY": 160.0, "A": 10.0, "B": 10.0}            # SPY pesa ~61,5%: dentro de la banda de 25%
    book.rebalance(targets, px)
    w = book.qty["SPY"] * px["SPY"] / book.equity(px)
    assert w == pytest.approx(0.5, abs=0.003)            # solo se aparta por los costos de la operación


def test_strict_mode_never_trades_stale_prices():
    book = E.Book(1000.0, cost_side=0.0)
    book.rebalance([("A", None), ("B", None)], {"A": 10.0, "B": 10.0})
    # Señal nueva: sale B, entra C. Hoy ni B ni C tienen cierre: px trae precios viejos.
    book.rebalance([("A", None), ("C", None)], {"A": 10.0, "B": 12.0, "C": 5.0}, fresh={"A"})
    assert book.qty == {"A": 50.0, "B": 50.0} and book.carry == {"B"} and book.deferred == 1
    # Al día siguiente B tiene cierre: se vende a ESE precio (11), no al viejo (12).
    book.flush_carry({"A": 10.0, "B": 11.0, "C": 5.0}, fresh={"A", "B"})
    assert "B" not in book.qty and not book.carry
    assert book.cash == pytest.approx(550.0)
    # Sin modo estricto (Quantia) habría vendido B a 12 el día de la señal.
    q = E.Book(1000.0, cost_side=0.0)
    q.rebalance([("A", None), ("B", None)], {"A": 10.0, "B": 10.0})
    q.rebalance([("A", None), ("C", None)], {"A": 10.0, "B": 12.0, "C": 5.0})
    assert "B" not in q.qty and q.qty["C"] * 5.0 == pytest.approx(550.0)
