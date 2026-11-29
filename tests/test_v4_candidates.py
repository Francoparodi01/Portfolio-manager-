"""Candidatos del lote v4 (preregistro 29/11/2026): apagados no cambian nada; prendidos
hacen exactamente la regla preregistrada."""
from types import SimpleNamespace as NS

import numpy as np
import pandas as pd
import pytest

from src.analysis import execution_planner as planner
from src.analysis import optimizer_core as opt
from src.analysis import v4_candidates
from src.analysis.synthesis import blend_scores


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    for name in v4_candidates.CANDIDATES:
        monkeypatch.delenv(v4_candidates.env_name(name), raising=False)
    yield


def on(monkeypatch, *names):
    for name in names:
        monkeypatch.setenv(v4_candidates.env_name(name), "1")


# ── Registro ──────────────────────────────────────────────────────────────────

def test_unknown_candidate_rejected_and_all_off_by_default():
    with pytest.raises(ValueError):
        v4_candidates.validate(["banda_x3"])
    assert not any(v4_candidates.enabled(n) for n in v4_candidates.CANDIDATES)


def test_activate_sets_only_requested(monkeypatch):
    assert v4_candidates.activate(["no_common_layers", "no_common_layers"]) == ["no_common_layers"]
    assert v4_candidates.enabled("no_common_layers")
    assert not v4_candidates.enabled("cash_as_asset")
    monkeypatch.delenv(v4_candidates.env_name("no_common_layers"))


# ── 4: capas comunes ──────────────────────────────────────────────────────────

def _blend(**kw):
    args = dict(ticker="AAA", technical_signal="BUY", technical_strength=0.6, macro_score=-0.3,
                risk_position={"risk_level": "NORMAL", "warnings": ["drawdown activo 13%"]},
                sentiment_score=0.1, technical_score_raw=0.2)
    args.update(kw)
    return blend_scores(**args)


def _layer(result, name):
    return next(l for l in result.layers if l.name == name)


def test_common_layers_off_by_default_and_out_when_on(monkeypatch):
    base = _blend()
    assert _layer(base, "macro").weighted == pytest.approx(-0.3 * 0.30)
    assert _layer(base, "risk").raw_score == pytest.approx(-0.10)
    on(monkeypatch, "no_common_layers")
    variant = _blend()
    assert _layer(variant, "macro").weighted == 0.0
    assert _layer(variant, "risk").raw_score == 0.0
    assert _layer(variant, "technical").weighted == _layer(base, "technical").weighted
    expected = base.final_score - _layer(base, "macro").weighted - _layer(base, "risk").weighted
    assert variant.final_score == pytest.approx(expected, abs=1e-4)


def test_common_layers_without_sentiment_keep_technical_extra(monkeypatch):
    on(monkeypatch, "no_common_layers")
    variant = _blend(skip_sentiment=True)
    assert _layer(variant, "macro").weight == 0.0
    assert _layer(variant, "technical").weight == pytest.approx(0.30 + 0.075)


def test_per_ticker_risk_level_still_counts(monkeypatch):
    on(monkeypatch, "no_common_layers")
    variant = _blend(risk_position={"risk_level": "EXTREME", "warnings": []})
    assert _layer(variant, "risk").raw_score == pytest.approx(-0.40)


# ── 5: concentración sobre lo invertido ───────────────────────────────────────

def _positions(**values):
    return {t: planner.PositionSnapshot(t, 1, v, v, v / 1000) for t, v in values.items()}


def test_invested_fraction_is_one_unless_candidate_on(monkeypatch):
    positions = _positions(AAA=200, BBB=250)
    assert planner._invested_fraction(positions, 1000) == 1.0
    on(monkeypatch, "concentration_on_invested")
    assert planner._invested_fraction(positions, 1000) == pytest.approx(0.45)


def test_concentration_measured_on_invested(monkeypatch):
    # 20% del total con 45% invertido = 44% de lo invertido: concentración fuerte.
    action, *_ = planner._sell_guard(score=0.10, conv=0.6, w_cur=0.20, w_opt=0.10, delta=-0.10)
    assert action == planner.DecisionType.HOLD
    action, *_ = planner._sell_guard(score=0.10, conv=0.6, w_cur=0.20, w_opt=0.10, delta=-0.10,
                                     invested_fraction=0.45)
    assert action == planner.DecisionType.SELL_PARTIAL


def test_independent_sell_target_scales_with_invested():
    def decision(fraction):
        return planner.DecisionIntent(
            ticker="AAA", action=planner.DecisionType.SELL_PARTIAL, reason_primary="", reason_secondary=None,
            current_weight=0.20, target_weight=0.05, delta_weight=-0.15, score=0.0,
            theoretical_ars=150.0, invested_fraction=fraction)
    assert planner._independent_sell_amount(decision(1.0), 1000) == 0.0
    # objetivo 25% de lo invertido = 11,25% del total -> independiente 8,75% de 1000
    assert planner._independent_sell_amount(decision(0.45), 1000) == pytest.approx(87.5)


# ── 2 y 3: optimizer ──────────────────────────────────────────────────────────

def _frames(tickers, days=160, seed=7):
    rng = np.random.default_rng(seed)
    idx = pd.date_range("2026-01-01", periods=days, freq="B")
    return {t: pd.DataFrame({"Close": 100 * np.cumprod(1 + rng.normal(0.0008, 0.015, days))}, index=idx)
            for t in tickers}


def _pin_core(monkeypatch, tickers):
    """La fachada optimizer.py deja monkeypatches de otros tests pegados en el core:
    fijar acá lo que estos tests necesitan."""
    frames = _frames(tickers)
    returns = pd.DataFrame({t: f["Close"].pct_change().dropna() for t, f in frames.items()})
    monkeypatch.setattr(opt, "_fetch_returns", lambda universe, history_frames=None: returns[list(universe)])
    monkeypatch.setattr(opt, "_select_method", lambda *a, **k: ("BLACK_LITTERMAN", "test"))
    monkeypatch.setattr(opt, "_get_risk_gate_state", lambda *a, **k: ("NORMAL", ""))


def _run(monkeypatch, scores, positions, cash, captured):
    def fake_bl(returns, universe, score_map, **kw):
        captured.update(w_max=dict(zip(universe, kw["w_max_arr"])), cash_asset=kw.get("cash_asset"))
        return np.full(len(universe), 1.0 / len(universe)), "BLACK_LITTERMAN", "fake"
    monkeypatch.setattr(opt, "_optimize_black_litterman", fake_bl)
    _pin_core(monkeypatch, list(positions))
    total = sum(positions.values()) + cash
    return opt.run_optimizer(
        current_positions=[{"ticker": t, "market_value": v} for t, v in positions.items()],
        portfolio_value_ars=total, cash_ars=cash, macro_regime={"market": "neutral"}, vix=15,
        synthesis_results=[NS(ticker=t, final_score=s, confidence=0.6, conviction=0.6)
                           for t, s in scores.items()],
        market_assets=[], history_frames=_frames(list(positions)), write_diagnostics=False)


def test_optimizer_follows_planner_caps_unbuyable_at_current(monkeypatch):
    # AAA: score +0,05 (el planner no compra bajo +0,08) y 5% de la cartera.
    scores = {"AAA": 0.05, "BBB": 0.20, "CCC": 0.20}
    positions = {"AAA": 50.0, "BBB": 125.0, "CCC": 125.0}
    base, variant = {}, {}
    _run(monkeypatch, scores, positions, 700.0, base)
    on(monkeypatch, "optimizer_follows_planner")
    _run(monkeypatch, scores, positions, 700.0, variant)
    budget = 0.30  # cash reservado: el optimizer reparte el 30% invertido
    assert base["w_max"]["AAA"] == pytest.approx(0.35)
    assert variant["w_max"]["AAA"] == pytest.approx(0.05 / budget)
    assert variant["w_max"]["BBB"] == base["w_max"]["BBB"]


def test_optimizer_follows_planner_respects_w_min(monkeypatch):
    scores = {"AAA": 0.0, "BBB": 0.20}
    positions = {"AAA": 1.0, "BBB": 300.0}
    on(monkeypatch, "optimizer_follows_planner")
    captured = {}
    _run(monkeypatch, scores, positions, 699.0, captured)
    assert captured["w_max"]["AAA"] == pytest.approx(opt.W_MIN)


def test_cash_as_asset_moves_cash_into_budget_only_with_bl(monkeypatch):
    scores = {"AAA": 0.2, "BBB": 0.2}
    positions = {"AAA": 150.0, "BBB": 150.0}
    captured = {}
    base = _run(monkeypatch, scores, positions, 700.0, captured)
    assert captured["cash_asset"] is False
    assert base.optimization.reserved_cash_weight == pytest.approx(0.70)
    on(monkeypatch, "cash_as_asset")
    variant = _run(monkeypatch, scores, positions, 700.0, captured)
    assert captured["cash_asset"] is True
    assert variant.optimization.reserved_cash_weight == 0.0
    assert variant.optimization.optimizable_budget == pytest.approx(1.0)


def test_cash_as_asset_keeps_reserved_cash_when_bl_falls_back(monkeypatch):
    def fallback(returns, universe, score_map, **kw):
        return np.full(len(universe), 1.0 / len(universe)), "FALLBACK_MAX_SHARPE", "fake"
    monkeypatch.setattr(opt, "_optimize_black_litterman", fallback)
    _pin_core(monkeypatch, ["AAA", "BBB"])
    on(monkeypatch, "cash_as_asset")
    report = opt.run_optimizer(
        current_positions=[{"ticker": "AAA", "market_value": 150.0}, {"ticker": "BBB", "market_value": 150.0}],
        portfolio_value_ars=1000.0, cash_ars=700.0, macro_regime={"market": "neutral"}, vix=15,
        synthesis_results=[NS(ticker=t, final_score=0.2, confidence=0.6, conviction=0.6) for t in ("AAA", "BBB")],
        market_assets=[], history_frames=_frames(["AAA", "BBB"]), write_diagnostics=False)
    assert report.optimization.reserved_cash_weight == pytest.approx(0.70)


def test_black_litterman_cash_asset_can_hold_cash():
    pytest.importorskip("pypfopt")
    frames = _frames(["AAA", "BBB", "CCC"], days=260)
    returns = pd.DataFrame({t: f["Close"].pct_change().dropna() for t, f in frames.items()})
    weights, engine, note = opt._optimize_black_litterman(
        returns, ["AAA", "BBB", "CCC"], {"AAA": 0.0, "BBB": 0.0, "CCC": 0.0},
        w_max_arr=np.full(3, 0.40), write_diagnostics=False, cash_asset=True)
    assert engine == "BLACK_LITTERMAN" and "cash as asset" in note
    assert weights.sum() <= 1.0 + 1e-6
    assert all(w >= opt.W_MIN - 1e-9 for w in weights)


# ── Herramienta del A/B ───────────────────────────────────────────────────────

def test_ab_rerun_arguments():
    from scripts.ab_rerun import parse_extra
    assert parse_extra([]) == ({}, [])
    assert parse_extra(["delta_band_mult=3", "v4=cash_as_asset,no_common_layers"]) == (
        {"delta_band_mult": 3}, ["cash_as_asset", "no_common_layers"])
    with pytest.raises(ValueError):
        parse_extra(["v4=banda_x3"])
    with pytest.raises(SystemExit):
        parse_extra(["capital=3m"])
