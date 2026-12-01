"""Tests deterministas (sin red ni DB) de /ashadow: disparadores de compra por evento y su estudio."""
from __future__ import annotations

import asyncio
from datetime import date, datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from src.analysis import buy_triggers as bt
from src.core.telegram_format import validate_telegram_html

ROOT = Path(__file__).resolve().parents[1]
N = 320
IDX = pd.bdate_range("2025-06-02", periods=N)


def _panel():
    """SPY + 25 de ruido + un caso construido por disparador (última rueda)."""
    rng = np.random.RandomState(1)
    c = {"SPY": 400 * np.cumprod(1 + np.full(N, 0.0003))}
    for i in range(25):
        c[f"N{i:02d}"] = 50 * np.cumprod(1 + rng.normal(0.0002, 0.01, N))
    pb = 100 * np.cumprod(1 + np.full(N, 0.003))
    pb[-7:-1] = pb[-8] * np.cumprod(1 + np.array([-0.009, -0.009, -0.009, -0.009, -0.009, -0.008]))
    pb[-1] = pb[-2] * 1.015
    c["PB"] = pb
    brk = np.full(N, 100.0) + rng.normal(0, 0.3, N)
    brk[-1] = 106.0
    c["BRK"] = brk
    rsx = 50 * np.cumprod(1 + np.full(N, -0.001))
    rsx[-5:] = rsx[-6] * np.cumprod(1 + np.full(5, 0.04))
    c["RSX"] = rsx
    close = pd.DataFrame(c, index=IDX)
    vol = pd.DataFrame(1e6, index=IDX, columns=close.columns)
    vol.loc[IDX[-1], "BRK"] = 3e6
    return {"Close": close, "High": close * 1.005, "Low": close * 0.995, "Volume": vol}


def test_price_triggers_detect_constructed_cases_on_last_close():
    masks = bt.price_trigger_masks(bt.compute_indicators(_panel()))
    last = {k: set(v.columns[v.iloc[-1].values]) for k, v in masks.items()}
    assert "BRK" in last["ruptura55"] and "BRK" not in last["ruptura20"]
    assert "PB" in last["pullback"]
    assert "RSX" in last["rs_cruce"]
    assert "SPY" not in set().union(*last.values())


def test_breakout_needs_volume_and_trend():
    o = _panel()
    o["Volume"].loc[IDX[-1], "BRK"] = 1e6          # sin volumen no hay ruptura
    masks = bt.price_trigger_masks(bt.compute_indicators(o))
    assert not masks["ruptura55"]["BRK"].iloc[-1] and not masks["ruptura20"]["BRK"].iloc[-1]


def test_pullback_rejects_rsi_below_band():
    o = _panel()
    c = o["Close"].copy()
    pb = c["PB"].to_numpy().copy()
    pb[-7:-1] = pb[-8] * np.cumprod(1 + np.full(6, -0.02))   # caída fuerte: RSI < 35
    pb[-1] = max(pb[-2] * 1.015, float(c["PB"].iloc[-60:].mean()) * 1.01)
    c["PB"] = pb
    o.update({"Close": c, "High": c * 1.005, "Low": c * 0.995})
    ind = bt.compute_indicators(o)
    assert ind.rsi_min["PB"].iloc[-1] < bt.PULLBACK_RSI_MIN
    assert not bt.price_trigger_masks(ind)["pullback"]["PB"].iloc[-1]


def test_rs_percentile_matches_rank_definition_and_needs_universe():
    close = _panel()["Close"]
    rs = bt.rs_percentile_frame(close)
    row = rs.iloc[-1].dropna()
    assert row.min() == 0 and row.max() == 100 and len(row) == close.shape[1] - 1
    small = bt.rs_percentile_frame(close[["SPY", "N00", "N01"]])
    assert small.iloc[-1].isna().all()


def test_cooldown_keeps_first_event_per_window():
    mask = pd.DataFrame({"A": [True, True, False, False, True, False, False, False, False, False, False, False, True]})
    out = bt.apply_cooldown(mask, sessions=10)
    assert list(np.flatnonzero(out["A"].to_numpy())) == [0, 12]


@pytest.mark.parametrize("hour,minute,dropped", [(15, 0, True), (18, 0, True), (18, 20, False)])
def test_complete_sessions_drops_today_until_us_close(hour, minute, dropped):
    idx = pd.bdate_range("2026-11-24", "2026-11-30")
    frame = pd.DataFrame({"SPY": range(len(idx))}, index=idx)
    now = datetime(2026, 11, 30, hour + 3, minute, tzinfo=timezone.utc)   # ART = UTC-3
    out = bt.complete_sessions(frame, now=now)
    assert (out.index[-1].date() == date(2026, 11, 27)) is dropped
    later = bt.complete_sessions(frame, now=datetime(2026, 12, 1, 14, 0, tzinfo=timezone.utc))
    assert later.index[-1].date() == date(2026, 11, 30)


def test_events_to_mask_moves_non_us_days_to_next_session():
    idx = pd.bdate_range("2026-11-02", "2026-11-13")
    mask = bt.events_to_mask([(date(2026, 11, 7), "A"), (date(2026, 11, 3), "B"), (date(2026, 11, 3), "ZZ")], idx, ["A", "B"])
    assert mask.index[mask["A"]].date.tolist() == [date(2026, 11, 9)]   # sábado → lunes
    assert mask.index[mask["B"]].date.tolist() == [date(2026, 11, 3)]


def test_forward_excess_uses_next_close_entry():
    idx = pd.bdate_range("2026-01-01", periods=6)
    close = pd.DataFrame({"SPY": [100, 100, 100, 100, 100, 100.0], "A": [10, 10, 11, 12, 12, 12.0]}, index=idx)
    fx = bt.forward_excess(close, horizon=2)
    assert fx["A"].iloc[0] == pytest.approx(12 / 10 - 1)   # entra al cierre de t+1 (10), sale en t+3 (12)
    assert fx["A"].iloc[-1] != fx["A"].iloc[-1]             # sin futuro → NaN


def _study_panel():
    """W gana +2% vs SPY en las 5 ruedas siguientes a cada evento planner; L pierde."""
    rng = np.random.RandomState(5)
    n = 300
    idx = pd.bdate_range("2025-01-01", periods=n)
    c = {"SPY": 100 * np.cumprod(1 + np.full(n, 0.0002))}
    for i in range(22):
        c[f"N{i:02d}"] = 50 * np.cumprod(1 + rng.normal(0, 0.005, n))
    w = np.ones(n)
    lo = np.ones(n)
    events = list(range(220, 285, 12))
    for e in events:
        w[e + 2:e + 7] *= 1.004
        lo[e + 2:e + 7] *= 0.996
    c["W"] = 50 * np.cumprod(w)
    c["L"] = 50 * np.cumprod(lo)
    close = pd.DataFrame(c, index=idx)
    panel = {"Close": close, "High": close * 1.002, "Low": close * 0.998, "Volume": pd.DataFrame(1e6, index=idx, columns=close.columns)}
    ev_w = [(idx[e].date(), "W") for e in events]
    ev_l = [(idx[e].date(), "L") for e in events]
    return panel, ev_w, ev_l


def test_study_measures_edge_against_base_with_block_ci():
    panel, ev_w, ev_l = _study_panel()
    res = bt.run_study(panel, db_events={"planner": ev_w, "setup": ev_l}, horizons=(5,), samples=400)
    win, lose, base = res.cells[("planner", 5)], res.cells[("setup", 5)], res.cells[(bt.BASE, 5)]
    assert win.n_events == len(ev_w) and win.n_dates == len(ev_w)
    assert win.edge > 0.01 and lose.edge < -0.01
    assert win.edge_ci[0] <= win.edge <= win.edge_ci[1]
    assert base.n_events > win.n_events and base.edge == pytest.approx(0.0)
    assert res.common_start == ev_w[0][0] and ("planner", 5) in res.common_cells
    again = bt.run_study(panel, db_events={"planner": ev_w, "setup": ev_l}, horizons=(5,), samples=400)
    assert again.cells[("planner", 5)].edge_ci == win.edge_ci       # determinista (semilla fija)


def test_render_today_and_study_are_valid_telegram_html():
    panel = _panel()
    as_of, hits = bt.latest_hits(panel)
    assert as_of == IDX[-1].date() and {h.trigger for h in hits} >= {"ruptura55", "pullback", "rs_cruce"}
    resolve = bt.symbol_resolver([{"ticker": "BRK", "asset_type": "CEDEAR"}, {"ticker": "GE", "asset_type": "CEDEAR"}])
    text = bt.render_today(
        as_of=as_of, hits=hits,
        setups=[{"ticker": "TLN", "asset_type": "CEDEAR", "event_session": as_of, "trigger_price": 10290.0, "invalidation_price": 9497.68}],
        planner_ts=datetime(2026, 11, 30, 14, 56, tzinfo=timezone.utc),
        planner_buys=[{"ticker": "GE", "final_score": 0.133}, {"ticker": "BRK", "final_score": 0.09}],
        names={"BRK": ["BRK"]}, portfolio_symbols={"PB"}, resolve=resolve, earnings={"RSX": as_of},
        universe_count=28, saved=3,
    )
    assert validate_telegram_html(text)[0] and len(text) < 4096
    assert "sin evento: compra por nivel de score" in text and "coincide con: Ruptura máx. 55" in text
    assert "💼" in text and "🧭" in text and "TLN" in text and "Ledger: 3" in text
    panel_s, ev_w, ev_l = _study_panel()
    study = bt.render_study(bt.run_study(panel_s, db_events={"planner": ev_w, "setup": ev_l}, samples=200))
    assert validate_telegram_html(study)[0] and len(study) < 4096
    assert "Misma ventana que el planner" in study and "n&lt;30" in study


def test_schema_is_additive_and_keyed_by_close():
    sql = bt.SHADOW_SCHEMA_SQL
    assert "CREATE TABLE IF NOT EXISTS buy_trigger_shadow_events" in sql
    assert "uq_buy_trigger_shadow_events_close" in sql and "DROP TABLE" not in sql
    assert bt.PROTOCOL_PARAMETERS["affects_execution"] is False and bt.PROTOCOL_PARAMETERS["affects_analysis"] is False


def test_module_is_read_only_for_the_product():
    src = (ROOT / "src/analysis/buy_triggers.py").read_text(encoding="utf-8")
    for forbidden in ("INSERT INTO decision_log", "UPDATE decision_log", "order_intents", "execution_plans"):
        assert forbidden not in src


def test_bot_registers_ashadow_in_help_but_not_native_menu():
    import scripts.telegram_bot as bot

    assert callable(bot.buy_shadow_handler)
    assert "ashadow" not in {c for c, _ in bot.BOT_COMMAND_SPECS}   # menú nativo: solo flujos primarios
    assert "<code>/ashadow</code>" in bot.help_text() and len(bot.help_text()) < 4096
    assert 'CommandHandler("ashadow",' in (ROOT / "scripts/telegram_bot.py").read_text(encoding="utf-8")


@pytest.mark.parametrize("args,mode", [
    ([], "hoy"),
    (["hoy"], "hoy"),
    (["estudio"], "estudio"),
    (["ESTUDIO"], "estudio"),
    (["otro"], None),
    (["estudio", "x"], None),
])
def test_bot_ashadow_dispatch(monkeypatch, args, mode):
    import scripts.telegram_bot as bot

    calls, messages = [], []

    async def allowed(*_):
        return True

    async def loading(*_):
        pass

    async def run_script(*argv, **kwargs):
        calls.append((argv, kwargs))
        return "report"

    async def send(_, chat_id, message):
        messages.append(message)

    monkeypatch.setattr(bot, "ensure_allowed_chat", allowed)
    monkeypatch.setattr(bot, "answer_loading", loading)
    monkeypatch.setattr(bot, "run_python_script", run_script)
    monkeypatch.setattr(bot, "send_text", send)
    monkeypatch.setattr(bot, "_multiuser_enabled", lambda: True)
    asyncio.run(bot.buy_shadow_handler(SimpleNamespace(effective_chat=SimpleNamespace(id=123)), SimpleNamespace(args=args)))
    if mode is None:
        assert calls == [] and messages == [bot.ASHADOW_USAGE]
    else:
        timeout = 600 if mode == "estudio" else 300
        assert calls == [(("scripts/run_buy_shadow.py", mode, "--no-telegram", "--owner-chat-id", "123"), {"timeout": timeout})]
        assert messages == ["report"]


# ---------------------------------------------------------------- diagnósticos exploratorios (01/12)


def test_barrier_outcome_target_stop_and_time_exit():
    idx = pd.bdate_range("2026-01-01", periods=60)
    close = pd.DataFrame({"SPY": 100.0, "UP": 100.0, "DN": 100.0, "FLAT": 100.0}, index=idx)
    close.loc[idx[3]:, "UP"] = 120.0          # entra en t+1 = 100; toca +2R (R = 2 ATR) al día 3
    close.loc[idx[3]:, "DN"] = 90.0
    ind = SimpleNamespace(close=close[["UP", "DN", "FLAT"]],
                          atr14=pd.DataFrame(2.5, index=idx, columns=["UP", "DN", "FLAT"]))   # R = 5
    out, first = bt.barrier_outcomes(ind, cost=0.0, max_sessions=10)
    assert out["UP"].iloc[0] == pytest.approx(2.0) and first["UP"].iloc[0] == 1.0
    assert out["DN"].iloc[0] == pytest.approx(-1.0) and first["DN"].iloc[0] == 0.0
    assert out["FLAT"].iloc[0] == pytest.approx(0.0) and first["FLAT"].iloc[0] == 0.0     # sale por tiempo
    assert np.isnan(out["FLAT"].iloc[-1])                                                  # sin futuro
    costed, _ = bt.barrier_outcomes(ind, cost=0.0075, max_sessions=10)
    assert costed["UP"].iloc[0] == pytest.approx(2.0 - 0.0075 * 100 / 5)


def test_momentum_picks_past_winners_and_charges_turnover():
    n = 700
    idx = pd.bdate_range("2023-01-02", periods=n)
    rng = np.random.RandomState(9)
    cols = {"SPY": 100 * np.cumprod(1 + np.full(n, 0.0003))}
    for i in range(40):
        drift = 0.002 if i < 4 else 0.0
        cols[f"S{i:02d}"] = 50 * np.cumprod(1 + drift + rng.normal(0, 0.005, n))
    cols["TQQQ"] = 50 * np.cumprod(1 + np.full(n, 0.004))           # nunca entra (no es acción)
    mo = bt.momentum_backtest(pd.DataFrame(cols, index=idx), samples=200)
    assert mo is not None and mo.periods >= 15
    assert mo.cum_net > mo.cum_spy and mo.cum_net > mo.cum_ew
    assert mo.cum_net_high_cost < mo.cum_net                         # más costo, menos resultado
    assert mo.excess_ci[0] <= mo.mean_excess <= mo.excess_ci[1]


def test_study_diagnostics_are_a_second_message_and_keep_main_window():
    panel, ev_w, ev_l = _study_panel()
    plain = bt.run_study(panel, db_events={"planner": ev_w, "setup": ev_l}, samples=200)
    diag = bt.run_study(panel, db_events={"planner": ev_w, "setup": ev_l}, samples=200, diagnostics=True)
    assert plain.diagnostics is None and diag.diagnostics is not None
    assert diag.cells[("planner", 5)].edge == plain.cells[("planner", 5)].edge          # no cambia lo principal
    assert set(diag.diagnostics.barrier) == {*bt.ALL_TRIGGERS, bt.BASE}
    text = bt.render_study(diag)
    main, extra = text.split("\n\n🔬")
    assert len(main) < 4096 and len(extra) < 4096
    assert validate_telegram_html(main)[0] and validate_telegram_html("🔬" + extra)[0]
    assert "Objetivo +2R" in extra and "Momentum 12-1" in extra and "Exploratorio" in extra


def test_study_window_is_sliced_to_two_years():
    rng = np.random.RandomState(1)
    idx = pd.bdate_range("2021-01-04", periods=900)
    close = pd.DataFrame({"SPY": 100 * np.cumprod(1 + rng.normal(0.0003, 0.01, 900)),
                          **{f"N{i}": 50 * np.cumprod(1 + rng.normal(0, 0.01, 900)) for i in range(25)}}, index=idx)
    panel = {"Close": close, "High": close * 1.01, "Low": close * 0.99, "Volume": pd.DataFrame(1e6, index=idx, columns=close.columns)}
    res = bt.run_study(panel, samples=100)
    assert res.start >= idx[-bt.STUDY_SESSIONS].date()
