"""momentum-a-v1: momentum 12-1 diversificado, shadow post mercado y backtest; sin red ni base."""
from __future__ import annotations

import asyncio
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from src.analysis import momentum_shadow as M
from src.core.telegram_format import validate_telegram_html

ROOT = Path(__file__).resolve().parents[1]


def _close(n=900, seed=5, start="2023-01-02"):
    rng = np.random.RandomState(seed)
    idx = pd.bdate_range(start, periods=n)
    spy_r = rng.normal(0.0005, 0.008, n)
    c = {"SPY": 300 * np.cumprod(1 + spy_r), "TQQQ": 40 * np.cumprod(1 + 3 * spy_r), "SH": 30 * np.cumprod(1 - spy_r)}
    for k in range(60):
        drift = 0.0015 if k < 5 else rng.normal(0, 0.0003)
        c[f"S{k:02d}"] = 50 * np.cumprod(1 + spy_r + drift + rng.normal(0, 0.012, n))
    return pd.DataFrame(c, index=idx)


def test_selection_top_decile_excludes_non_equities():
    close = _close()
    picks = M.select_top(M.momentum_scores(close).iloc[-1])
    assert len(picks) == 6 and {"S00", "S01", "S02"} & set(picks)
    assert not {"TQQQ", "SH", "SPY"} & set(picks)
    assert M.select_top(pd.Series({"A": 1.0, "B": 2.0})) == []


def test_simulation_rebalances_every_21_sessions_next_close_and_band():
    close = _close()
    run = M.simulate(close, 300, 899)
    sig = [close.index.get_loc(pd.Timestamp(r["signal"])) for r in run.rebalances]
    assert sig[0] == 300 and all(b - a == M.HOLD for a, b in zip(sig, sig[1:]))
    assert not [t for t in run.trades if t["date"] == close.index[300].date()]
    assert run.exposure.iloc[5:].min() > 0.9 and run.nav.iloc[0] == pytest.approx(M.INITIAL_CAPITAL)
    free = M.simulate(close, 300, 899, cost_side=0.0).nav.iloc[-1]
    assert run.nav.iloc[-1] < free
    peso = [t for t in run.trades if t["reason"] == "peso"]
    assert len(peso) < len(run.trades)


def test_frozen_selection_is_used():
    close = _close()
    run = M.simulate(close, 300, 340, selections={300: ["S10", "S11", "S12", "S13", "S14"]})
    assert {t["symbol"] for t in run.trades if t["date"] == close.index[301].date()} == {"S10", "S11", "S12", "S13", "S14"}


def test_no_lookahead():
    close = _close()
    base = M.simulate(close, 300, 500)
    other_close = close.copy()
    other_close.iloc[501:] *= 3
    other = M.simulate(other_close, 300, 500)
    assert [(t["date"], t["symbol"], t["side"]) for t in base.trades] == [(t["date"], t["symbol"], t["side"]) for t in other.trades]


def test_backtest_and_history_render():
    close = _close(n=2100, start="2016-01-04")
    bt = M.run_backtest(close, sessions=200, capital=6_000_000)
    assert bt.run.metrics["sessions"] == 200 and bt.run.nav.iloc[0] == pytest.approx(6_000_000)
    text = M.render_backtest(bt, names={"S00": ["S00D"]}, export_dir="outputs/momentum/x")
    assert validate_telegram_html(text)[0] and "Neto:" in text and "3 veces por día" in text
    with pytest.raises(ValueError):
        M.run_backtest(close.iloc[:300], sessions=200, capital=1e6)
    h = M.run_history(close)
    assert h.oos is not None and h.seen is not None
    assert validate_telegram_html(M.render_history(h))[0]


def test_paper_view_rebalance_day_and_render():
    close = _close()
    start = close.index[-22].date()                                  # señal hoy -21 y hoy (21 ruedas después)
    view = M.paper_view(close, frozen={}, start=start)
    assert view.rebalance_today and view.next_rebalance == M.HOLD
    text = M.render_paper(view)
    assert "Operar al próximo cierre" in text and "Vender" in text and validate_telegram_html(text)[0]
    quiet = M.paper_view(close, frozen={}, start=close.index[-30].date())
    assert not quiet.rebalance_today and "Lista hoy" in M.render_paper(quiet)
    before = M.paper_view(close, frozen={}, start=date(2031, 1, 1))
    assert before.run is None and "arranca" in M.render_paper(before)


def test_momentum_calendar_is_point_in_time():
    close = _close()
    cal = M.MomentumCalendar(close, {"S00D": "S00", "S01D": "S01"})
    day = close.index[600].date()
    assert cal.list_before(day) == M.select_top(M.momentum_scores(close).iloc[599])
    assert set(cal.tickers_before(day)) <= {"S00D", "S01D"}
    assert cal.symbol("S00D") == "S00"


def test_run_momentum_amount_parser_and_bot():
    import scripts.run_momentum as rm
    import scripts.telegram_bot as bot

    assert rm.parse_amount("6m") == 6_000_000 and rm.parse_amount("500k") == 500_000
    with pytest.raises(ValueError):
        rm.parse_amount("10")
    assert "<code>/momentum</code>" in bot.help_text() and len(bot.help_text()) < 4096
    assert "/tendencia" not in bot.help_text()
    calls, messages = [], []

    async def ok(*_):
        return True

    async def noop(*_):
        pass

    async def run(*argv, **kw):
        calls.append((argv, kw))
        return "m"

    async def send(_, chat_id, msg):
        messages.append(msg)

    import pytest as _p
    mp = _p.MonkeyPatch()
    for name, fn in (("ensure_allowed_chat", ok), ("answer_loading", noop), ("run_python_script", run), ("send_text", send)):
        mp.setattr(bot, name, fn)
    mp.setattr(bot, "_multiuser_enabled", lambda: True)
    for args in ([], ["historia"], ["backtest", "ruedas=200", "capital=6m"], ["backtest", "x=1"], ["papel", "ruedas=3"]):
        asyncio.run(bot.momentum_handler(SimpleNamespace(effective_chat=SimpleNamespace(id=3)), SimpleNamespace(args=args)))
    mp.undo()
    assert calls == [
        (("scripts/run_momentum.py", "papel", "--no-telegram", "--owner-chat-id", "3"), {"timeout": 300}),
        (("scripts/run_momentum.py", "historia", "--no-telegram", "--owner-chat-id", "3"), {"timeout": 900}),
        (("scripts/run_momentum.py", "backtest", "--ruedas", "200", "--capital", "6m", "--no-telegram", "--owner-chat-id", "3"), {"timeout": 600}),
    ]
    assert messages[-2:] == [bot.MOMENTUM_USAGE, bot.MOMENTUM_USAGE]


def test_scheduler_job_flag_off_by_default_and_runs_with_telegram(monkeypatch):
    from src.scheduler import runner

    assert 'os.getenv("MOMENTUM_SHADOW_ENABLED", "false")' in (ROOT / "src/scheduler/runner.py").read_text(encoding="utf-8")
    calls = []

    class _Proc:
        returncode = 0

        async def communicate(self):
            return b"", b""

    async def fake_exec(*cmd, **kw):
        calls.append(cmd)
        return _Proc()

    monkeypatch.setattr(runner, "MOMENTUM_SHADOW_ENABLED", False)
    monkeypatch.setattr(runner.asyncio, "create_subprocess_exec", fake_exec)
    asyncio.run(runner.run_momentum_shadow_job())
    assert calls == []
    monkeypatch.setattr(runner, "MOMENTUM_SHADOW_ENABLED", True)
    monkeypatch.setattr(runner, "_is_business_day", lambda *a, **k: True)
    asyncio.run(runner.run_momentum_shadow_job())
    assert calls[0][1:] == ("scripts/run_momentum.py", "papel", "--solo-cambios")


def test_research_only():
    src = (ROOT / "src/analysis/momentum_shadow.py").read_text(encoding="utf-8")
    assert "INSERT INTO decision_log" not in src and "order_intents" not in src
