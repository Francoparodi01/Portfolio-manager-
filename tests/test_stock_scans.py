"""Tests deterministas (sin red ni DB) de /scan y de los indicadores compartidos con /comparar."""
from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from src.analysis import stock_scans as sc
from src.analysis.stock_scans import (
    compute_features,
    earnings_within,
    features_panel,
    local_names,
    render_scan,
    run_scan,
)
from src.core.telegram_format import validate_telegram_html

ROOT = Path(__file__).resolve().parents[1]
N = 360
IDX = pd.bdate_range("2025-07-01", periods=N)


def _flat(level=100.0):
    return np.full(N, level)


def _universe():
    """SPY + 24 de ruido + casos construidos para cada scanner."""
    rng = np.random.RandomState(3)
    close = {}
    close["SPY"] = 400 * np.cumprod(1 + np.full(N, 0.0003))
    for i in range(24):
        close[f"N{i:02d}"] = 50 * np.cumprod(1 + rng.normal(0.0002, 0.01, N))
    brk = _flat(100.0) + np.sin(np.arange(N)) * 0.5
    brk[-1] = 110.0
    close["BRK"] = brk
    t = np.arange(N, dtype=float)
    pb = 100 + 0.5 * t                     # tendencia alcista
    pb[-25:] = np.linspace(pb[-26], 0, 25) # placeholder, se ajusta abajo
    close["PB"] = pb
    close["VOL"] = _flat(80.0) + np.cos(np.arange(N)) * 0.3
    acc = _flat(60.0).copy()
    acc[-10:] = 60 + np.array([1, 2, 3, 2.5, 4, 5, 6, 5.5, 7, 8])  # 8 subas, 2 bajas
    close["ACC"] = acc
    closes = pd.DataFrame(close, index=IDX)
    # PB: último tramo baja hasta 1% sobre su SMA200 manteniendo SMA50 > SMA200.
    base = 100 + 0.5 * t
    sma200_end = pd.Series(base).rolling(200).mean().iloc[-1]
    closes.loc[IDX[-25:], "PB"] = np.linspace(base[-26], sma200_end * 1.01, 25)
    volumes = pd.DataFrame(1_000_000.0, index=IDX, columns=closes.columns)
    volumes.loc[IDX[-1], "BRK"] = 3_000_000.0
    volumes.loc[IDX[-1], "VOL"] = 2_500_000.0
    up = np.diff(acc[-11:]) > 0
    volumes.loc[IDX[-10:], "ACC"] = np.where(up, 3_000_000.0, 500_000.0)
    highs, lows = closes * 1.01, closes * 0.99
    return {"Close": closes, "High": highs, "Low": lows, "Volume": volumes}


# ---------------------------------------------------------------- indicadores


def test_features_trend_extension_and_volume():
    o = _universe()
    f = compute_features("PB", o["Close"]["PB"], o["High"]["PB"], o["Low"]["PB"], o["Volume"]["PB"])
    c = o["Close"]["PB"]
    assert f.sma50 == pytest.approx(c.iloc[-50:].mean())
    assert f.sma200 == pytest.approx(c.iloc[-200:].mean())
    assert f.sma50 > f.sma200 and f.sma200_slope > 0
    assert f.atr14 is not None and f.ext_atr == pytest.approx((f.close - f.sma50) / f.atr14)
    assert f.vol_ratio == pytest.approx(1.0)
    assert f.trend_checks == {"SMA50 &gt; SMA200": True, "pendiente SMA200 &gt; 0": True, "precio &gt; SMA50": False}


def test_rsi_bounds_and_short_history():
    up = pd.Series(np.arange(1, 100, dtype=float), index=IDX[:99])
    assert compute_features("UP", up).rsi14 is None  # zero loss: same missingness as score
    zig = pd.Series(100 + np.tile([1.0, -1.0], 60), index=IDX[:120])
    assert 40 < compute_features("Z", zig).rsi14 < 60
    short = compute_features("S", pd.Series([1.0, 2.0, 3.0], index=IDX[:3]))
    assert short.sma50 is None and short.rsi14 is None and short.sma200_slope is None
    assert short.trend_checks["SMA50 &gt; SMA200"] is None


def test_compression_percentile():
    rng = np.random.RandomState(1)
    noisy = 100 + np.cumsum(rng.normal(0, 2, N))
    noisy[-20:] = noisy[-21] + rng.normal(0, 0.01, 20)       # rango muy chico al final
    f = compute_features("CMP", pd.Series(noisy, index=IDX))
    assert f.bb_width_pct is not None and f.bb_width_pct <= sc.COMPRESSION_MAX_PERCENTILE and f.compressed


def test_stale_symbol_has_no_features():
    o = _universe()
    s = o["Close"]["N00"].copy()
    s.iloc[-1] = np.nan
    assert compute_features("N00", s) is None


# ---------------------------------------------------------------- scanners


def _feats():
    o = _universe()
    return o, features_panel(o, o["Close"].columns)


def test_scan_rupturas_volumen_acumulacion_pullback():
    o, feats = _feats()
    assert "SPY" not in feats
    brk = [h.symbol for h in run_scan("rupturas", feats, o["Close"])]
    assert brk == ["BRK", "ACC"]          # ambas rompen el máx. de 55 con volumen y sobre la SMA50
    assert [h.symbol for h in run_scan("volumen", feats)] == ["BRK", "VOL", "ACC"]  # 3,0×, 2,5×, ~1,8×
    acc = run_scan("acumulacion", feats)
    assert acc[0].symbol == "ACC" and "8/10 subas" in acc[0].detail
    pb = run_scan("pullback200", feats)
    assert "PB" in [h.symbol for h in pb]
    hit = next(h for h in pb if h.symbol == "PB")
    assert abs(hit.features.close / hit.features.sma200 - 1) <= sc.PULLBACK_MAX_DIST


def test_scan_rs_requires_week_and_month_gain_and_caps_at_five():
    o, feats = _feats()
    hits = run_scan("rs", feats, o["Close"])
    assert len(hits) <= sc.SCAN_TOP_N
    from src.analysis.relative_strength import compute_rs_panel

    week, month = compute_rs_panel(o["Close"]), compute_rs_panel(o["Close"], delta_sessions=21)
    for h in hits:
        assert week.get(h.symbol).rs_delta_1w > 0 and month.get(h.symbol).rs_delta_1w > 0
    deltas = [h.metric for h in hits]
    assert deltas == sorted(deltas, reverse=True)


def test_scan_is_deterministic_and_rejects_unknown_type():
    o, feats = _feats()
    assert run_scan("volumen", feats) == run_scan("volumen", feats)
    with pytest.raises(ValueError):
        run_scan("magia", feats)
    with pytest.raises(ValueError):
        run_scan("rs", feats)          # sin cierres
    with pytest.raises(ValueError):
        run_scan("rupturas", feats)    # sin cierres


# ---------------------------------------------------------------- earnings y nombres


def test_earnings_within_five_sessions_byma_calendar():
    today = date(2026, 11, 30)  # lunes
    events = [
        SimpleNamespace(ticker="NVDA", event_date=date(2026, 12, 3)),   # 3 ruedas
        SimpleNamespace(ticker="AMD", event_date=date(2026, 12, 10)),   # > 5 (8/12 feriado incluido)
        SimpleNamespace(ticker="OLD", event_date=date(2026, 11, 20)),   # pasado
        SimpleNamespace(ticker="KO", event_date=date(2026, 12, 2)),     # no pedido
    ]
    assert earnings_within(events, ["NVDA", "AMD", "OLD"], today=today) == {"NVDA": date(2026, 12, 3)}


def test_local_names_map_usd_symbols_back_to_cocos_tickers():
    names = local_names([
        {"ticker": "YPFD", "asset_type": "ACCIONES"},
        {"ticker": "YPF", "asset_type": "CEDEARS"},
        {"ticker": "BRKB", "asset_type": "CEDEARS"},
        {"ticker": "ALUA", "asset_type": "ACCIONES"},
    ])
    assert names == {"YPF": ["YPFD", "YPF"], "BRK-B": ["BRKB"]}


# ---------------------------------------------------------------- Telegram


def test_render_scan_html_warning_and_length():
    o, feats = _feats()
    hits = run_scan("volumen", feats)
    text = render_scan(
        "volumen", hits, names={"BRK": ["BR<K"]}, earnings={"VOL": date(2026, 12, 3)},
        as_of=date(2026, 11, 27), universe_count=len(feats),
    )
    assert "BR&lt;K</b> [BRK]" in text and "⚠️ balance 03/12" in text
    assert "ext " in text and "ATR" in text
    assert "Lectura, no recomendación; no cambia planes." in text and len(text) < 4096
    ok, errors = validate_telegram_html(text)
    assert ok, errors


@pytest.mark.parametrize("kind", sc.SCAN_TYPES)
def test_render_every_type_is_valid_html_even_empty(kind):
    text = render_scan(kind, [], names={}, earnings={}, as_of=None, universe_count=0)
    assert "Ningún nombre cumple" in text and validate_telegram_html(text)[0]


def test_sources_are_read_only():
    import re

    for path in ("src/analysis/stock_scans.py", "scripts/run_stock_scan.py"):
        text = (ROOT / path).read_text(encoding="utf-8")
        assert re.search(r"\b(INSERT INTO|UPDATE \w+ SET|DELETE FROM)\b", text) is None
        assert re.search(r"(INTO|UPDATE|FROM|JOIN|TABLE)\s+decision_log", text, re.I) is None


def test_bot_registers_scan_with_usage_and_keeps_native_menu():
    import scripts.telegram_bot as bot

    assert callable(bot.stock_scan_handler)
    assert bot.SCAN_TYPES_BOT == sc.SCAN_TYPES
    assert "scan" in {c for c, _ in bot.BOT_COMMAND_SPECS}
    assert "<code>/scan rupturas</code>" in bot.help_text() and len(bot.help_text()) < 4096
    assert 'CommandHandler("scan",' in (ROOT / "scripts/telegram_bot.py").read_text(encoding="utf-8")


# ---------------------------------------------------------------- rupturas 55 / 20 / ruedas=N


def _breakout_universe():
    """B55 rompe el máx. de 55; B20 rompe el de 20 pero no el de 55; REB rompe 20 debajo de la SMA50."""
    o = _universe()
    c, v = o["Close"].copy(), o["Volume"].copy()
    n = len(c)
    b20 = np.full(n, 100.0)
    b20[-45] = 130.0                       # pico hace 44 ruedas: dentro de 55, fuera de 20
    b20[-25:-1] = np.linspace(100, 108, 24)
    b20[-1] = 112.0                        # supera el máx. de 20 (108) pero no el de 55 (130)
    reb = np.linspace(200, 100, n)         # tendencia bajista
    reb[-1] = reb[-22] + 1                 # rebote sobre el máx. de 20, muy debajo de la SMA50
    c["B20"], c["REB"] = b20, reb
    v["B20"], v["REB"] = 1e6, 1e6
    v.loc[c.index[-1], ["B20", "REB"]] = [2.5e6, 4.0e6]
    o["Close"], o["Volume"] = c, v
    o["High"], o["Low"] = c * 1.01, c * 0.99
    return o, features_panel(o, c.columns)


def test_default_breakouts_group_by_longest_window_and_drop_rebounds():
    o, feats = _breakout_universe()
    res = sc.scan_breakouts(feats, o["Close"])
    assert res.windows == (55, 20)
    groups = dict(res.groups)
    assert [h.symbol for h in groups[55]] == ["BRK", "ACC"]
    assert [h.symbol for h in groups[20]] == ["B20"]
    assert "máx. 20" in groups[20][0].detail and "máx. 55" in groups[55][0].detail
    assert [h.symbol for h in res.below_trend] == ["REB"]
    assert all(h.features.close > h.features.sma50 for _, g in res.groups for h in g)


def test_breakouts_custom_window_and_trend_toggle():
    o, feats = _breakout_universe()
    one = sc.scan_breakouts(feats, o["Close"], windows=(30,))
    assert one.windows == (30,) and len(one.groups) == 1
    assert {h.symbol for h in one.groups[0][1]} >= {"BRK", "ACC"}
    loose = sc.scan_breakouts(feats, o["Close"], require_trend=False)
    assert "REB" in [h.symbol for h in dict(loose.groups)[20]] and loose.below_trend == ()


@pytest.mark.parametrize("bad", [5, 9, 121, 300])
def test_breakout_window_bounds(bad):
    with pytest.raises(ValueError):
        sc.validate_breakout_sessions(bad)
    assert sc.validate_breakout_sessions(10) == 10 and sc.validate_breakout_sessions(120) == 120


def test_render_breakouts_blocks_discarded_and_html():
    o, feats = _breakout_universe()
    res = sc.scan_breakouts(feats, o["Close"])
    text = sc.render_breakouts(res, names={"REB": ["RE<B"]}, earnings={"B20": date(2026, 12, 3)},
                               as_of=date(2026, 11, 27), universe_count=len(feats))
    assert text.index("Máximo de 55 ruedas") < text.index("Máximo de 20 ruedas (sin llegar al de 55)")
    assert "Descartadas por no superar la SMA50" in text and "RE&lt;B" in text
    assert "⚠️ balance 03/12" in text and "/scan rupturas ruedas=N" in text
    assert "Lectura, no recomendación; no cambia planes." in text and len(text) < 4096
    ok, errors = validate_telegram_html(text)
    assert ok, errors
    single = sc.render_breakouts(sc.scan_breakouts(feats, o["Close"], windows=(30,)), names={}, earnings={},
                                 as_of=None, universe_count=0)
    assert "(máx. 30 ruedas)" in single and "Máximo de" not in single and validate_telegram_html(single)[0]


def test_render_breakouts_empty_groups():
    res = sc.BreakoutResult(windows=(55, 20), groups=((55, ()), (20, ())), below_trend=())
    text = sc.render_breakouts(res, names={}, earnings={}, as_of=None, universe_count=0)
    assert text.count("Ninguna.") == 2 and validate_telegram_html(text)[0]


def test_bot_scan_accepts_ruedas_only_for_rupturas():
    import scripts.telegram_bot as bot

    assert bot.SCAN_RUEDAS_RE.match("ruedas=30") and not bot.SCAN_RUEDAS_RE.match("ruedas=abc")
    assert "ruedas=30" in bot.SCAN_USAGE
    src = (ROOT / "scripts/telegram_bot.py").read_text(encoding="utf-8")
    assert 'args[0] == "rupturas" and SCAN_RUEDAS_RE.match(args[1])' in src
    assert "10 <= ruedas <= 120" in src
    assert (sc.BREAKOUT_MIN_SESSIONS, sc.BREAKOUT_MAX_SESSIONS) == (10, 120)   # mismos límites que el bot


def test_breakouts_missing_sma50_is_not_reported_as_below_trend():
    index = pd.bdate_range("2026-10-01", periods=30)
    closes = pd.DataFrame({"SPY": np.arange(30) + 500.0, "SHORT": np.arange(30) + 100.0}, index=index)
    volume = pd.DataFrame(1000.0, index=index, columns=closes.columns)
    volume.loc[index[-1], "SHORT"] = 2000.0
    feats = features_panel({"Close": closes, "Volume": volume}, ["SHORT"])
    assert feats["SHORT"].sma50 is None
    result = sc.scan_breakouts(feats, closes)
    assert all(not group for _, group in result.groups)
    assert [h.symbol for h in result.below_trend] == ["SHORT"]
    text = sc.render_breakouts(result, names={}, earnings={}, as_of=index[-1].date(), universe_count=1)
    assert "Sin SMA50 disponible; tendencia no evaluable: 1" in text
    assert "Descartadas por no superar" not in text and "debajo" not in text
    assert validate_telegram_html(text)[0]


def test_breakouts_price_equal_to_sma50_is_excluded_without_claiming_below():
    o, feats = _breakout_universe()
    feature = replace(feats["B20"], sma50=feats["B20"].close)
    result = sc.scan_breakouts({"B20": feature}, o["Close"])
    assert all(not group for _, group in result.groups)
    assert [h.symbol for h in result.below_trend] == ["B20"]
    text = sc.render_breakouts(result, names={}, earnings={}, as_of=feature.as_of, universe_count=1)
    assert "Descartadas por no superar la SMA50: 1" in text
    assert "debajo" not in text and "no evaluable" not in text


@pytest.mark.parametrize("args,expected_extra", [
    (["rupturas"], []),
    (["rupturas", "ruedas=10"], ["--ruedas", "10"]),
    (["rupturas", "ruedas=30"], ["--ruedas", "30"]),
    (["rupturas", "ruedas=120"], ["--ruedas", "120"]),
    (["rupturas", "ruedas=9"], None),
    (["rupturas", "ruedas=121"], None),
    (["rupturas", "ruedas=abc"], None),
    (["volumen", "ruedas=30"], None),
    (["rupturas", "ruedas=20", "ruedas=30"], None),
])
def test_bot_scan_dispatches_valid_windows_and_rejects_invalid_input(monkeypatch, args, expected_extra):
    import scripts.telegram_bot as bot

    calls, messages = [], []

    async def allowed(*_):
        return True

    async def loading(*_):
        pass

    async def run_script(*argv, **kwargs):
        calls.append((argv, kwargs))
        return "scan result"

    async def send(_, chat_id, message):
        assert chat_id == 123
        messages.append(message)

    monkeypatch.setattr(bot, "ensure_allowed_chat", allowed)
    monkeypatch.setattr(bot, "answer_loading", loading)
    monkeypatch.setattr(bot, "run_python_script", run_script)
    monkeypatch.setattr(bot, "send_text", send)
    monkeypatch.setattr(bot, "_multiuser_enabled", lambda: True)
    asyncio.run(bot.stock_scan_handler(SimpleNamespace(effective_chat=SimpleNamespace(id=123)), SimpleNamespace(args=args)))
    if expected_extra is None:
        assert calls == [] and messages == [bot.SCAN_USAGE]
    else:
        assert calls == [(("scripts/run_stock_scan.py", "rupturas", *expected_extra, "--no-telegram", "--owner-chat-id", "123"), {"timeout": 300})]
        assert messages == ["scan result"]
