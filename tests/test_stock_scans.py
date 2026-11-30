"""Tests deterministas (sin red ni DB) de /scan y de los indicadores compartidos con /comparar."""
from __future__ import annotations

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
    assert compute_features("UP", up).rsi14 == pytest.approx(100.0)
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
    brk = [h.symbol for h in run_scan("rupturas", feats)]
    assert brk[0] == "BRK" and set(brk) == {"BRK", "ACC"}   # ACC también rompe máx. 20 con volumen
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
    assert "scan" not in {c for c, _ in bot.BOT_COMMAND_SPECS}
    assert "<code>/scan rupturas</code>" in bot.help_text() and len(bot.help_text()) < 4096
    assert 'CommandHandler("scan",' in (ROOT / "scripts/telegram_bot.py").read_text(encoding="utf-8")
