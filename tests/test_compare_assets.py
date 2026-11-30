"""Tests deterministas (sin red ni DB) de /comparar."""
from __future__ import annotations

from datetime import date
from pathlib import Path
import re

import numpy as np
import pandas as pd
import pytest

from src.analysis.compare_assets import (
    build_side,
    comparison_rows,
    render_comparison,
    resolve_inputs,
    rsi_label,
)
from src.analysis.relative_strength import compute_rs_panel
from src.analysis.stock_scans import features_panel
from src.core.telegram_format import validate_telegram_html

ROOT = Path(__file__).resolve().parents[1]
IDX = pd.bdate_range("2025-07-01", periods=360)


def _ohlcv():
    rng = np.random.RandomState(11)
    t = np.arange(len(IDX), dtype=float)
    close = {"SPY": 400 + 0.2 * t, "UP": 50 + 0.4 * t, "DOWN": 300 - 0.5 * t}
    for i in range(24):
        close[f"N{i:02d}"] = 80 * np.cumprod(1 + rng.normal(0.0002, 0.012, len(IDX)))
    closes = pd.DataFrame(close, index=IDX)
    return {
        "Close": closes,
        "High": closes * 1.01,
        "Low": closes * 0.99,
        "Volume": pd.DataFrame(1e6, index=IDX, columns=closes.columns),
    }


def _sides(b_symbol="DOWN", b_reason=None):
    o = _ohlcv()
    month = compute_rs_panel(o["Close"], lookback=21)
    rs63 = compute_rs_panel(o["Close"])
    feats = features_panel(o, ["UP", "DOWN"])
    a = build_side("UP", "UP", None, month=month, rs63=rs63, feats=feats)
    b = build_side("DOWNX" if b_symbol is None else "DOWN", b_symbol, b_reason, month=month, rs63=rs63, feats=feats)
    return a, b, month, rs63


def test_rows_side_by_side_match_modules():
    a, b, month, rs63 = _sides()
    rows = {label: (va, vb) for label, va, vb in comparison_rows(a, b)}
    assert rows["RS 1 mes"][0] == f"{month.get('UP').rs:.0f}"
    assert rows["RS 63r"][1] == f"{rs63.get('DOWN').rs:.0f}"
    assert rows["SMA50>SMA200"] == ("sí", "no")
    assert rows["Pend. SMA200"] == ("sí", "no")
    assert rows["Precio>SMA50"] == ("sí", "no")
    assert rows["Extensión ATR"][0].startswith("+") and rows["Extensión ATR"][1].startswith("-")
    assert rows["Lectura RSI"] == ("sobrecompra", "sobreventa")       # tendencias lineales puras
    assert len(rows) == 11
    assert all(v != "-0" for v in rows["Δ RS 1m (5r)"])


def test_side_without_usd_underlying_shows_reason_and_sd():
    a, b, *_ = _sides(b_symbol=None, b_reason="acción local sin ADR mapeado")
    rows = comparison_rows(a, b)
    assert all(vb == "s/d" for _, _, vb in rows)
    text = render_comparison(a, b, as_of=date(2026, 11, 27), earnings={}, universe_count=26)
    assert "DOWNX: acción local sin ADR mapeado" in text


@pytest.mark.parametrize(("v", "label"), [(75, "sobrecompra"), (25, "sobreventa"), (50, "neutral"), (65, "intermedio"), (None, "s/d")])
def test_rsi_label(v, label):
    assert rsi_label(v) == label


def test_render_is_valid_html_escaped_and_short():
    a, b, *_ = _sides()
    text = render_comparison(a, b, as_of=date(2026, 11, 27), earnings={"DOWN": date(2026, 12, 2)}, universe_count=26)
    assert "<pre>" in text and "SMA50&gt;SMA200" in text and "&amp;gt;" not in text
    assert "⚠️ DOWN reporta el 02/12" in text
    assert "Lectura, no recomendación; no cambia planes." in text and len(text) < 4096
    ok, errors = validate_telegram_html(text)
    assert ok, errors


def test_resolve_inputs():
    assert resolve_inputs(["nvda", "amd"]) == ["NVDA", "AMD"]
    for bad in (["NVDA"], ["NVDA", "nvda"], ["A", "B", "C"], ["<b>", ""]):
        with pytest.raises(ValueError):
            resolve_inputs(bad)


def test_sources_are_read_only():
    for path in ("src/analysis/compare_assets.py", "scripts/run_compare_assets.py"):
        text = (ROOT / path).read_text(encoding="utf-8")
        assert re.search(r"\b(INSERT INTO|UPDATE \w+ SET|DELETE FROM)\b", text) is None
        assert re.search(r"(INTO|UPDATE|FROM|JOIN|TABLE)\s+decision_log", text, re.I) is None


def test_bot_registers_comparar_and_keeps_native_menu():
    import scripts.telegram_bot as bot

    assert callable(bot.compare_assets_handler)
    assert "comparar" not in {c for c, _ in bot.BOT_COMMAND_SPECS}
    assert bot.COMPARE_TICKER_RE.match("BRK-B") and not bot.COMPARE_TICKER_RE.match("<b>")
    assert "<code>/comparar NVDA AMD</code>" in bot.help_text() and len(bot.help_text()) < 4096
    assert 'CommandHandler("comparar",' in (ROOT / "scripts/telegram_bot.py").read_text(encoding="utf-8")
