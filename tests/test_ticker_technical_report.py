from datetime import datetime, timezone
from dataclasses import asdict

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.figure import Figure
import numpy as np
import pandas as pd

from src.analysis.ticker_technical_report import (
    CHART_VISIBLE_CANDLES,
    DEFAULT_CANDLE_LIMIT,
    TickerDecisionContext,
    TickerPositionContext,
    TickerTechnicalReport,
    _chart_identity_label,
    _chart_source_label,
    _follow_up_sentence,
    _frame_stats,
    _horizon_lines,
    _level_label_layout,
    _log_volume_quality,
    _macd_label,
    _moving_average_series,
    _style_moving_average_lines,
    _sma_legend_label,
    _render_momentum_chart,
    _render_price_volume_chart,
    build_ticker_technical_report,
    normalize_ticker,
    render_ticker_technical_chart,
    render_ticker_technical_charts,
    render_ticker_telegram_report,
)
from src.analysis.technical import Signal
from src.core.telegram_format import validate_telegram_html


def _frame(rows: int = 220) -> pd.DataFrame:
    index = pd.date_range(
        datetime(2026, 1, 1, tzinfo=timezone.utc),
        periods=rows,
        freq="D",
    )
    closes = [100 + i * 0.45 + ((i % 9) - 4) * 0.08 for i in range(rows)]
    frame = pd.DataFrame(
        {
            "Open": [c - 0.35 for c in closes],
            "High": [c + 1.25 for c in closes],
            "Low": [c - 1.10 for c in closes],
            "Close": closes,
            "Volume": [1000 + (i % 12) * 35 for i in range(rows)],
            "Source": ["COCOS"] * rows,
        },
        index=index,
    )
    frame.attrs["candle_sources"] = ("COCOS",)
    frame.attrs["candle_source_counts"] = {"COCOS": rows}
    frame.attrs["has_reconstructed_candles"] = False
    return frame


def _correction_frame() -> pd.DataFrame:
    rows = 260
    index = pd.date_range(
        datetime(2026, 1, 1, tzinfo=timezone.utc),
        periods=rows,
        freq="D",
    )
    closes = []
    for i in range(rows):
        if i < 160:
            closes.append(100 + i * 0.45)
        elif i < 225:
            closes.append(172 + (i - 160) * 3.2)
        else:
            closes.append(380 - (i - 225) * 2.7)
    frame = pd.DataFrame(
        {
            "Open": [c + 0.5 for c in closes],
            "High": [c + 4.0 for c in closes],
            "Low": [c - 4.0 for c in closes],
            "Close": closes,
            "Volume": [1000 + (i % 8) * 60 for i in range(rows)],
            "Source": ["COCOS"] * rows,
        },
        index=index,
    )
    frame.attrs["candle_sources"] = ("COCOS",)
    frame.attrs["candle_source_counts"] = {"COCOS": rows}
    frame.attrs["has_reconstructed_candles"] = False
    return frame


def test_ticker_report_renders_context_and_valid_telegram_html():
    report = build_ticker_technical_report(
        "nvda",
        _frame(),
        position=TickerPositionContext(
            quantity=3,
            current_price=199.0,
            market_value_ars=597_000,
            portfolio_weight=0.12,
            snapshot_at="2026-07-27T15:00:00Z",
        ),
        latest_decision=TickerDecisionContext(
            decision_id=42,
            decided_at="2026-07-25T15:00:00Z",
            decision="BUY",
            status="EXECUTED",
            final_score=0.23,
            source="execution_plan",
        ),
    )

    text = render_ticker_telegram_report(report)

    assert "NVDA - " in text
    assert "Señal operativa" in text
    assert "Score técnico interno" in text
    assert "BUY ≥ <code>+3.5</code>" in text
    assert "SELL ≤ <code>-3.5</code>" in text
    assert "escala teórica -12/+12" not in text
    assert "sin calibración predictiva aprobada" in text
    assert "no es probabilidad ni retorno esperado" in text
    assert "Experimento técnico v2" in text
    assert "Shadow no calibrado: no modifica /analisis, planes ni órdenes." in text
    assert "Tesis" in text
    assert "Qué cambiaría la visión" in text
    assert "Riesgos actuales" in text
    assert "Datos del análisis" in text
    assert "Contexto cartera" in text
    assert "Última decisión registrada" in text
    assert text.index("Resultado:") < text.index("Precio:")
    assert text.index("Qué cambiaría la visión") < text.index("<b>Detalle técnico</b>")
    assert text.index("Contexto cartera") < text.index("<b>Detalle técnico</b>")
    assert text.index("<b>Detalle técnico</b>") < text.index("Score técnico interno")
    assert text.index("<b>Detalle técnico</b>") < text.index("Experimento técnico v2")
    assert "Modo: <b>read-only</b>" in text
    assert "Fecha: <b>2026-07-25 12:00 ART</b>" in text
    assert "Confianza argumentada" not in text
    assert not text.rstrip().endswith("no cambia thresholds.</i>")
    valid, errors = validate_telegram_html(text)
    assert valid, errors


def test_ticker_report_renders_hold_without_position_as_wait():
    frame = _correction_frame()
    report = TickerTechnicalReport(
        ticker="MU",
        signal=Signal(
            ticker="MU",
            signal="HOLD",
            strength=0.94,
            score_raw=-0.70,
            reasons=["EMA12 < EMA26", "MACD bajista"],
            price_usd=float(frame["Close"].iloc[-1]),
            technical_regime="RANGE",
            trend_score=0.40,
        ),
        frame=frame,
        data_source="market_candles",
        asset_type="CEDEAR",
    )

    text = render_ticker_telegram_report(report)

    assert "MU - esperar" in text
    assert "no abrir posición" in text
    assert "Señal operativa: <b>SIN ENTRADA</b>" in text
    assert "Neutralidad interna: <b>94%</b>" in text
    assert "Soporte inmediato" in text
    assert "Soporte crítico" in text
    assert "Invalidación: cierre sostenido debajo" in text
    assert "<b>Tesis</b>" in text
    assert "Momentum corto plazo deteriorado" in text
    assert "Recuperar $" in text
    assert "▼ " in text
    assert "Resultado: <b>No abrir posición</b>." in text
    assert "Soporte inmediato: <b>$" in text
    assert "–" in text
    assert "Razones tecnicas" not in text
    assert "CEDEAR/precio local" in text
    assert text.index("<b>Advertencias</b>") < text.index("Recuperación:")
    valid, errors = validate_telegram_html(text)
    assert valid, errors


def test_ticker_report_consolidates_data_quality_warnings():
    frame = _correction_frame()
    frame.loc[frame.index[-58:], "Volume"] = 0.0
    frame.loc[frame.index[-58:], "Source"] = "internal_snapshot"
    frame.attrs["candle_sources"] = ("COCOS", "internal_snapshot")
    frame.attrs["candle_source_counts"] = {"COCOS": 202, "internal_snapshot": 58}
    frame.attrs["has_reconstructed_candles"] = True
    report = build_ticker_technical_report("AMD", frame, asset_type="CEDEAR")

    text = render_ticker_telegram_report(report)

    assert text.count("CEDEAR/precio local") == 1
    assert text.count("faltan datos informados en las últimas 58 velas") == 1
    assert text.count("Volumen reciente incompleto (ver Advertencias)") == 1
    assert "Falta volumen reciente" not in text
    assert text.index("<b>Advertencias</b>") < text.index("Recuperación:")
    valid, errors = validate_telegram_html(text)
    assert valid, errors


def test_ticker_report_labels_manual_execution_as_human_without_linked_plan():
    report = build_ticker_technical_report(
        "AMD",
        _frame(),
        latest_decision=TickerDecisionContext(
            decision_id=756,
            decided_at="2026-08-04T18:00:00Z",
            decision="BUY",
            status="EXECUTED_MANUAL",
            final_score=0.0,
            source="broker_movement",
        ),
    )

    text = render_ticker_telegram_report(report)

    assert "manual sin plan vinculado; no señal del bot" in text
    assert "score +0.000" in text
    valid, errors = validate_telegram_html(text)
    assert valid, errors


def test_ticker_report_names_recovery_reference_when_price_is_above_moving_averages():
    frame = _frame()
    frame.loc[frame.index[-20:], "High"] += 20.0
    report = build_ticker_technical_report("AAL", frame)
    stats = _frame_stats(frame)

    assert all(stats["last"] > stats[f"sma_{period}"] for period in (20, 50, 200))
    assert stats["resistance_low"] > stats["last"]
    text = render_ticker_telegram_report(report)
    recovery = text.split("Recuperación: <b>", 1)[1].split("</b>", 1)[0]
    assert f"supera la referencia de recuperación {recovery}" in text
    assert "recupera las medias" not in text
    assert "recupera medias" not in text
    assert f"referencia de recuperación {recovery}" in _follow_up_sentence(report, stats)
    valid, errors = validate_telegram_html(text)
    assert valid, errors


def test_ticker_report_distinguishes_positive_macd_line_from_negative_histogram():
    stats = {
        "ema_12": 11230.0,
        "ema_26": 11180.0,
        "macd_hist": -5.0,
        "macd_hist_prev": -10.0,
        "rsi_14": 53.9,
    }

    short_horizon = _horizon_lines(stats)[-1]

    assert "EMA12 &gt; EMA26" in short_horizon
    assert "MACD línea positiva | histograma negativo, mejorando" in short_horizon
    assert "<b>Mixto</b>" in short_horizon
    assert "MACD negativo" not in short_horizon
    assert _macd_label({}) == "línea N/A | histograma N/A"


def test_ticker_report_chart_writes_png(tmp_path):
    report = build_ticker_technical_report("TSM", _frame())
    chart_path = render_ticker_technical_chart(report, tmp_path / "tsm.png")

    assert chart_path.exists()
    assert chart_path.read_bytes().startswith(b"\x89PNG")


def test_ticker_report_charts_write_price_and_momentum_pngs(tmp_path):
    report = build_ticker_technical_report("TSM", _frame(rows=260))
    chart_paths = render_ticker_technical_charts(report, tmp_path / "tsm.png")

    assert len(chart_paths) == 2
    assert chart_paths[0].name == "tsm.png"
    assert chart_paths[1].name == "tsm_momentum.png"
    for chart_path in chart_paths:
        assert chart_path.exists()
        assert chart_path.read_bytes().startswith(b"\x89PNG")


def test_chart_moving_average_requires_full_window_without_interpolation():
    frame = _frame(rows=25)
    series = _moving_average_series(frame, 20)

    assert series.iloc[:19].isna().all()
    assert pd.notna(series.iloc[19])
    assert pd.notna(series.iloc[-1])


def test_chart_level_label_layout_offsets_close_levels():
    layout = _level_label_layout(
        [
            (100.0, "soporte", "#ff6b6b"),
            (104.0, "recuperacion", "#ffd166"),
        ],
        (80.0, 120.0),
    )

    assert [item[0] for item in layout] == [100.0, 104.0]
    assert layout[1][1] - layout[0][1] >= 40.0 * 0.16


def test_chart_level_label_layout_offsets_levels_within_15_pct():
    layout = _level_label_layout(
        [
            (100.0, "soporte", "#ff6b6b"),
            (110.0, "recuperacion", "#ffd166"),
        ],
        (80.0, 160.0),
    )

    assert [item[0] for item in layout] == [100.0, 110.0]
    assert layout[1][1] - layout[0][1] >= 80.0 * 0.12


def test_chart_styles_sma_overlays_behind_price():
    class FakeLine:
        def __init__(self, label):
            self.label = label
            self.alpha = None
            self.zorder = None

        def get_label(self):
            return self.label

        def set_alpha(self, value):
            self.alpha = value

        def set_zorder(self, value):
            self.zorder = value

    class FakeAxis:
        lines = [FakeLine("SMA20"), FakeLine("otra")]

    axis = FakeAxis()
    _style_moving_average_lines(axis, {"SMA20", "SMA50", "SMA200"})

    assert axis.lines[0].zorder is not None
    assert axis.lines[0].alpha is not None
    assert axis.lines[1].zorder is None
    assert axis.lines[1].alpha is None


def test_chart_sma_legend_label_uses_latest_series_value():
    frame = _frame(rows=220)

    assert _sma_legend_label(frame, 20, "SMA20").startswith("SMA20 $")
    assert _sma_legend_label(frame, 300, "SMA300") == "SMA300"


def test_volume_quality_logs_trailing_missing_volume(caplog):
    frame = _frame(rows=80)
    frame.loc[frame.index[-4:], "Volume"] = 0.0
    frame.attrs["candle_source_counts"] = {"COCOS": 76, "internal_snapshot": 4}

    with caplog.at_level("WARNING", logger="src.analysis.ticker_technical_report"):
        _log_volume_quality("MU", frame, data_source="market_candles")

    assert "MU: 4 trailing candles without reported volume" in caplog.text
    assert "internal_snapshot" in caplog.text


def test_normalize_ticker_rejects_empty_input():
    try:
        normalize_ticker("   ")
    except ValueError as exc:
        assert "ticker vacio" in str(exc)
    else:
        raise AssertionError("expected ValueError")


def _chart_report(rows=DEFAULT_CANDLE_LIMIT):
    x = np.arange(rows)
    close = 10000 + x * 4 + 600 * np.sin(x / 15)
    frame = pd.DataFrame({
        "Open": close - 25, "High": close + 100, "Low": close - 90,
        "Close": close, "Volume": 2000 + (x % 20) * 100,
    }, index=pd.bdate_range("2025-09-08", periods=rows, tz="UTC"))
    frame.attrs.update({
        "series_identity": {"interval": "1d"},
        "candle_sources": ("TRADINGVIEW_BYMA", "internal_snapshot"),
        "candle_source_counts": {"TRADINGVIEW_BYMA": rows - 2, "internal_snapshot": 2},
        "has_reconstructed_candles": True,
    })
    return build_ticker_technical_report("DEMO", frame, asset_type="CEDEAR", currency="ARS")


def test_renderers_crop_after_indicator_calculation_without_changing_report(monkeypatch, tmp_path):
    report = _chart_report()
    original_frame = report.frame.copy(deep=True)
    original_signal = asdict(report.signal)
    figures = []
    monkeypatch.setattr(Figure, "savefig", lambda self, *args, **kwargs: figures.append(self))
    _render_price_volume_chart(report, tmp_path / "price.png")
    _render_momentum_chart(report, tmp_path / "momentum.png")
    price, momentum = figures
    price_axis = price.axes[0]
    sma200 = next(line for line in price_axis.lines if line.get_label() == "SMA200")
    expected_sma = report.frame.Close.rolling(200).mean().tail(CHART_VISIBLE_CANDLES)
    np.testing.assert_allclose(sma200.get_ydata(), expected_sma)
    assert len(sma200.get_ydata()) == CHART_VISIBLE_CANDLES
    assert np.isfinite(sma200.get_ydata()).all()

    close = report.frame.Close
    expected_macd = close.ewm(span=12, adjust=False).mean() - close.ewm(span=26, adjust=False).mean()
    expected_signal = expected_macd.ewm(span=9, adjust=False).mean()
    actual_macd = next(line for line in momentum.axes[1].lines if line.get_label().startswith("MACD "))
    np.testing.assert_allclose(actual_macd.get_ydata(), expected_macd.tail(CHART_VISIBLE_CANDLES))
    np.testing.assert_allclose([bar.get_height() for bar in momentum.axes[1].patches], (expected_macd - expected_signal).tail(CHART_VISIBLE_CANDLES))
    delta = close.diff()
    gain = delta.clip(lower=0).rolling(14).mean()
    loss = (-delta.clip(upper=0)).rolling(14).mean()
    expected_rsi = 100 - 100 / (1 + gain / loss.replace(0, float("nan")))
    np.testing.assert_allclose(momentum.axes[0].lines[0].get_ydata(), expected_rsi.tail(CHART_VISIBLE_CANDLES))
    assert price_axis.get_xlim() == momentum.axes[1].get_xlim()
    np.testing.assert_array_equal(price_axis.get_xticks(), momentum.axes[1].get_xticks())
    assert price.axes[2].get_xticklabels()[-1].get_text() == report.frame.index[-1].strftime("%d/%m/%y")
    legend = [text.get_text() for text in price_axis.get_legend().get_texts()]
    exact_sma = f"{expected_sma.iloc[-1]:,.0f}".replace(",", ".")
    assert f"SMA200 ${exact_sma}" in legend
    annotations = [text for text in price_axis.texts if text.get_text().startswith(("Último", "Soporte", "Recuperación"))]
    assert len(annotations) == 4
    assert all(text.xy[0] == 1.0 and text.get_position()[0] > 1.0 for text in annotations)
    assert any(text.get_text().startswith("Soporte inmediato\n$") for text in annotations)
    assert all(not text.get_parse_math() for text in annotations)
    pd.testing.assert_frame_equal(report.frame, original_frame)
    assert asdict(report.signal) == original_signal
    plt.close("all")


def test_short_history_keeps_unavailable_sma_absent(monkeypatch, tmp_path):
    report = _chart_report(80)
    figures = []
    monkeypatch.setattr(Figure, "savefig", lambda self, *args, **kwargs: figures.append(self))
    _render_price_volume_chart(report, tmp_path / "short.png")
    labels = [line.get_label() for line in figures[0].axes[0].lines]
    assert "SMA200" not in labels
    assert "SMA50" in labels
    plt.close("all")


def test_chart_metadata_distinguishes_full_history_sources_and_unknown_identity():
    report = _chart_report(260)
    assert _chart_identity_label(report) == "DEMO · CEDEAR · ARS · Diario"
    assert _chart_source_label(report) == "Historia: 260 velas · 258 TradingView BYMA + 2 reconstruidas"
    report.asset_type = report.currency = None
    report.frame.attrs.pop("series_identity")
    assert _chart_identity_label(report) == "DEMO"
    report.data_source = "yfinance"
    report.currency = "USD"
    report.signal.candle_source_counts = {"yfinance": 260}
    assert _chart_identity_label(report) == "DEMO · USD · Diario"
    assert "yfinance" in _chart_source_label(report)
    assert "oficial" not in _chart_source_label(report)


def test_ticker_window_covers_two_years_with_full_sma200():
    assert CHART_VISIBLE_CANDLES >= 504
    assert DEFAULT_CANDLE_LIMIT >= CHART_VISIBLE_CANDLES + 200
