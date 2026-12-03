import json
from datetime import date

import numpy as np
import pandas as pd
import pytest

from src.analysis.sector_rotation import (
    IMPROVING,
    LAGGING,
    LEADING,
    WEAKENING,
    RRGParams,
    RotationConfig,
    forward_excess_by_quadrant,
    load_config,
    parse_date,
    quadrant,
    relative_change,
    resample_closes,
    run_rotation,
    trailing_excess,
)

PARAMS = RRGParams()
SECTORS = ("XLK", "XLE", "XLF", "XLV")


def _daily(n_days=900, seed=0, drifts=None):
    rng = np.random.default_rng(seed)
    idx = pd.bdate_range("2023-01-02", periods=n_days)
    drifts = drifts or {}
    spy = 100 * np.exp(np.cumsum(rng.normal(0.0003, 0.01, n_days)))
    data = {"SPY": spy}
    for t in SECTORS:
        noise = rng.normal(0, 0.008, n_days)
        data[t] = spy * np.exp(np.cumsum(noise + drifts.get(t, 0.0)))
    return pd.DataFrame(data, index=idx)


def _cfg(sectors=SECTORS, leaders=None):
    return RotationConfig("SPY", {s: s for s in sectors}, leaders or {}, PARAMS)


def _fetch_from(df):
    return lambda tickers, _period: df[[c for c in tickers if c in df.columns]]


def _excess(df, t, start, end, bench="SPY"):
    return (df[t].loc[end] / df[t].loc[start] - 1) - (df[bench].loc[end] / df[bench].loc[start] - 1)


def test_quadrants():
    assert quadrant(0.01, 0.01) == LEADING
    assert quadrant(0.01, -0.01) == WEAKENING
    assert quadrant(-0.01, -0.01) == LAGGING
    assert quadrant(-0.01, 0.01) == IMPROVING


def test_default_axes_are_plain_excess_vs_spy():
    """X = exceso vs SPY en 26 semanas; Y = exceso en las últimas 4. Cuentas a mano."""
    d = _daily(seed=1)
    rep = run_rotation(_cfg(), fetch=_fetch_from(d), with_stats=False, today=d.index[-1].date())
    w = resample_closes(d, "W-FRI")
    base, last, recent = w.index[-27], w.index[-1], w.index[-5]
    for p in rep.points:
        assert p.x == pytest.approx(_excess(w, p.ticker, base, last))
        assert p.y == pytest.approx(_excess(w, p.ticker, recent, last))
        assert p.quadrant == quadrant(p.x, p.y)
    assert rep.window.periods == 26 and rep.window.recent == 4 and rep.window.weekly
    assert rep.window.base == d.index[d.index <= base][-1].date()
    assert rep.window.end == d.index[-1].date()
    assert "Medición: exceso vs SPY en 26 sem" in rep.caption
    assert "reciente: últimas 4 sem" in rep.caption


def test_falling_less_is_rezagado_and_only_a_real_bounce_is_mejorando():
    """El caso que motivó el cambio de definición (02/12): caer menos no es recuperarse."""
    n = 400
    idx = pd.bdate_range("2025-01-02", periods=n)
    rng = np.random.default_rng(3)
    spy = 100 * np.exp(np.cumsum(rng.normal(0.0004, 0.005, n)))
    t = np.arange(n)
    decline = np.where(t < n - 42, 0.0, -0.004 * (t - (n - 42)))  # pierde vs SPY en las últimas 42
    slower = decline.copy()
    slower[-6:] = decline[-7] - 0.001 * np.arange(1, 7)  # sigue perdiendo, pero menos
    bounce = decline.copy()
    bounce[-6:] = decline[-7] + 0.004 * np.arange(1, 7)  # recupera contra SPY
    d = pd.DataFrame(
        {"SPY": spy, "CAE_MENOS": spy * np.exp(slower), "REBOTA": spy * np.exp(bounce), "XLF": spy * np.exp(-bounce)},
        index=idx,
    )
    cfg = _cfg(sectors=("CAE_MENOS", "REBOTA", "XLF"))
    rep = run_rotation(cfg, fetch=_fetch_from(d), with_stats=False, desde=idx[-42].date(), today=idx[-1].date())
    q = {p.ticker: p.quadrant for p in rep.points}
    assert rep.window.recent == 6
    assert q["CAE_MENOS"] == LAGGING
    assert q["REBOTA"] == IMPROVING
    assert q["XLF"] == WEAKENING  # ganó en el período y ahora pierde (espejo de REBOTA)


def test_hasta_equals_running_on_truncated_data():
    """hasta=X no usa nada posterior a X: igual que correr con los datos cortados a mano."""
    d = _daily(seed=7)
    cut = d.index[-60].date()
    a = run_rotation(_cfg(), fetch=_fetch_from(d), with_stats=False, hasta=cut, today=d.index[-1].date())
    b = run_rotation(_cfg(), fetch=_fetch_from(d.loc[: pd.Timestamp(cut)]), with_stats=False, hasta=cut, today=cut)
    assert a.as_of == cut
    assert [(p.ticker, round(p.x, 12), round(p.y, 12)) for p in a.points] == [
        (p.ticker, round(p.x, 12), round(p.y, 12)) for p in b.points
    ]


def test_history_features_do_not_look_ahead():
    w = resample_closes(_daily(seed=8), "W-FRI")
    cut = w.index[-20]
    altered = w.copy()
    altered.loc[altered.index > cut, "XLK"] *= 1.5
    for k in (4, 26):
        pd.testing.assert_series_equal(
            trailing_excess(w, "SPY", k).loc[:cut, "XLK"], trailing_excess(altered, "SPY", k).loc[:cut, "XLK"]
        )


def test_desde_short_range_is_daily_and_anchored_at_the_previous_close():
    d = _daily(seed=9)
    desde = d.index[-40].date()
    rep = run_rotation(_cfg(), fetch=_fetch_from(d), with_stats=False, desde=desde, today=d.index[-1].date())
    assert not rep.window.weekly
    assert rep.window.periods == 40
    assert rep.window.start == desde
    assert rep.window.base == d.index[-41].date()
    assert rep.window.recent == round(40 / 6.5)
    xlk = next(p for p in rep.points if p.ticker == "XLK")
    assert xlk.x == pytest.approx(_excess(d, "XLK", d.index[-41], d.index[-1]))
    assert xlk.y == pytest.approx(_excess(d, "XLK", d.index[-1 - rep.window.recent], d.index[-1]))
    assert "40 ruedas" in rep.caption


def test_desde_long_range_is_weekly():
    d = _daily(seed=10)
    rep = run_rotation(_cfg(), fetch=_fetch_from(d), with_stats=False, desde=d.index[-300].date(), today=d.index[-1].date())
    assert rep.window.weekly
    assert 55 <= rep.window.periods <= 62


@pytest.mark.parametrize(
    "case,msg",
    [
        ("corto", "al menos"),
        ("futuro", "posterior a hoy"),
        ("sin_base", "anteriores"),
    ],
)
def test_range_errors_are_value_errors(case, msg):
    d = _daily(seed=11)
    end = d.index[-1].date()
    call = {"today": end, "with_stats": False}
    if case == "corto":
        call["desde"] = d.index[-5].date()
    elif case == "futuro":
        call["hasta"] = date(end.year + 1, 1, 1)
    else:
        call["desde"] = d.index[0].date()
    with pytest.raises(ValueError, match=msg):
        run_rotation(_cfg(), fetch=_fetch_from(d), **call)


def test_forward_stats_counts_add_up():
    w = resample_closes(_daily(seed=12), "W-FRI")
    stats = forward_excess_by_quadrant(w, "SPY", trailing_excess(w, "SPY", 26), trailing_excess(w, "SPY", 4), (4, 8))
    for h in (4, 8):
        total = next(s for s in stats if s.quadrant == "Todos" and s.horizon == h)
        assert total.n == sum(s.n for s in stats if s.quadrant != "Todos" and s.horizon == h)
    assert all(0.0 <= s.hit_rate <= 1.0 for s in stats)


def test_run_rotation_offline_full_output():
    d = _daily(seed=13, drifts={"XLE": -0.0006})
    d["AAA"] = d["SPY"] * 1.01
    d["BBB"] = d["XLK"] * 0.99
    cfg = _cfg(leaders={"XLK": ["AAA", "BBB"]})
    rep = run_rotation(cfg, fetch=_fetch_from(d), focus_sector="XLK", today=d.index[-1].date())
    assert rep.png[:8] == b"\x89PNG\r\n\x1a\n"
    assert rep.stale_days == 0
    assert len(rep.caption) <= 1024
    assert rep.caption.startswith("Rotación sectorial vs SPY · semanal")
    assert "Cómo leerlo" in rep.detail
    assert "perdió contra SPY en el período, pero ahora le gana" in rep.detail
    assert "Líderes de XLK vs SPY" in rep.detail
    assert "Histórico del método" in rep.detail
    assert "no es una señal" in rep.detail
    assert {p.ticker for p in rep.points} == set(SECTORS)


def test_missing_sector_is_reported_not_fatal():
    d = _daily(seed=14)
    cfg = _cfg(sectors=("XLK", "XLE", "XLZ"))
    rep = run_rotation(cfg, fetch=_fetch_from(d), with_stats=False, today=d.index[-1].date())
    assert "Sin datos: XLZ" in rep.caption
    assert {p.ticker for p in rep.points} == {"XLK", "XLE"}


def test_sector_without_price_at_the_base_is_reported():
    d = _daily(seed=15)
    d.loc[d.index < d.index[-30], "XLV"] = np.nan  # empezó a cotizar dentro del período
    rep = run_rotation(_cfg(), fetch=_fetch_from(d), with_stats=False, today=d.index[-1].date())
    assert "Sin datos: XLV" in rep.caption


def test_missing_benchmark_raises():
    d = _daily(seed=16).drop(columns=["SPY"])
    with pytest.raises(RuntimeError, match="benchmark"):
        run_rotation(_cfg(), fetch=_fetch_from(d), today=date(2026, 1, 1))


def test_short_history_raises():
    d = _daily(n_days=60)
    with pytest.raises(ValueError, match="Historia insuficiente"):
        run_rotation(_cfg(), fetch=_fetch_from(d), today=d.index[-1].date())


def test_parse_date_formats():
    assert parse_date("01/09/2026") == date(2026, 9, 1)
    assert parse_date("2026-09-01") == date(2026, 9, 1)
    with pytest.raises(ValueError, match="DD/MM/AAAA"):
        parse_date("31/02/2026")


def test_relative_change_formula_is_unchanged():
    """relative_strength.py reutiliza esta función: exceso = retorno del ticker - retorno del benchmark."""
    closes = pd.DataFrame({"SPY": [100.0, 110.0], "XLK": [50.0, 52.0]})
    assert relative_change(closes, "SPY", 1)["XLK"] == pytest.approx(0.04 - 0.10)


def test_load_config_ignores_legacy_keys(tmp_path):
    legacy = {
        "benchmark": "SPY",
        "sectors": {"XLK": "Tecnología"},
        "params": {"smooth_span": 3, "ratio_window": 26, "momentum_lag": 4, "momentum_window": 26},
    }
    path = tmp_path / "rot.json"
    path.write_text(json.dumps(legacy), encoding="utf-8")
    assert load_config(path).params == RRGParams()
    repo = load_config()
    assert (repo.params.window, repo.params.recent, repo.params.forward_periods) == (26, 4, (4, 8))
