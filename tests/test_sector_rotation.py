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
    compute_rrg,
    forward_excess_by_quadrant,
    quadrant,
    resample_closes,
    run_rotation,
    snapshot,
)

PARAMS = RRGParams()


def _daily(n_days=900, seed=0, drifts=None):
    rng = np.random.default_rng(seed)
    idx = pd.bdate_range("2023-01-02", periods=n_days)
    drifts = drifts or {}
    spy = 100 * np.exp(np.cumsum(rng.normal(0.0003, 0.01, n_days)))
    data = {"SPY": spy}
    for t in ["XLK", "XLE", "XLF", "XLV"]:
        noise = rng.normal(0, 0.008, n_days)
        rel = np.exp(np.cumsum(noise + drifts.get(t, 0.0)))
        data[t] = spy * rel
    return pd.DataFrame(data, index=idx)


def test_quadrants():
    assert quadrant(1, 1) == LEADING
    assert quadrant(1, -1) == WEAKENING
    assert quadrant(-1, -1) == LAGGING
    assert quadrant(-1, 1) == IMPROVING


def test_no_lookahead():
    """Cambiar precios futuros no altera el RRG de una fecha anterior."""
    weekly = resample_closes(_daily(), PARAMS.frequency)
    r1, m1 = compute_rrg(weekly, "SPY", PARAMS)
    cut = weekly.index[-20]
    altered = weekly.copy()
    altered.loc[altered.index > cut, "XLK"] *= 1.5
    r2, m2 = compute_rrg(altered, "SPY", PARAMS)
    pd.testing.assert_series_equal(r1.loc[:cut, "XLK"], r2.loc[:cut, "XLK"])
    pd.testing.assert_series_equal(m1.loc[:cut, "XLK"], m2.loc[:cut, "XLK"])


def test_benchmark_identity_is_flat():
    """Un sector idéntico al benchmark no tiene RS definida (std 0 -> NaN), no inventa puntos."""
    d = _daily()
    d["CLON"] = d["SPY"]
    weekly = resample_closes(d, PARAMS.frequency)
    ratio, _ = compute_rrg(weekly, "SPY", PARAMS)
    assert ratio["CLON"].dropna().empty


def test_turning_sector_lands_in_improving():
    """Sector que cae fuerte y después empieza a recuperar vs SPY -> Mejorando."""
    d = _daily(seed=1)
    n = len(d)
    rel = np.ones(n)
    rel[: n - 15] = np.exp(np.linspace(0, -0.35, n - 15))
    rel[n - 15 :] = rel[n - 16] * np.exp(np.linspace(0, 0.02, 15))
    d["XLK"] = d["SPY"] * rel
    weekly = resample_closes(d, PARAMS.frequency)
    ratio, mom = compute_rrg(weekly, "SPY", PARAMS)
    pts = {p.ticker: p for p in snapshot(ratio, mom, {}, PARAMS.tail_length)}
    p = pts["XLK"]
    assert p.x < 0 and p.y > 0
    assert p.quadrant == IMPROVING
    assert p.rs_up_streak >= 2
    assert len(p.tail) == PARAMS.tail_length


def test_forward_stats_shapes():
    weekly = resample_closes(_daily(seed=2), PARAMS.frequency)
    ratio, mom = compute_rrg(weekly, "SPY", PARAMS)
    stats = forward_excess_by_quadrant(weekly, "SPY", ratio, mom, (4, 8))
    total4 = next(s for s in stats if s.quadrant == "Todos" and s.horizon == 4)
    assert total4.n == sum(s.n for s in stats if s.quadrant != "Todos" and s.horizon == 4)
    assert all(0.0 <= s.hit_rate <= 1.0 for s in stats)


def test_run_rotation_offline():
    d = _daily(seed=3, drifts={"XLE": -0.0006})
    leaders = d[["SPY"]].copy()
    leaders["AAA"] = d["SPY"] * 1.01
    leaders["BBB"] = d["XLK"] * 0.99
    allp = pd.concat([d, leaders[["AAA", "BBB"]]], axis=1)

    def fetch(tickers, _period):
        return allp[[t for t in tickers if t in allp.columns]]

    cfg = RotationConfig(
        benchmark="SPY",
        sectors={"XLK": "Tecnología", "XLE": "Energía", "XLF": "Financiero", "XLV": "Salud"},
        leaders={"XLK": ["AAA", "BBB"]},
        params=PARAMS,
    )
    rep = run_rotation(cfg, fetch=fetch, focus_sector="XLK", today=d.index[-1].date())
    assert rep.png[:8] == b"\x89PNG\r\n\x1a\n"
    assert rep.stale_days == 0
    assert "Rotación sectorial vs SPY" in rep.caption
    assert len(rep.caption) <= 1024
    assert "Líderes de XLK" in rep.detail
    assert "no es una señal" in rep.detail
    assert {p.ticker for p in rep.points} == {"XLK", "XLE", "XLF", "XLV"}


def test_short_history_raises():
    d = _daily(n_days=200)
    cfg = RotationConfig("SPY", {"XLK": "Tecnología"}, {}, PARAMS)
    with pytest.raises(ValueError, match="Historia insuficiente"):
        run_rotation(cfg, fetch=lambda t, p: d[[c for c in t if c in d]], today=date(2024, 1, 1))


def test_missing_sector_is_reported_not_fatal():
    d = _daily(seed=4)
    cfg = RotationConfig(
        "SPY", {"XLK": "Tecnología", "XLE": "Energía", "XLZ": "Inexistente"}, {}, PARAMS
    )
    rep = run_rotation(cfg, fetch=lambda t, p: d[[c for c in t if c in d]], with_stats=False, today=d.index[-1].date())
    assert "Sin datos: XLZ" in rep.caption
    assert {p.ticker for p in rep.points} == {"XLK", "XLE"}


def test_missing_benchmark_raises():
    d = _daily(seed=5).drop(columns=["SPY"])
    cfg = RotationConfig("SPY", {"XLK": "Tecnología"}, {}, PARAMS)
    with pytest.raises(RuntimeError, match="benchmark"):
        run_rotation(cfg, fetch=lambda t, p: d[[c for c in t if c in d]], today=date(2026, 1, 1))


def _cfg(sectors=("XLK", "XLE", "XLF", "XLV")):
    return RotationConfig("SPY", {s: s for s in sectors}, {}, PARAMS)


def _fetch_from(df):
    return lambda t, p: df[[c for c in t if c in df]]


def test_default_reports_measurement_window():
    d = _daily(seed=6)
    rep = run_rotation(_cfg(), fetch=_fetch_from(d), with_stats=False, today=d.index[-1].date())
    assert "Medición: fuerza relativa sobre 26 sem" in rep.caption
    assert "momentum: cambio a 4 sem" in rep.caption
    assert rep.window.weekly and rep.window.periods == 26
    assert rep.window.end == d.index[-1].date()


def test_hasta_equals_running_on_truncated_data():
    """hasta=X no usa nada posterior a X: igual que correr con los datos cortados a mano."""
    d = _daily(seed=7)
    cut = d.index[-60].date()
    a = run_rotation(_cfg(), fetch=_fetch_from(d), with_stats=False, hasta=cut, today=d.index[-1].date())
    b = run_rotation(
        _cfg(), fetch=_fetch_from(d.loc[: pd.Timestamp(cut)]), with_stats=False, today=cut, hasta=cut
    )
    assert a.as_of == cut
    assert [(p.ticker, round(p.x, 9), round(p.y, 9)) for p in a.points] == [
        (p.ticker, round(p.x, 9), round(p.y, 9)) for p in b.points
    ]


def test_desde_short_range_is_daily_and_sized_to_range():
    d = _daily(seed=8)
    end = d.index[-1].date()
    desde = d.index[-40].date()
    rep = run_rotation(_cfg(), fetch=_fetch_from(d), with_stats=False, desde=desde, today=end)
    assert not rep.window.weekly
    assert rep.window.periods == 40
    assert rep.window.start == desde
    assert "40 ruedas" in rep.caption


def test_desde_long_range_is_weekly():
    d = _daily(seed=9)
    end = d.index[-1].date()
    desde = d.index[-300].date()
    rep = run_rotation(_cfg(), fetch=_fetch_from(d), with_stats=False, desde=desde, today=end)
    assert rep.window.weekly
    assert 55 <= rep.window.periods <= 62


@pytest.mark.parametrize(
    "kwargs,msg",
    [
        ({"desde_offset": 5}, "al menos"),
        ({"hasta_future": True}, "posterior a hoy"),
    ],
)
def test_range_errors_are_value_errors(kwargs, msg):
    d = _daily(seed=10)
    end = d.index[-1].date()
    call = {"today": end, "with_stats": False}
    if "desde_offset" in kwargs:
        call["desde"] = d.index[-kwargs["desde_offset"]].date()
    if kwargs.get("hasta_future"):
        call["hasta"] = date(end.year + 1, 1, 1)
    with pytest.raises(ValueError, match=msg):
        run_rotation(_cfg(), fetch=_fetch_from(d), **call)


def test_parse_date_formats():
    from src.analysis.sector_rotation import parse_date

    assert parse_date("01/09/2026") == date(2026, 9, 1)
    assert parse_date("2026-09-01") == date(2026, 9, 1)
    with pytest.raises(ValueError, match="DD/MM/AAAA"):
        parse_date("31/02/2026")
