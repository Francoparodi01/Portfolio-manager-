from datetime import datetime, timedelta, timezone

from src.backtesting.macro_vintage import DAILY_STATUS, INTRADAY_STATUS, series_at

NY = "America/New_York"
# 27/11/2026 16:00 ART = 14:00 New York.
CUT = datetime(2026, 11, 27, 19, 0, tzinfo=timezone.utc)


def daily(*days_closes):
    return [dict(ts=datetime(2026, 11, d, 14, 30, tzinfo=timezone.utc).isoformat(), close=c) for d, c in days_closes]


def hourly(*start_close):  # (UTC hour, close) on the cutoff day
    return [dict(ts=datetime(2026, 11, 27, h, 30, tzinfo=timezone.utc).isoformat(), close=c) for h, c in start_close]


def test_today_comes_from_the_last_complete_hourly_bar_like_production():
    s = series_at(daily((24, 20.0), (25, 26.8), (27, 99.0)), hourly((16, 24.0), (17, 23.0), (18, 22.0)), NY, CUT)
    # 18:30 UTC bar ends 19:30 > cutoff: excluded. The daily bar of today (99) is future.
    assert s["values"] == [20.0, 26.8, 23.0]
    assert s["status"] == INTRADAY_STATUS
    assert s["latest_label"].startswith("2026-11-27T17:30")


def test_without_intraday_it_keeps_the_closed_daily_series():
    s = series_at(daily((24, 20.0), (25, 26.8)), None, NY, CUT)
    assert s["values"] == [20.0, 26.8] and s["status"] == DAILY_STATUS


def test_before_the_first_complete_bar_today_is_not_invented():
    early = CUT.replace(hour=14, minute=45)  # 09:45 NY: no 1h bar complete yet
    s = series_at(daily((24, 20.0), (25, 26.8)), hourly((14, 25.0)), NY, early)
    assert s["values"] == [20.0, 26.8] and s["status"] == DAILY_STATUS


def test_bars_from_other_days_never_stand_for_today():
    yesterday_bars = [dict(ts=(CUT - timedelta(days=1)).isoformat(), close=1.0)]
    s = series_at(daily((24, 20.0), (25, 26.8)), yesterday_bars, NY, CUT)
    assert s["values"] == [20.0, 26.8]


def test_too_short_series_is_none():
    assert series_at(daily((25, 26.8)), None, NY, CUT) is None
