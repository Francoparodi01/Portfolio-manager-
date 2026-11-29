"""Macro as production sees it at a cutoff.

Production (src.analysis.macro.fetch_macro) downloads ``period="1mo", interval="1d"``
during the session, so the last daily bar is TODAY's bar in progress: current value =
live price, change = vs yesterday's close. The replay used to keep only closed daily
bars (today excluded) and lagged one session; on 27/11/2026 that flipped the regime
to risk_off and the gate to CAUTIOUS while production ran NORMAL (corrida 2672a328).

Here today's value is rebuilt from 1h bars: the last bar that is already complete at
the cutoff (bar start + 1h <= cutoff), dated today in the exchange time zone. If there
is none (holiday, before the open, no intraday capture) the series stays on closed
daily bars, exactly as production would see it without a bar for today.
"""
from __future__ import annotations

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

BAR = timedelta(hours=1)
INTRADAY_STATUS = "RECONSTRUCTED_INTRADAY_1H_AT_CUTOFF"
DAILY_STATUS = "RECONSTRUCTED_PREVIOUS_CLOSED_DAILY_NOT_ORIGINAL_VINTAGE"


def _dt(value) -> datetime:
    return value if isinstance(value, datetime) else datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def series_at(daily: list[dict], intraday: list[dict] | None, timezone: str, now: datetime) -> dict | None:
    """Closes as seen at ``now``: closed daily bars before today + today's last complete 1h bar.

    Returns dict(values, status, latest_label) or None with fewer than two values.
    """
    tz = ZoneInfo(timezone)
    today = now.astimezone(tz).date()
    closed = [r for r in daily if _dt(r["ts"]).astimezone(tz).date() < today]
    values = [float(r["close"]) for r in closed]
    status, latest = DAILY_STATUS, closed[-1]["ts"] if closed else None
    bars = [
        r for r in intraday or []
        if _dt(r["ts"]).astimezone(tz).date() == today and _dt(r["ts"]) + BAR <= now and r.get("close") is not None
    ]
    if bars:
        last = max(bars, key=lambda r: _dt(r["ts"]))
        values.append(float(last["close"]))
        status, latest = INTRADAY_STATUS, last["ts"]
    if len(values) < 2:
        return None
    return dict(values=values, status=status, latest_label=latest)
