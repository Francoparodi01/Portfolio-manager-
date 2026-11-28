"""Features técnicas PIT (sólo velas finales anteriores al momento de decidir) y reglas del PM determinista."""
from __future__ import annotations

from datetime import datetime, timedelta
from decimal import ROUND_DOWN, Decimal

from .config import PMConfig
from .models import NY, ZERO, bar_is_final

Q4 = Decimal("0.0001")
Q2 = Decimal("0.01")


def _mean(xs: list[Decimal]) -> Decimal:
    return sum(xs, ZERO) / len(xs)


def compute_features(store, symbol: str, asof: datetime, benchmark: str = "SPY") -> dict | None:
    d = asof.astimezone(NY).date()
    bars = [b for b in store.bars_between(symbol, d - timedelta(days=420), d) if bar_is_final(b.session_date, asof)]
    if not bars:
        return None
    n = len(bars)
    c = [b.close for b in bars]
    out: dict = {"symbol": symbol, "asof_session": bars[-1].session_date.isoformat(), "bars": n, "close": c[-1]}
    if n >= 20:
        out["sma20"] = _mean(c[-20:])
        out["high20"] = max(b.high for b in bars[-20:])
        out["low20"] = min(b.low for b in bars[-20:])
    if n >= 50:
        out["sma50"] = _mean(c[-50:])
    if n >= 15:
        trs = [max(b.high - b.low, abs(b.high - p.close), abs(b.low - p.close)) for p, b in zip(bars[-15:-1], bars[-14:], strict=True)]
        out["atr14"] = _mean(trs)
        out["atr_pct"] = out["atr14"] / c[-1]
    for k in (20, 60):
        if n > k:
            out[f"ret{k}"] = c[-1] / c[-1 - k] - 1
    if benchmark and symbol != benchmark:
        spy = compute_features(store, benchmark, asof, benchmark="")
        for k in (20, 60):
            if spy and f"ret{k}" in out and f"ret{k}" in spy:
                out[f"rs{k}"] = out[f"ret{k}"] - spy[f"ret{k}"]
    if "sma20" in out and "atr14" in out and out["atr14"] > 0:
        out["dist_sma20_atr"] = (c[-1] - out["sma20"]) / out["atr14"]
    return {k: (v.quantize(Q4) if isinstance(v, Decimal) else v) for k, v in out.items()}


def rule_view(f: dict | None, cfg: PMConfig, held: bool, current_stop: Decimal | None) -> dict:
    """Propuesta determinista: elegibilidad de compra, stop/objetivos por ATR, salida y trailing."""
    if not f:
        return {"buy_eligible": False, "buy_blockers": ["SIN_DATOS"], "tradable": False}
    blockers = []
    if f["bars"] < cfg.min_bars or "sma50" not in f or "atr14" not in f:
        blockers.append("DATOS_INSUFICIENTES")
        return {"buy_eligible": False, "buy_blockers": blockers, "tradable": False}
    close, sma20, sma50, atr = f["close"], f["sma20"], f["sma50"], f["atr14"]
    if close <= sma50:
        blockers.append("DEBAJO_SMA50")
    if sma20 <= sma50:
        blockers.append("SMA20_DEBAJO_SMA50")
    if f.get("rs60") is None or f["rs60"] <= 0:
        blockers.append("SIN_FUERZA_RELATIVA_60")
    if f.get("dist_sma20_atr") is not None and f["dist_sma20_atr"] > Decimal("1.5"):
        blockers.append("EXTENDIDA")
    stop = (close - cfg.stop_atr_mult * atr).quantize(Q2, rounding=ROUND_DOWN)
    out = {"buy_eligible": not blockers and not held, "buy_blockers": blockers, "tradable": stop > 0}
    if stop > 0:
        r = close - stop
        tg = [{"price": str((close + t.r * r).quantize(Q2)), "sell_pct": str(t.sell_pct)} for t in cfg.targets_r]
        if tg:
            tg[-1]["sell_pct"] = "100"
        out.update(proposed_stop=str(stop), proposed_targets=tg)
    if held:
        out["exit_signal"] = close < sma50
        out["exit_reason"] = "QUIEBRE_SMA50" if close < sma50 else None
        trail = (close - cfg.trailing_atr_mult * atr).quantize(Q2, rounding=ROUND_DOWN)
        if current_stop is not None and current_stop < trail < close:
            out["trail_stop"] = str(trail)
    return out


def watch_zone(f: dict) -> tuple[Decimal, Decimal] | None:
    if not f or "sma20" not in f or "atr14" not in f:
        return None
    lo = (f["sma20"] - f["atr14"] / 2).quantize(Q2)
    hi = (f["sma20"] + f["atr14"] / 4).quantize(Q2)
    return (lo, hi) if lo > 0 else None
