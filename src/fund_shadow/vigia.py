"""Vigía: alertas intradía deterministas sobre posiciones y candidatas.

Las alertas usan el último precio disponible. La ejecución de stops y objetivos
la resuelve el motor con la vela diaria; el Vigía sólo avisa.
"""
from __future__ import annotations

import json
from datetime import datetime
from decimal import Decimal

from .cronista import fmt_pct, fmt_usd
from .models import ART, D, iso, pkey

HUNDRED = Decimal(100)


def _latest_watchlist(store, acc: str) -> list[dict]:
    rows = store.q("SELECT raw_json, result_json FROM plans WHERE account_id=? ORDER BY created_at DESC", (acc,))
    for r in rows:
        if json.loads(r["result_json"]).get("status") == "APPLIED":
            return json.loads(r["raw_json"]).get("watchlist", [])
    return []


def _price(engine, symbol: str, now: datetime) -> tuple[Decimal, str] | None:
    lp = None
    try:
        lp = engine.provider.last_price(symbol)
    except Exception:
        lp = None
    if lp:
        return lp[0], "last"
    px = engine.ref_price_at(symbol, now)
    return (px, "close") if px is not None else None


def watch(engine, now: datetime | None = None) -> list[dict]:
    """Evalúa alertas y guarda sólo las nuevas (una por tipo, ticker y día)."""
    now = now or engine.clock()
    st = engine.store
    day = now.astimezone(ART).date().isoformat()
    near = engine.cfg.stop_near_pct / HUNDRED
    candidates: list[dict] = []
    for acc in st.account_ids():
        held = set()
        for p in st.open_positions(acc):
            held.add(p.symbol)
            stop = st.current_stop(p.position_id)
            if stop is None:
                continue
            got = _price(engine, p.symbol, now)
            if not got:
                continue
            px, src = got
            if px <= stop:
                candidates.append(dict(acc=acc, kind="STOP_CRUZADO", symbol=p.symbol,
                                       detail=f"{p.symbol} {fmt_usd(px)} cruzó el stop {fmt_usd(stop)}", src=src))
            elif px <= stop * (1 + near):
                candidates.append(dict(acc=acc, kind="STOP_CERCA", symbol=p.symbol,
                                       detail=f"{p.symbol} {fmt_usd(px)} a {fmt_pct(stop / px - 1)} del stop "
                                              f"{fmt_usd(stop)}", src=src))
            consumed = st.consumed_targets(p.position_id)
            nxt = [t for t in st.current_targets(p.position_id) if pkey(t["price"]) not in consumed]
            nxt.sort(key=lambda t: D(t["price"]))
            if nxt and px >= D(nxt[0]["price"]):
                candidates.append(dict(acc=acc, kind="OBJETIVO_TOCADO", symbol=p.symbol,
                                       detail=f"{p.symbol} {fmt_usd(px)} tocó el objetivo {fmt_usd(D(nxt[0]['price']))} "
                                              f"({nxt[0]['sell_pct']}%)", src=src))
        for w in _latest_watchlist(st, acc):
            sym = w["symbol"]
            if sym in held:
                continue
            got = _price(engine, sym, now)
            if not got:
                continue
            px, src = got
            lo, hi = D(w["zone_low"]), D(w["zone_high"])
            if lo <= px <= hi:
                candidates.append(dict(acc=acc, kind="ZONA_DE_COMPRA", symbol=sym,
                                       detail=f"{sym} {fmt_usd(px)} dentro de la zona {fmt_usd(lo)}–{fmt_usd(hi)}: "
                                              f"{w['reason']}", src=src))
    new = []
    st.begin()
    try:
        for c in candidates:
            key = f"{c['acc']}|{c['kind']}|{c['symbol']}|{day}"
            cur = st.conn.execute(
                "INSERT OR IGNORE INTO alerts (account_id, ts, kind, symbol, detail, dedupe_key) VALUES (?,?,?,?,?,?)",
                (c["acc"], iso(now), c["kind"], c["symbol"], c["detail"] + ("" if c["src"] == "last" else " (cierre)"),
                 key))
            if cur.rowcount:
                new.append(c)
        st.commit()
    except Exception:
        st.rollback()
        raise
    return new


def format_alerts(alerts: list[dict]) -> str:
    if not alerts:
        return ""
    icon = {"STOP_CRUZADO": "🔴", "STOP_CERCA": "🟠", "OBJETIVO_TOCADO": "🟢", "ZONA_DE_COMPRA": "🔵"}
    lines = ["Vigía · CARTERA FICTICIA"]
    for a in alerts:
        lines.append(f"{icon.get(a['kind'], '•')} {a['acc']} · {a['detail']}")
    return "\n".join(lines)


__all__ = ["watch", "format_alerts"]
