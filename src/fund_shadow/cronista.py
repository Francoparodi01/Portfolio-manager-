"""Cronista: contabilidad y resumen semanal (100% determinista)."""
from __future__ import annotations

import json
from datetime import date, datetime
from decimal import Decimal

from .config import FundConfig
from .models import EPS, ZERO, D, iso_week_key, pkey
from .store import Store

MIN_WEEKS_CONCLUSIVE = 26
MWR_MIN_DAYS = 90


# ---------------------------------------------------------------- formato es-AR
def fmt_usd(v: Decimal | None) -> str:
    if v is None:
        return "n/d"
    s = f"{abs(v):,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
    return f"{'-' if v < 0 else ''}USD {s}"


def fmt_pct(v: Decimal | float | None, signed: bool = True) -> str:
    if v is None:
        return "n/d"
    v = float(v) * 100
    s = f"{v:+.2f}" if signed else f"{v:.2f}"
    return s.replace(".", ",") + "%"


def fmt_num(v: Decimal, dec: int = 4) -> str:
    return f"{float(v):,.{dec}f}".replace(",", "X").replace(".", ",").replace("X", ".")


def fmt_date(d: str | date) -> str:
    d = date.fromisoformat(d) if isinstance(d, str) else d
    return d.strftime("%d/%m")


# ---------------------------------------------------------------- métricas
def xirr(flows: list[tuple[date, float]]) -> float | None:
    if len(flows) < 2 or not any(f < 0 for _, f in flows) or not any(f > 0 for _, f in flows):
        return None
    t0 = flows[0][0]

    def npv(r: float) -> float:
        return sum(f / (1 + r) ** ((d - t0).days / 365.0) for d, f in flows)

    lo, hi = -0.9999, 100.0
    f_lo, f_hi = npv(lo), npv(hi)
    if f_lo * f_hi > 0:
        return None
    for _ in range(300):
        mid = (lo + hi) / 2
        f_mid = npv(mid)
        if abs(f_mid) < 1e-9:
            return mid
        if f_lo * f_mid < 0:
            hi, f_hi = mid, f_mid
        else:
            lo, f_lo = mid, f_mid
    return (lo + hi) / 2


def max_drawdown(index: list[Decimal]) -> Decimal:
    peak, mdd = Decimal(0), Decimal(0)
    for v in index:
        peak = max(peak, v)
        if peak > 0:
            mdd = min(mdd, v / peak - 1)
    return mdd


def account_metrics(store: Store, acc: str, upto: date | None = None) -> dict:
    navs = [r for r in store.nav_series(acc) if upto is None or date.fromisoformat(r["session_date"]) <= upto]
    if not navs:
        return {"account_id": acc, "sessions": 0}
    last = navs[-1]
    last_d = date.fromisoformat(last["session_date"])
    first_d = date.fromisoformat(navs[0]["session_date"])
    nav = D(last["nav"])
    deposits = store.total_deposits(acc, last_d)
    idx = [D(r["twr_index"]) for r in navs]
    fills = [f for f in store.q("SELECT * FROM fills WHERE account_id=? AND session_date<=?", (acc, last_d.isoformat()))]
    fees = sum((D(f["fee"]) for f in fills), ZERO)
    slip = ZERO
    for f in fills:
        if f["side"] == "BUY":
            slip += (D(f["price"]) - D(f["raw_price"])) * D(f["shares"])
        elif f["side"] == "SELL":
            slip += (D(f["raw_price"]) - D(f["price"])) * D(f["shares"])
    divs = sum((D(r[0]) for r in store.q("SELECT net FROM income WHERE account_id=? AND ex_date<=?",
                                         (acc, last_d.isoformat()))), ZERO)
    flows = [(date.fromisoformat(r["session_date"]), -float(D(r["amount"]))) for r in store.deposits(acc)
             if date.fromisoformat(r["session_date"]) <= last_d]
    flows.append((last_d, float(nav)))
    days = (last_d - first_d).days
    mwr = xirr(sorted(flows)) if days >= MWR_MIN_DAYS else None
    weeks = len({iso_week_key(date.fromisoformat(r["session_date"])) for r in navs})
    return {
        "account_id": acc, "sessions": len(navs), "weeks": weeks, "first": first_d, "last": last_d,
        "nav": nav, "deposits": deposits, "pnl": nav - deposits, "twr": idx[-1] - 1, "max_dd": max_drawdown(idx),
        "mwr_annual": mwr, "fees": fees, "slippage": slip, "dividends_net": divs,
        "cash": D(last["cash"]), "core_value": D(last["core_value"]), "sat_value": D(last["sat_value"]),
    }


def week_twr(store: Store, acc: str, week_key: str) -> Decimal | None:
    navs = store.nav_series(acc)
    inside = [r for r in navs if iso_week_key(date.fromisoformat(r["session_date"])) == week_key]
    if not inside:
        return None
    before = [r for r in navs if r["session_date"] < inside[0]["session_date"]]
    start = D(before[-1]["twr_index"]) if before else Decimal(1)
    return D(inside[-1]["twr_index"]) / start - 1


# ---------------------------------------------------------------- reporte
def weekly_report(store: Store, cfg: FundConfig, week_key: str | None = None, generated_at: datetime | None = None) -> str:
    last = store.q("SELECT MAX(session_date) FROM nav_daily")[0][0]
    if not last:
        return "# CARTERA FICTICIA — SIMULACIÓN\n\nTodavía no hay ruedas procesadas.\n"
    week_key = week_key or iso_week_key(date.fromisoformat(last))
    days = sorted({r[0] for r in store.q("SELECT session_date FROM nav_daily")
                   if iso_week_key(date.fromisoformat(r[0])) == week_key})
    if not days:
        return f"# CARTERA FICTICIA — SIMULACIÓN\n\nSin ruedas en la semana {week_key}.\n"
    d0, d1 = days[0], days[-1]
    accounts = store.account_ids()
    bench = cfg.benchmark_account
    m = {a: account_metrics(store, a, date.fromisoformat(d1)) for a in accounts}
    bt = m.get(bench, {}).get("twr")
    weeks = max((x.get("weeks", 0) for x in m.values()), default=0)

    L = ["# CARTERA FICTICIA — SIMULACIÓN", "",
         f"**Semana {week_key}** ({fmt_date(d0)} – {fmt_date(d1)}) · datos al cierre del {fmt_date(d1)}", "",
         f"Historia: {weeks} semana(s). "
         + ("Menos de 26 semanas: los resultados todavía no son concluyentes." if weeks < MIN_WEEKS_CONCLUSIVE
            else "Ventana mínima de lectura alcanzada; igual es un solo camino, sin intervalo de confianza."),
         "", "## Resultado por cuenta", "",
         "| Cuenta | NAV | Depositado | Resultado | TWR semana | TWR acum. | Exceso vs " + bench + " | Máx. caída | Invertido | Costos |",
         "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for a in accounts:
        x = m[a]
        if not x.get("sessions"):
            continue
        vs = (x["twr"] - bt) if (bt is not None and a != bench) else None
        L.append(f"| {a} | {fmt_usd(x['nav'])} | {fmt_usd(x['deposits'])} | {fmt_usd(x['pnl'])} | "
                 f"{fmt_pct(week_twr(store, a, week_key))} | {fmt_pct(x['twr'])} | "
                 f"{fmt_pct(vs) if vs is not None else '—'} | {fmt_pct(x['max_dd'])} | "
                 f"{fmt_pct(1 - x['cash'] / x['nav'], signed=False) if x['nav'] > 0 else 'n/d'} | "
                 f"{fmt_usd(x['fees'] + x['slippage'])} |")
    L += ["", "Todas las cuentas reciben los mismos depósitos, así que el NAV se compara directo. "
          "Invertido = parte del NAV fuera de efectivo (el riesgo máximo por posición deja efectivo ocioso). "
          "MWR anualizado: " + ", ".join(
              f"{a} {fmt_pct(m[a]['mwr_annual']) if m[a].get('mwr_annual') is not None else 'n/d (<90 días)'}"
              for a in accounts if m[a].get("sessions")), ""]

    # operaciones
    fills = store.q(
        "SELECT f.*, o.reason AS oreason, o.source_agent FROM fills f LEFT JOIN orders o ON o.order_id=f.order_id "
        "WHERE f.session_date BETWEEN ? AND ? AND f.side IN ('BUY','SELL') ORDER BY f.session_date, f.id", (d0, d1))
    L += ["## Operaciones de la semana", ""]
    if not fills:
        L.append("Sin operaciones.")
    for f in fills:
        why = f["oreason"] or f["reason"]
        L.append(f"- {fmt_date(f['session_date'])} · {f['account_id']} · {f['side']} {f['symbol']} "
                 f"{fmt_num(D(f['shares']))} a {fmt_usd(D(f['price']))} ({f['fill_rule']}) — {why}")
    L.append("")

    # rechazos del gate
    rej = store.q("SELECT * FROM orders WHERE gate_result='REJECTED' AND substr(ts_decision,1,10) BETWEEN ? AND ?",
                  (d0, d1))
    jr = store.q("SELECT * FROM journal WHERE kind='ACTION_REJECTED' AND substr(ts,1,10) BETWEEN ? AND ?", (d0, d1))
    canc = store.q("SELECT e.*, o.account_id, o.symbol, o.side FROM order_events e JOIN orders o ON o.order_id=e.order_id "
                   "WHERE e.status IN ('CANCELLED','EXPIRED') AND e.session_date BETWEEN ? AND ?", (d0, d1))
    L += ["## Reglas: rechazos, cancelaciones y vencimientos", ""]
    if not (rej or jr or canc):
        L.append("Nada que reportar.")
    for o in rej:
        L.append(f"- RECHAZADA · {o['account_id']} · {o['side']} {o['symbol']}: {', '.join(json.loads(o['gate_reasons']))}")
    for j in jr:
        L.append(f"- RECHAZADA · {j['account_id']} · {j['text']}")
    for e in canc:
        L.append(f"- {e['status']} · {e['account_id']} · {e['side']} {e['symbol']}: "
                 f"{json.loads(e['detail']).get('reason', '')}")
    L.append("")

    # posiciones abiertas (satélite)
    L += ["## Posiciones abiertas del satélite", "",
          "| Cuenta | Ticker | Cantidad | Costo prom. | Último | Resultado | Stop | Stop vs último | Próximo objetivo |",
          "|---|---|---:|---:|---:|---:|---:|---:|---:|"]
    any_pos = False
    for a in accounts:
        for p in store.open_positions(a):
            if p.sleeve != "SAT":
                continue
            any_pos = True
            b = store.last_bar_on_or_before(p.symbol, date.fromisoformat(d1))
            px = b.close if b else p.avg_cost
            stop = store.current_stop(p.position_id)
            consumed = store.consumed_targets(p.position_id)
            nxt = [t for t in store.current_targets(p.position_id) if pkey(t["price"]) not in consumed]
            label = f"{p.symbol} (estacionado)" if cfg.park_idle_cash and p.symbol == cfg.core_symbol else p.symbol
            L.append(f"| {a} | {label} | {fmt_num(p.shares)} | {fmt_usd(p.avg_cost)} | {fmt_usd(px)} | "
                     f"{fmt_pct(px / p.avg_cost - 1) if p.avg_cost > 0 else 'n/d'} | {fmt_usd(stop)} | "
                     f"{fmt_pct(stop / px - 1) if stop and px else 'n/d'} | "
                     f"{fmt_usd(D(nxt[0]['price'])) if nxt else '—'} |")
    if not any_pos:
        L.append("| — | — | — | — | — | — | — | — | — |")
    L.append("")

    # qué salió bien y mal
    closed = []
    for a in accounts:
        for p in store.positions(a).values():
            if p.closed and d0 <= p.closed <= d1:
                bought = sum((D(f["gross"]) + D(f["fee"]) for f in p.fills if f["side"] == "BUY"), ZERO)
                exits = [f["fill_rule"] for f in p.fills if f["side"] == "SELL"]
                closed.append((p.realized, a, p.symbol, bought, exits[-1] if exits else ""))
    L += ["## Qué salió bien y qué salió mal", ""]
    if not closed:
        L.append("No se cerró ninguna posición esta semana.")
    for realized, a, sym, bought, how in sorted(closed, reverse=True):
        L.append(f"- {'✔' if realized > 0 else '✘'} {a} · {sym}: {fmt_usd(realized)} "
                 f"({fmt_pct(realized / bought) if bought > EPS else 'n/d'}) · salida por {how}")
    from .xdesk import weekly_section
    L += [""] + weekly_section(store, d0, d1)
    alerts = store.q("SELECT COUNT(*) FROM alerts WHERE substr(ts,1,10) BETWEEN ? AND ?", (d0, d1))[0][0]
    L += ["", f"Alertas del Vigía en la semana: {alerts}.", "",
          "_Simulación con dinero ficticio. Fills al open siguiente a la decisión, con slippage y costos "
          "parametrizados; no es una recomendación de inversión._", ""]
    if generated_at:
        L.append(f"<sub>Generado {generated_at.isoformat(timespec='minutes')}</sub>")
    return "\n".join(L)


def status_text(store: Store, cfg: FundConfig) -> str:
    L = ["CARTERA FICTICIA — estado"]
    for a in store.account_ids():
        x = account_metrics(store, a)
        if not x.get("sessions"):
            L.append(f"- {a}: sin ruedas procesadas")
            continue
        L.append(f"- {a}: NAV {fmt_usd(x['nav'])} · depositado {fmt_usd(x['deposits'])} · TWR {fmt_pct(x['twr'])} · "
                 f"caída máx. {fmt_pct(x['max_dd'])} · al {fmt_date(x['last'])}")
    return "\n".join(L)
