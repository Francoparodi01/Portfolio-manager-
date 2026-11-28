"""Motor de simulación del fondo sombra.

Orden de cada rueda D, por cuenta (una transacción por cuenta y rueda):
  1. eventos corporativos con ex-date D (splits, dividendos) sobre tenencias al cierre previo
  2. depósito semanal (primera rueda de la semana ISO) + compra automática del núcleo
  3. órdenes pendientes elegibles (decididas antes de la apertura de D): ventas, luego compras
  4. stops y objetivos (gap al open primero; intradía, el stop gana al objetivo)
  5. vencimiento de órdenes DAY / GTC
  6. NAV al cierre y TWR
"""
from __future__ import annotations

import json
import logging
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from typing import Callable

from . import ENGINE_VERSION, RULES_VERSION
from .config import FundConfig
from .gate import GateContext, check_buy, check_raise_stop, check_sell, check_set_targets, symbol_reasons
from .models import (EPS, NY, ZERO, BuyAction, CancelAction, D, PlanV1, RaiseStopAction, SellAction,
                     SetTargetsAction, bar_is_final, iso, iso_week_key, pkey, q_money, q_shares, session_close,
                     session_open)
from .prices import PriceProvider, sync_prices
from .store import Position, Store

log = logging.getLogger(__name__)
HUNDRED = Decimal(100)
PARK_SOURCE = "park"


class FundEngine:
    def __init__(self, cfg: FundConfig, store: Store, provider: PriceProvider,
                 clock: Callable[[], datetime] | None = None):
        self.cfg = cfg
        self.store = store
        self.provider = provider
        self.clock = clock or (lambda: datetime.now(NY))
        self.slip = cfg.slippage_pct / HUNDRED

    # ================================================================ setup
    def init_accounts(self) -> list[str]:
        now = iso(self.clock())
        created = []
        self.store.begin()
        try:
            for a in self.cfg.accounts:
                row = self.store.account_row(a.account_id)
                if row is None:
                    self.store.x("INSERT INTO accounts VALUES (?,?,?,?,?,?)",
                                 (a.account_id, str(a.core_pct), a.description, RULES_VERSION,
                                  self.cfg.config_hash(), now))
                    created.append(a.account_id)
                elif D(row["core_pct"]) != a.core_pct:
                    raise ValueError(f"{a.account_id}: core_pct cambió ({row['core_pct']} -> {a.core_pct}); "
                                     "crear una cuenta nueva en vez de reescribir la historia")
            self.store.commit()
        except Exception:
            self.store.rollback()
            raise
        return created

    def _core_pct(self, account_id: str) -> Decimal:
        return D(self.store.account_row(account_id)["core_pct"])

    # ================================================================ precios PIT
    def ref_bar_at(self, symbol: str, ts: datetime):
        d = ts.astimezone(NY).date()
        b = self.store.last_bar_on_or_before(symbol, d)
        while b is not None and not bar_is_final(b.session_date, ts):
            b = self.store.last_bar_on_or_before(symbol, b.session_date - timedelta(days=1))
        return b

    def ref_price_at(self, symbol: str, ts: datetime) -> Decimal | None:
        b = self.ref_bar_at(symbol, ts)
        return b.close if b else None

    def nav_at(self, account_id: str, ts: datetime) -> Decimal:
        cash = self.store.sleeve_cash(account_id, "CORE") + self.store.sleeve_cash(account_id, "SAT")
        val = ZERO
        for p in self.store.open_positions(account_id):
            px = self.ref_price_at(p.symbol, ts)
            val += p.shares * px if px is not None else p.cost
        return cash + val

    def _reserved(self, account_id: str, sleeve: str) -> Decimal:
        """Compras pendientes que comprometen efectivo (el estacionamiento no reserva: se cancela si hace falta)."""
        return sum((D(o["amount_usd"]) for o in self.store.pending_orders(account_id)
                    if o["side"] == "BUY" and o["sleeve"] == sleeve and o["amount_usd"]
                    and o["source_agent"] != PARK_SOURCE), ZERO)

    def parking(self, account_id: str) -> Position | None:
        """Posición de estacionamiento: core_symbol dentro del satélite."""
        if not self.cfg.park_idle_cash:
            return None
        return self.store.open_position(account_id, "SAT", self.cfg.core_symbol)

    def sat_spendable(self, account_id: str, ts: datetime) -> Decimal:
        """Efectivo del satélite + lo estacionado (a precio de referencia) - compras pendientes."""
        cash = self.store.sleeve_cash(account_id, "SAT") - self._reserved(account_id, "SAT")
        park = self.parking(account_id)
        if park:
            px = self.ref_price_at(park.symbol, ts)
            cash += park.shares * px * (1 - self.slip) if px is not None else park.cost
        return cash

    def _info(self, symbol: str) -> tuple[str | None, str]:
        r = self.store.asset_info(symbol)
        return (r["quote_type"], r["name"]) if r else (None, "")

    # ================================================================ planes
    def apply_plan(self, plan: PlanV1 | dict) -> dict:
        if isinstance(plan, dict):
            plan = PlanV1.model_validate(plan)
        now = self.clock()
        st = self.store
        acc = plan.account_id
        h = plan.plan_hash()

        prev = st.q("SELECT plan_hash FROM plans WHERE plan_id=?", (plan.plan_id,))
        if prev:
            return {"plan_id": plan.plan_id, "status": "ALREADY_APPLIED" if prev[0][0] == h else "CONFLICT"}
        if st.account_row(acc) is None:
            return {"plan_id": plan.plan_id, "status": "REJECTED", "reasons": ["CUENTA_DESCONOCIDA"]}

        plan_reasons = []
        created = plan.created_at
        if created > now + timedelta(minutes=5):
            plan_reasons.append("PLAN_EN_EL_FUTURO")
        if created < now - timedelta(minutes=self.cfg.plan_max_backdate_minutes):
            plan_reasons.append("PLAN_RETROFECHADO")  # PIT: el plan no puede usar precios posteriores a su fecha
        if self._core_pct(acc) >= 100:
            plan_reasons.append("CUENTA_NO_DISCRECIONAL")

        # precios de los símbolos del plan (sólo velas finales a la fecha del plan)
        syms = sorted({getattr(a, "symbol", None) for a in plan.actions if getattr(a, "symbol", None)}
                      | {w.symbol for w in plan.watchlist})
        if syms and not plan_reasons:
            start = self.cfg.start_date - timedelta(days=self.cfg.history_lookback_days)
            sync_prices(st, self.provider, syms, start, created.astimezone(NY).date(), now)

        results = []
        st.begin()
        try:
            if not plan_reasons:
                for i, a in enumerate(plan.actions):
                    results.append(self._apply_action(plan, i, a, created))
            status = "REJECTED" if plan_reasons else "APPLIED"
            result = {"plan_id": plan.plan_id, "status": status, "reasons": plan_reasons, "actions": results,
                      "engine": ENGINE_VERSION}
            st.x("INSERT INTO plans VALUES (?,?,?,?,?,?,?,?,?)",
                 (plan.plan_id, acc, h, plan.schema_version, iso(created), iso(now), plan.source_agent,
                  plan.canonical_json(), json.dumps(result, default=str, sort_keys=True)))
            st.journal(acc, iso(created), "PLAN", f"plan {plan.plan_id} {status}",
                       {"accepted": sum(r["status"] == "ACCEPTED" for r in results),
                        "rejected": sum(r["status"] == "REJECTED" for r in results), "reasons": plan_reasons})
            st.commit()
        except Exception:
            st.rollback()
            raise
        return result

    def _ctx(self, acc: str, symbol: str, ts: datetime) -> GateContext:
        st = self.store
        pos = st.open_position(acc, "SAT", symbol)
        qt, name = self._info(symbol)
        pending_sell = ZERO
        for o in st.pending_orders(acc):
            if o["side"] == "SELL" and o["symbol"] == symbol and o["sleeve"] == "SAT":
                pending_sell += pos.shares if (o["sell_all"] and pos) else D(o["shares_req"] or 0)
        return GateContext(
            cfg=self.cfg, core_pct=self._core_pct(acc), quote_type=qt, asset_name=name,
            ref_price=self.ref_price_at(symbol, ts),
            cash_available=self.sat_spendable(acc, ts),
            nav_ref=self.nav_at(acc, ts),
            held_shares=pos.shares if pos else ZERO,
            current_stop=st.current_stop(pos.position_id) if pos else None,
            open_positions=sum(1 for p in st.open_positions(acc)
                               if p.sleeve == "SAT" and not (self.cfg.park_idle_cash and p.symbol == self.cfg.core_symbol)),
            pending_sell_shares=pending_sell,
        )

    def _apply_action(self, plan: PlanV1, i: int, a, ts: datetime) -> dict:
        st = self.store
        acc = plan.account_id
        base = {"index": i, "type": a.type, "symbol": getattr(a, "symbol", None)}
        if isinstance(a, CancelAction):
            o = st.q("SELECT * FROM orders WHERE order_id=? AND account_id=?", (a.order_id, acc))
            if not o or st.order_status(a.order_id) != "PENDING":
                return {**base, "status": "REJECTED", "reasons": ["ORDEN_NO_PENDIENTE"]}
            self._event(a.order_id, "CANCELLED", ts, None, {"reason": a.reason, "plan_id": plan.plan_id})
            return {**base, "status": "ACCEPTED", "order_id": a.order_id}

        ctx = self._ctx(acc, a.symbol, ts)
        order_id = f"{plan.plan_id}:{i}"
        if isinstance(a, BuyAction):
            g = check_buy(a, ctx)
            self._insert_order(order_id, acc, plan.plan_id, "SAT", a.symbol, "BUY", a.order_type, a.time_in_force,
                               amount=g.amount_usd if g.accepted else a.amount_usd, shares=None, sell_all=False,
                               limit=a.limit_price, stop=g.stop_price if g.stop_price else a.stop_price,
                               targets=[t.model_dump(mode="json") for t in a.targets], ts=ts, ref=ctx.ref_price,
                               reason=a.reason, source=plan.source_agent, accepted=g.accepted, reasons=g.reasons)
            return {**base, "status": "ACCEPTED" if g.accepted else "REJECTED", "reasons": g.reasons,
                    "order_id": order_id, "amount_usd": g.amount_usd, "stop_price": g.stop_price,
                    "risk_usd": g.risk_usd, "risk_cap_usd": g.risk_cap_usd, "sizing": g.sizing}
        if isinstance(a, SellAction):
            g = check_sell(a, ctx)
            self._insert_order(order_id, acc, plan.plan_id, "SAT", a.symbol, "SELL", a.order_type, a.time_in_force,
                               amount=None, shares=a.shares, sell_all=a.sell_all, limit=a.limit_price, stop=None,
                               targets=[], ts=ts, ref=ctx.ref_price, reason=a.reason, source=plan.source_agent,
                               accepted=g.accepted, reasons=g.reasons)
            return {**base, "status": "ACCEPTED" if g.accepted else "REJECTED", "reasons": g.reasons,
                    "order_id": order_id}
        pos = st.open_position(acc, "SAT", a.symbol)
        if isinstance(a, RaiseStopAction):
            g = check_raise_stop(a, ctx)
            if g.accepted:
                st.x("INSERT INTO stops (position_id, account_id, symbol, ts, session_date, kind, stop_price, reason) "
                     "VALUES (?,?,?,?,?,?,?,?)",
                     (pos.position_id, acc, a.symbol, iso(ts), None, "RAISE", str(a.stop_price), a.reason))
        elif isinstance(a, SetTargetsAction):
            g = check_set_targets(a, ctx)
            if g.accepted:
                st.x("INSERT INTO targets (position_id, account_id, ts, targets_json, reason) VALUES (?,?,?,?,?)",
                     (pos.position_id, acc, iso(ts), json.dumps([t.model_dump(mode="json") for t in a.targets]),
                      a.reason))
        else:  # pragma: no cover
            raise TypeError(a)
        if not g.accepted:
            st.journal(acc, iso(ts), "ACTION_REJECTED", f"{a.type} {a.symbol}: {', '.join(g.reasons)}",
                       {"plan_id": plan.plan_id, "index": i})
        return {**base, "status": "ACCEPTED" if g.accepted else "REJECTED", "reasons": g.reasons}

    def _insert_order(self, order_id, acc, plan_id, sleeve, symbol, side, otype, tif, *, amount, shares, sell_all,
                      limit, stop, targets, ts, ref, reason, source, accepted, reasons):
        s = lambda v: None if v is None else str(v)  # noqa: E731
        self.store.x(
            "INSERT INTO orders (order_id, account_id, plan_id, sleeve, symbol, side, order_type, time_in_force, "
            "amount_usd, shares_req, sell_all, limit_price, stop_price, targets_json, ts_decision, ref_price, reason, "
            "source_agent, gate_result, gate_reasons) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (order_id, acc, plan_id, sleeve, symbol, side, otype, tif, s(amount), s(shares), int(sell_all), s(limit),
             s(stop), json.dumps(targets), iso(ts), s(ref), reason, source,
             "ACCEPTED" if accepted else "REJECTED", json.dumps(reasons)))
        self._event(order_id, "PENDING" if accepted else "REJECTED", ts, None, {"reasons": reasons})

    def _event(self, order_id, status, ts: datetime, d: date | None, detail: dict):
        self.store.x("INSERT INTO order_events (order_id, ts, session_date, status, detail) VALUES (?,?,?,?,?)",
                     (order_id, iso(ts), d.isoformat() if d else None, status,
                      json.dumps(detail, default=str, sort_keys=True)))

    # ================================================================ corrida diaria
    def tracked_symbols(self) -> list[str]:
        st = self.store
        syms = {self.cfg.core_symbol}
        syms |= {r[0] for r in st.q("SELECT DISTINCT symbol FROM orders WHERE gate_result='ACCEPTED'")}
        syms |= {r[0] for r in st.q("SELECT DISTINCT symbol FROM fills")}
        return sorted(syms)

    def sync(self, symbols: list[str], until: date | None = None, lookback_days: int | None = None) -> dict:
        """Trae precios de símbolos extra (p. ej. candidatos que un agente quiere evaluar)."""
        now = self.clock()
        start = (min(self.cfg.start_date, now.astimezone(NY).date())
                 - timedelta(days=lookback_days or self.cfg.history_lookback_days))
        return sync_prices(self.store, self.provider, symbols, start, until or now.astimezone(NY).date(), now)

    def run(self, until: date | None = None, sync: bool = True) -> dict:
        now = self.clock()
        until = until or now.astimezone(NY).date()
        out = {"synced": None, "processed": [], "blocked": None}
        if sync:
            start = self.cfg.start_date - timedelta(days=self.cfg.history_lookback_days)
            out["synced"] = sync_prices(self.store, self.provider, self.tracked_symbols(), start, until, now)
        accounts = self.store.account_ids()
        for d in self.store.sessions(self.cfg.core_symbol, self.cfg.start_date, until):
            if not bar_is_final(d, now):
                break
            if all(self.store.nav_row(a, d) for a in accounts):
                continue
            missing = self._missing_bars(d, accounts)
            if missing:
                out["blocked"] = {"session": d.isoformat(), "missing": missing}
                self.store.journal(None, iso(now), "RUN_BLOCKED", f"faltan velas {d}: {missing}")
                break
            for acc in accounts:
                if not self.store.nav_row(acc, d):
                    self._process(acc, d)
            out["processed"].append(d.isoformat())
        self.store.x("INSERT INTO runs (ts, kind, detail) VALUES (?,?,?)",
                     (iso(now), "run", json.dumps(out, default=str)))
        return out

    def _missing_bars(self, d: date, accounts: list[str]) -> list[str]:
        need = set()
        for acc in accounts:
            need |= {p.symbol for p in self.store.open_positions(acc)}
            need |= {o["symbol"] for o in self.store.pending_orders(acc)
                     if session_open(d) > datetime.fromisoformat(o["ts_decision"])}
        return sorted(s for s in need if self.store.bar(s, d) is None)

    def _process(self, acc: str, d: date):
        st = self.store
        st.begin()
        try:
            self._corporate_actions(acc, d)
            self._deposit(acc, d)
            self._fill_orders(acc, d)
            self._stops_targets(acc, d)
            self._expire(acc, d)
            self._park_idle(acc, d)
            self._nav(acc, d)
            st.commit()
        except Exception:
            st.rollback()
            raise

    # ---------------------------------------------------------------- 1. eventos
    def _corporate_actions(self, acc: str, d: date):
        st = self.store
        ts = datetime.combine(d, time(9, 0), tzinfo=NY)
        for p in st.open_positions(acc):
            for a in sorted(st.actions_on(p.symbol, d), key=lambda x: x.kind != "SPLIT"):
                if a.kind == "SPLIT":
                    r = a.value
                    new_shares = p.shares * r
                    self._fill(None, acc, p.position_id, p.sleeve, p.symbol, "SPLIT", d, f"SPLIT:{r}", ZERO, ZERO,
                               abs(new_shares - p.shares), ZERO, "split")
                    stop = st.current_stop(p.position_id)
                    if stop is not None:
                        st.x("INSERT INTO stops (position_id, account_id, symbol, ts, session_date, kind, stop_price, "
                             "reason) VALUES (?,?,?,?,?,?,?,?)",
                             (p.position_id, acc, p.symbol, iso(ts), d.isoformat(), "SPLIT_ADJUST",
                              str(q_money(stop / r)), f"split {r}"))
                    consumed = st.consumed_targets(p.position_id)
                    tg = [t for t in st.current_targets(p.position_id) if pkey(t["price"]) not in consumed]
                    if tg:
                        st.x("INSERT INTO targets (position_id, account_id, ts, targets_json, reason) VALUES (?,?,?,?,?)",
                             (p.position_id, acc, iso(ts), json.dumps(
                                 [{"price": str(q_money(D(t["price"]) / r)), "sell_pct": t["sell_pct"]} for t in tg]),
                              f"split {r}"))
                    for o in st.pending_orders(acc):
                        if o["symbol"] == p.symbol:
                            self._event(o["order_id"], "SPLIT_ADJUSTED", ts, d, {"ratio": str(r)})
                    st.journal(acc, iso(ts), "SPLIT", f"{p.symbol} split {r}: {p.shares} -> {new_shares}",
                               {"position_id": p.position_id}, d)
                    p = st.positions(acc)[p.position_id]
                else:
                    gross = q_money(p.shares * a.value)
                    wh = q_money(gross * self.cfg.dividend_withholding_pct / HUNDRED)
                    st.x("INSERT OR IGNORE INTO income (account_id, position_id, sleeve, symbol, ex_date, shares, "
                         "per_share, gross, withholding, net) VALUES (?,?,?,?,?,?,?,?,?,?)",
                         (acc, p.position_id, p.sleeve, p.symbol, d.isoformat(), str(p.shares), str(a.value),
                          str(gross), str(wh), str(gross - wh)))
        # órdenes pendientes de símbolos con split sin posición abierta
        held = {p.symbol for p in st.open_positions(acc)}
        for o in st.pending_orders(acc):
            if o["symbol"] in held:
                continue
            for a in st.actions_on(o["symbol"], d):
                if a.kind == "SPLIT" and datetime.fromisoformat(o["ts_decision"]) < session_open(d):
                    self._event(o["order_id"], "SPLIT_ADJUSTED", ts, d, {"ratio": str(a.value)})

    # ---------------------------------------------------------------- 2. depósito
    def _deposit(self, acc: str, d: date):
        st = self.store
        wk = iso_week_key(d)
        if d < self.cfg.start_date or st.has_deposit_week(acc, wk):
            return
        ts = datetime.combine(d, time(8, 0), tzinfo=NY)
        core_amt = q_money(self.cfg.deposit_usd * self._core_pct(acc) / HUNDRED)
        sat_amt = self.cfg.deposit_usd - core_amt
        for sleeve, amt in (("CORE", core_amt), ("SAT", sat_amt)):
            if amt > 0:
                st.x("INSERT INTO cash_flows (account_id, ts, session_date, week_key, kind, sleeve, amount) "
                     "VALUES (?,?,?,?,?,?,?)", (acc, iso(ts), d.isoformat(), wk, "DEPOSIT", sleeve, str(amt)))
        core_cash = st.sleeve_cash(acc, "CORE") - self._reserved(acc, "CORE")
        if core_cash > max(self.cfg.min_order_usd, self.cfg.fee_usd):
            sym = self.cfg.core_symbol
            qt, name = self._info(sym)
            reasons = symbol_reasons(self.cfg, sym, qt or "ETF", name)
            self._insert_order(f"AUTO:{acc}:{wk}", acc, None, "CORE", sym, "BUY", "MARKET", "DAY",
                               amount=q_money(core_cash), shares=None, sell_all=False, limit=None, stop=None,
                               targets=[], ts=ts, ref=self.ref_price_at(sym, ts), reason="núcleo: aporte semanal",
                               source="auto_core", accepted=not reasons, reasons=reasons)

    # ---------------------------------------------------------------- 3. órdenes
    def _fill_orders(self, acc: str, d: date):
        st = self.store
        open_ts = session_open(d)
        orders = [o for o in st.pending_orders(acc) if datetime.fromisoformat(o["ts_decision"]) < open_ts]
        # ventas primero; después compras; el estacionamiento al final, con lo que sobre
        orders.sort(key=lambda o: (o["side"] != "SELL", o["source_agent"] == PARK_SOURCE, o["ts_decision"],
                                   o["order_id"]))
        unparked = False
        for o in orders:
            bar = st.bar(o["symbol"], d)
            if bar is None:
                continue
            f = st.split_factor(o["order_id"])
            if o["side"] == "SELL":
                self._fill_sell(acc, o, bar, f, d)
                continue
            if not unparked and o["sleeve"] == "SAT":
                unparked = True
                self._unpark(acc, d, [x for x in orders if x["side"] == "BUY" and x["sleeve"] == "SAT"
                                       and x["source_agent"] != PARK_SOURCE])
            if o["source_agent"] == PARK_SOURCE:
                self._fill_park(acc, o, bar, d)
            else:
                self._fill_buy(acc, o, bar, f, d)

    def _unpark(self, acc: str, d: date, buys: list):
        """Si las compras del día no entran en el efectivo, vende lo estacionado necesario a la apertura."""
        park = self.parking(acc)
        if not park or not buys:
            return
        need = sum((D(o["amount_usd"]) for o in buys if o["amount_usd"]), ZERO)
        short = need - self.store.sleeve_cash(acc, "SAT")
        bar = self.store.bar(park.symbol, d)
        if short <= 0 or bar is None:
            return
        price = bar.open * (1 - self.slip)
        shares = min(park.shares, q_shares(short / price * Decimal("1.002")) + Decimal("0.00000001"))
        if park.shares - shares <= EPS:
            shares = park.shares
        self._fill(None, acc, park.position_id, "SAT", park.symbol, "SELL", d, "PARK_OUT", bar.open, price, shares,
                   self.cfg.fee_usd, "liberar efectivo estacionado para compras del PM")

    def _fill_park(self, acc: str, o, bar, d: date):
        st = self.store
        cash = st.sleeve_cash(acc, "SAT") - self.cfg.fee_usd
        amount = min(D(o["amount_usd"]), cash)
        if amount < max(self.cfg.min_order_usd, Decimal("0.01")):
            self._event(o["order_id"], "CANCELLED", session_open(d), d, {"reason": "SIN_EFECTIVO_OCIOSO"})
            return
        price = bar.open * (1 + self.slip)
        shares = q_shares(amount / price)
        if shares <= 0:
            self._event(o["order_id"], "CANCELLED", session_open(d), d, {"reason": "CANTIDAD_CERO"})
            return
        park = self.parking(acc)
        pid = park.position_id if park else st.next_position_id(acc, "SAT", o["symbol"])
        self._fill(o["order_id"], acc, pid, "SAT", o["symbol"], "BUY", d, "PARK_IN", bar.open, price, shares,
                   self.cfg.fee_usd, "estacionar efectivo ocioso del satélite")
        self._event(o["order_id"], "FILLED", session_open(d), d, {"shares": shares, "price": price, "rule": "PARK_IN"})

    def _park_idle(self, acc: str, d: date):
        """Al cierre: el efectivo del satélite que no está comprometido se estaciona en la próxima apertura."""
        if not self.cfg.park_idle_cash or self._core_pct(acc) >= 100:
            return
        st = self.store
        idle = st.sleeve_cash(acc, "SAT") - self._reserved(acc, "SAT")
        if idle <= max(self.cfg.min_order_usd, self.cfg.fee_usd + Decimal("1")):
            return
        ts = session_close(d) + timedelta(minutes=45)
        sym = self.cfg.core_symbol
        self._insert_order(f"PARK:{acc}:{d.isoformat()}", acc, None, "SAT", sym, "BUY", "MARKET", "DAY",
                           amount=q_money(idle), shares=None, sell_all=False, limit=None, stop=None, targets=[],
                           ts=ts, ref=self.ref_price_at(sym, ts), reason="estacionar efectivo ocioso",
                           source=PARK_SOURCE, accepted=True, reasons=[])

    def _fill_buy(self, acc, o, bar, f: Decimal, d: date):
        st = self.store
        ts = session_open(d)
        limit = D(o["limit_price"]) / f if o["limit_price"] else None
        if o["order_type"] == "MARKET":
            raw, price, rule = bar.open, bar.open * (1 + self.slip), "MARKET_OPEN"
        elif bar.open <= limit:
            raw, price, rule = bar.open, min(bar.open * (1 + self.slip), limit), "LIMIT_OPEN"
        elif bar.low <= limit:
            raw, price, rule = limit, limit, "LIMIT"
        else:
            return  # sin fill hoy; vence en _expire si corresponde
        sleeve = o["sleeve"]
        fee = self.cfg.fee_usd
        notes = []
        cash = st.sleeve_cash(acc, sleeve)
        amount = D(o["amount_usd"])
        if amount > cash:
            amount = cash
            notes.append("MONTO_REDUCIDO_POR_EFECTIVO")
        if amount - fee <= Decimal("0.01"):
            self._event(o["order_id"], "CANCELLED", ts, d, {"reason": "SIN_EFECTIVO_AL_EJECUTAR"})
            return
        shares = (amount - fee) / price
        pos = st.open_position(acc, sleeve, o["symbol"])
        stop = D(o["stop_price"]) / f if o["stop_price"] else None
        if sleeve == "SAT":
            cur = st.current_stop(pos.position_id) if pos else None
            eff = max([s for s in (stop, cur) if s is not None])
            if price <= eff:
                self._event(o["order_id"], "CANCELLED", ts, d, {"reason": "GAP_DEBAJO_DEL_STOP", "open": bar.open,
                                                                 "stop": eff})
                return
            nav = self._nav_at_open(acc, d)
            cap = self.cfg.risk_per_position_pct / HUNDRED * nav
            existing = max(ZERO, (pos.shares if pos else ZERO) * (price - eff))
            max_shares = (cap - existing) / (price - eff)
            if max_shares <= 0:
                self._event(o["order_id"], "CANCELLED", ts, d, {"reason": "RIESGO_AGOTADO_AL_EJECUTAR"})
                return
            if shares > max_shares:
                shares = max_shares
                notes.append("REDUCIDA_POR_RIESGO_AL_EJECUTAR")
            stop = eff
        shares = q_shares(shares)
        if shares <= 0:
            self._event(o["order_id"], "CANCELLED", ts, d, {"reason": "CANTIDAD_CERO"})
            return
        new = pos is None
        pid = st.next_position_id(acc, sleeve, o["symbol"]) if new else pos.position_id
        self._fill(o["order_id"], acc, pid, sleeve, o["symbol"], "BUY", d, rule, raw, price, shares, fee, o["reason"])
        if sleeve == "SAT":
            if new:
                st.x("INSERT INTO stops (position_id, account_id, symbol, ts, session_date, kind, stop_price, reason) "
                     "VALUES (?,?,?,?,?,?,?,?)",
                     (pid, acc, o["symbol"], iso(ts), d.isoformat(), "INITIAL", str(q_money(stop)), "stop inicial"))
            elif stop > st.current_stop(pid):
                st.x("INSERT INTO stops (position_id, account_id, symbol, ts, session_date, kind, stop_price, reason) "
                     "VALUES (?,?,?,?,?,?,?,?)",
                     (pid, acc, o["symbol"], iso(ts), d.isoformat(), "RAISE", str(q_money(stop)), "suba con compra"))
            tg = json.loads(o["targets_json"])
            if tg:
                tg = [{"price": str(q_money(D(t["price"]) / f)), "sell_pct": t["sell_pct"]} for t in tg]
                st.x("INSERT INTO targets (position_id, account_id, ts, targets_json, reason) VALUES (?,?,?,?,?)",
                     (pid, acc, iso(ts), json.dumps(tg), "objetivos de la orden"))
        self._event(o["order_id"], "FILLED", ts, d, {"shares": shares, "price": price, "rule": rule, "notes": notes})

    def _fill_sell(self, acc, o, bar, f: Decimal, d: date):
        st = self.store
        ts = session_open(d)
        pos = st.open_position(acc, o["sleeve"], o["symbol"])
        if pos is None:
            self._event(o["order_id"], "CANCELLED", ts, d, {"reason": "SIN_POSICION_AL_EJECUTAR"})
            return
        limit = D(o["limit_price"]) / f if o["limit_price"] else None
        if o["order_type"] == "MARKET":
            raw, price, rule = bar.open, bar.open * (1 - self.slip), "MARKET_OPEN"
        elif bar.open >= limit:
            raw, price, rule = bar.open, max(bar.open * (1 - self.slip), limit), "LIMIT_OPEN"
        elif bar.high >= limit:
            raw, price, rule = limit, limit, "LIMIT"
        else:
            return
        shares = pos.shares if o["sell_all"] else min(D(o["shares_req"]) * f, pos.shares)
        self._fill(o["order_id"], acc, pos.position_id, pos.sleeve, pos.symbol, "SELL", d, rule, raw, price,
                   q_shares(shares) if shares < pos.shares else pos.shares, self.cfg.fee_usd, o["reason"])
        self._event(o["order_id"], "FILLED", ts, d, {"shares": shares, "price": price, "rule": rule})

    def _nav_at_open(self, acc: str, d: date) -> Decimal:
        cash = self.store.sleeve_cash(acc, "CORE") + self.store.sleeve_cash(acc, "SAT")
        val = ZERO
        for p in self.store.open_positions(acc):
            b = self.store.bar(p.symbol, d) or self.store.last_bar_on_or_before(p.symbol, d)
            val += p.shares * b.open if b else p.cost
        return cash + val

    # ---------------------------------------------------------------- 4. stops y objetivos
    def _stops_targets(self, acc: str, d: date):
        st = self.store
        for p in st.open_positions(acc):
            stop = st.current_stop(p.position_id)
            if stop is None:
                continue  # núcleo: sin stop por diseño
            bar = st.bar(p.symbol, d)
            if bar is None:
                continue
            entered_today = p.opened == d.isoformat()
            consumed = st.consumed_targets(p.position_id)
            targets = [t for t in st.current_targets(p.position_id) if pkey(t["price"]) not in consumed]
            targets.sort(key=lambda t: D(t["price"]))
            if not entered_today and bar.open <= stop:
                self._exit(acc, p, d, bar.open, bar.open * (1 - self.slip), "STOP_GAP", p.shares, "stop (gap)")
                continue
            if not entered_today:
                for t in list(targets):
                    tp = D(t["price"])
                    if bar.open >= tp:
                        p = self._take(acc, p, d, t, bar.open, max(bar.open * (1 - self.slip), tp), "TARGET_GAP")
                        targets.remove(t)
                        if p is None:
                            break
                if p is None:
                    continue
            if bar.low <= stop:
                self._exit(acc, p, d, stop, stop * (1 - self.slip), "STOP", p.shares, "stop")
                continue
            for t in targets:
                tp = D(t["price"])
                if bar.high >= tp:
                    p = self._take(acc, p, d, t, tp, tp, "TARGET")
                    if p is None:
                        break

    def _take(self, acc, p: Position, d, t, raw, price, kind) -> Position | None:
        pct = D(t["sell_pct"])
        shares = p.shares if pct >= HUNDRED else q_shares(p.shares * pct / HUNDRED)
        rule = f"{kind}@{pkey(t['price'])}"
        self._exit(acc, p, d, raw, price, rule, shares, f"objetivo {pkey(t['price'])} ({pkey(pct)}%)")
        np_ = self.store.positions(acc)[p.position_id]
        return np_ if np_.is_open else None

    def _exit(self, acc, p: Position, d, raw, price, rule, shares, reason):
        if shares <= EPS:
            return
        self._fill(None, acc, p.position_id, p.sleeve, p.symbol, "SELL", d, rule, raw, price,
                   min(shares, p.shares), self.cfg.fee_usd, reason)
        self.store.journal(acc, iso(session_open(d)), rule.split("@")[0], f"{p.symbol}: {reason} a {q_money(price)}",
                           {"position_id": p.position_id}, d)

    def _fill(self, order_id, acc, pid, sleeve, sym, side, d, rule, raw, price, shares, fee, reason):
        price = q_money(price)
        gross = q_money(shares * price) if side != "SPLIT" else ZERO
        self.store.x(
            "INSERT INTO fills (order_id, account_id, position_id, sleeve, symbol, side, session_date, fill_rule, "
            "raw_price, price, shares, gross, fee, reason) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (order_id, acc, pid, sleeve, sym, side, d.isoformat(), rule, str(q_money(raw)), str(price), str(shares),
             str(gross), str(fee if side != "SPLIT" else ZERO), reason))

    # ---------------------------------------------------------------- 5. vencimientos
    def _expire(self, acc: str, d: date):
        st = self.store
        open_ts = session_open(d)
        for o in st.pending_orders(acc):
            decided = datetime.fromisoformat(o["ts_decision"])
            if decided >= open_ts:
                continue
            if o["time_in_force"] == "DAY":
                self._event(o["order_id"], "EXPIRED", session_close(d), d, {"reason": "DAY sin ejecutar"})
                continue
            seen = [s for s in st.sessions(self.cfg.core_symbol, decided.astimezone(NY).date(), d)
                    if session_open(s) > decided]
            if len(seen) >= self.cfg.gtc_max_sessions:
                self._event(o["order_id"], "EXPIRED", session_close(d), d,
                            {"reason": f"GTC vencida tras {len(seen)} ruedas"})

    # ---------------------------------------------------------------- 6. NAV
    def _nav(self, acc: str, d: date):
        st = self.store
        cash_core = st.sleeve_cash(acc, "CORE")
        cash_sat = st.sleeve_cash(acc, "SAT")
        core_val, sat_val, stale = cash_core, cash_sat, []
        for p in st.open_positions(acc):
            b = st.bar(p.symbol, d)
            if b is None:
                b = st.last_bar_on_or_before(p.symbol, d)
                stale.append(p.symbol)
            v = p.shares * b.close if b else p.cost
            if p.sleeve == "CORE":
                core_val += v
            else:
                sat_val += v
        nav = core_val + sat_val
        flows = st.flows_on(acc, d)
        prev = st.last_nav(acc, before=d)
        prev_nav = D(prev["nav"]) if prev else ZERO
        prev_idx = D(prev["twr_index"]) if prev else Decimal(1)
        base = prev_nav + flows
        r = (nav / base - 1) if base > 0 else ZERO
        idx = prev_idx * (1 + r)
        st.x("INSERT INTO nav_daily VALUES (?,?,?,?,?,?,?,?,?,?)",
             (acc, d.isoformat(), str(q_money(nav)), str(q_money(cash_core + cash_sat)),
              str(q_money(nav - cash_core - cash_sat)), str(q_money(core_val)), str(q_money(sat_val)), str(flows),
              str(idx.quantize(Decimal("0.0000000001"))), json.dumps(stale)))
