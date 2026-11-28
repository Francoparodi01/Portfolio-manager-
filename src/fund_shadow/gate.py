"""Gate de reglas: código determinista, corre antes de registrar cualquier orden.

Reglas del fondo: solo spot, sin apalancamiento, stop desde el primer día,
el stop nunca se baja, nunca se retira plata (esto último vive en el esquema:
no existe ningún asiento de retiro y cash_flows exige amount > 0).
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from decimal import Decimal

from .config import FundConfig
from .models import ZERO, BuyAction, RaiseStopAction, SellAction, SetTargetsAction

ALLOWED_TYPES = {"EQUITY", "ETF"}
LEVERAGED_NAME = re.compile(r"(\b[2-5]X\b|ULTRA|INVERSE|\bBEAR\b|\bBULL\b|LEVERAGED|PROSHARES SHORT)", re.I)


@dataclass(frozen=True)
class GateContext:
    cfg: FundConfig
    core_pct: Decimal
    quote_type: str | None
    asset_name: str
    ref_price: Decimal | None          # último cierre disponible al momento de decidir (PIT)
    cash_available: Decimal            # cash del sleeve menos compras pendientes
    nav_ref: Decimal                   # NAV de la cuenta al momento de decidir
    held_shares: Decimal = ZERO
    current_stop: Decimal | None = None
    open_positions: int = 0
    pending_sell_shares: Decimal = ZERO


@dataclass
class GateDecision:
    accepted: bool
    reasons: list[str] = field(default_factory=list)
    amount_usd: Decimal | None = None
    stop_price: Decimal | None = None
    est_shares: Decimal | None = None
    risk_usd: Decimal | None = None
    risk_cap_usd: Decimal | None = None
    sizing: str = "EXPLICIT"


def symbol_reasons(cfg: FundConfig, symbol: str, quote_type: str | None, name: str) -> list[str]:
    if quote_type is None:
        return ["SIN_INFO_DEL_ACTIVO"]  # fail closed: sin metadata no se opera
    qt = quote_type.upper()
    if qt not in ALLOWED_TYPES:
        return [f"TIPO_NO_PERMITIDO:{qt}"]
    if symbol in cfg.allowed_exceptions:
        return []
    if symbol in cfg.blocked_symbols:
        return ["APALANCADO_O_INVERSO"]
    if qt == "ETF" and LEVERAGED_NAME.search(name or ""):
        return ["APALANCADO_O_INVERSO_POR_NOMBRE"]
    return []


def check_buy(a: BuyAction, ctx: GateContext) -> GateDecision:
    cfg = ctx.cfg
    reasons = symbol_reasons(cfg, a.symbol, ctx.quote_type, ctx.asset_name)
    if ctx.core_pct >= 100:
        reasons.append("CUENTA_NO_DISCRECIONAL")
    if cfg.park_idle_cash and a.symbol == cfg.core_symbol:
        reasons.append("SIMBOLO_RESERVADO_PARA_EL_ESTACIONAMIENTO")
    if ctx.ref_price is None or ctx.ref_price <= 0:
        reasons.append("SIN_PRECIO_DE_REFERENCIA")
        return GateDecision(False, reasons)

    slip = cfg.slippage_pct / 100
    entry = a.limit_price if a.order_type == "LIMIT" else ctx.ref_price * (1 + slip)

    # stop: obligatorio y nunca más bajo que el vigente
    stop = a.stop_price
    if ctx.held_shares > 0 and ctx.current_stop is not None:
        if stop is None:
            stop = ctx.current_stop
        elif stop < ctx.current_stop:
            reasons.append("STOP_MENOR_AL_VIGENTE")
    if stop is None:
        reasons.append("STOP_OBLIGATORIO")
        return GateDecision(False, reasons)
    if stop >= entry or stop >= ctx.ref_price:
        reasons.append("STOP_ENCIMA_DE_LA_ENTRADA")
    if any(t.price <= entry for t in a.targets):
        reasons.append("OBJETIVO_DEBAJO_DE_LA_ENTRADA")
    if ctx.held_shares <= 0 and cfg.max_positions is not None and ctx.open_positions >= cfg.max_positions:
        reasons.append("MAXIMO_DE_POSICIONES")

    available = ctx.cash_available
    fee = cfg.fee_usd
    risk_cap = cfg.risk_per_position_pct / 100 * ctx.nav_ref
    existing_risk = max(ZERO, ctx.held_shares * (ctx.ref_price - stop))
    remaining = risk_cap - existing_risk
    per_share = entry - stop
    if per_share <= 0:
        return GateDecision(False, reasons or ["STOP_ENCIMA_DE_LA_ENTRADA"])
    max_by_risk = (remaining / per_share) * entry + fee if remaining > 0 else ZERO

    sizing = "EXPLICIT"
    if a.amount_usd is None:
        sizing = "RISK"
        amount = min(available, max_by_risk)
        if remaining <= 0:
            reasons.append("RIESGO_DE_POSICION_AGOTADO")
    else:
        amount = a.amount_usd
        if amount > available:
            reasons.append("EFECTIVO_INSUFICIENTE")
        if amount > max_by_risk + Decimal("0.01"):
            reasons.append("RIESGO_EXCEDIDO")
    if available <= fee:
        reasons.append("SIN_EFECTIVO")
    if amount < max(cfg.min_order_usd, fee + Decimal("0.01")):
        reasons.append("ORDEN_MENOR_AL_MINIMO")

    est_shares = (amount - fee) / entry if amount > fee else ZERO
    risk_usd = est_shares * per_share + existing_risk
    reasons = list(dict.fromkeys(reasons))
    return GateDecision(not reasons, reasons, amount, stop, est_shares, risk_usd, risk_cap, sizing)


def check_sell(a: SellAction, ctx: GateContext) -> GateDecision:
    reasons = []
    if ctx.cfg.park_idle_cash and a.symbol == ctx.cfg.core_symbol:
        return GateDecision(False, ["SIMBOLO_RESERVADO_PARA_EL_ESTACIONAMIENTO"])
    free = ctx.held_shares - ctx.pending_sell_shares
    if ctx.held_shares <= 0:
        reasons.append("SIN_POSICION")
    elif free <= 0:
        reasons.append("YA_HAY_VENTA_PENDIENTE_POR_EL_TOTAL")
    elif a.shares is not None and a.shares > free:
        reasons.append("VENTA_MAYOR_A_TENENCIA")  # sin cortos
    return GateDecision(not reasons, reasons)


def check_raise_stop(a: RaiseStopAction, ctx: GateContext) -> GateDecision:
    reasons = []
    if ctx.held_shares <= 0 or ctx.current_stop is None:
        reasons.append("SIN_POSICION")
    else:
        if a.stop_price < ctx.current_stop:
            reasons.append("STOP_NUNCA_SE_BAJA")
        if ctx.ref_price is not None and a.stop_price >= ctx.ref_price:
            reasons.append("STOP_ENCIMA_DEL_PRECIO_USAR_SELL")
    return GateDecision(not reasons, reasons, stop_price=a.stop_price)


def check_set_targets(a: SetTargetsAction, ctx: GateContext) -> GateDecision:
    reasons = []
    if ctx.held_shares <= 0:
        reasons.append("SIN_POSICION")
    elif ctx.ref_price is not None and any(t.price <= ctx.ref_price for t in a.targets):
        reasons.append("OBJETIVO_DEBAJO_DEL_PRECIO")
    return GateDecision(not reasons, reasons)
