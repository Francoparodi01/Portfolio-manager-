"""Lote v4, candidato 6: refresh de cartera fallido en rueda → plan registrado pero no operable."""
from datetime import datetime

from scripts.run_analysis import (
    ART_TZ,
    _portfolio_refresh_block_reason,
    _render_not_operable_plan,
    plan_macro_payload,
)
from src.analysis.enums import DecisionType
from src.analysis.execution_planner import (
    PORTFOLIO_REFRESH_BLOCK_CODE,
    DecisionIntent,
    ExecutionPlan,
    OrderIntent,
    OrderSide,
    mark_plan_not_operable,
)
from src.analysis.validators import validate_execution_plan
from src.core.analysis_profile import full_analysis_args


def _decision(ticker, action, current, target):
    return DecisionIntent(ticker=ticker, action=action, reason_primary="señal", reason_secondary=None,
                          current_weight=current, target_weight=target, delta_weight=target - current,
                          executable_target_weight=target)


def _plan():
    sell = OrderIntent(ticker="AAPL", side=OrderSide.SELL, action=DecisionType.SELL_PARTIAL,
                       amount_ars=100_000.0, theoretical_ars=120_000.0, quantity_est=10.0,
                       reference_price=10_000.0, reason="score negativo", priority=1, origin="SIGNAL")
    buy = OrderIntent(ticker="MSFT", side=OrderSide.BUY, action=DecisionType.BUY,
                      amount_ars=80_000.0, theoretical_ars=80_000.0, quantity_est=4.0,
                      reference_price=20_000.0, reason="score positivo", priority=3, origin="OPTIMIZER")
    return ExecutionPlan(
        decisions=[_decision("AAPL", DecisionType.SELL_PARTIAL, 0.30, 0.20),
                   _decision("MSFT", DecisionType.BUY, 0.10, 0.18),
                   _decision("KO", DecisionType.HOLD, 0.05, 0.05)],
        sell_orders=[sell], buy_orders=[buy], blocked_orders=[],
        cash_before=50_000.0, gross_sell_ars=100_000.0, fee_sell_ars=600.0, net_sell_ars=99_400.0,
        gross_buy_ars=80_000.0, fee_buy_ars=480.0, cash_after=68_920.0,
        feasible=True, gate="NORMAL", summary="1 venta | 1 compra",
        authority_shadow={"AAPL": {"baseline_executable_sell_ars": 100_000.0}},
    )


def test_marked_plan_has_no_executable_orders_and_keeps_what_it_wanted():
    plan = mark_plan_not_operable(_plan(), "la cartera no se pudo refrescar (timeout)")
    assert plan.sell_orders == [] and plan.buy_orders == []
    assert (plan.gross_sell_ars, plan.net_sell_ars, plan.gross_buy_ars) == (0.0, 0.0, 0.0)
    assert plan.cash_after == plan.cash_before
    blocked = {o.ticker: o for o in plan.blocked_orders}
    assert blocked["AAPL"].side is OrderSide.SELL and blocked["MSFT"].side is OrderSide.BUY
    assert blocked["AAPL"].theoretical_ars == 120_000.0 and blocked["AAPL"].amount_ars == 0.0
    assert all(o.action is DecisionType.BLOCKED and o.block_code == PORTFOLIO_REFRESH_BLOCK_CODE
               for o in blocked.values())
    assert "SELL_PARTIAL" in blocked["AAPL"].reason
    by_ticker = {d.ticker: d for d in plan.decisions}
    assert by_ticker["AAPL"].action is DecisionType.BLOCKED
    assert by_ticker["KO"].action is DecisionType.HOLD          # sin orden: no cambia
    assert by_ticker["MSFT"].executable_target_weight == 0.10   # se queda donde está
    assert plan.authority_shadow["AAPL"]["baseline_executable_sell_ars"] == 0.0
    assert plan.verdict().startswith("Plan no operable")
    assert plan.warnings[0].startswith("Plan no operable")
    validate_execution_plan(plan)


def test_reason_applies_only_in_session():
    session = datetime(2026, 12, 1, 13, 0, tzinfo=ART_TZ)    # martes, en rueda
    saturday = datetime(2026, 12, 5, 13, 0, tzinfo=ART_TZ)
    assert "timeout" in _portfolio_refresh_block_reason("scheduler_refresh_timeout", session)
    assert _portfolio_refresh_block_reason("scheduler_refresh_timeout", saturday) is None
    assert _portfolio_refresh_block_reason(None, session) is None
    assert _portfolio_refresh_block_reason("   ", session) is None


def test_cli_args_render_and_macro_payload_carry_the_reason():
    args = full_analysis_args(1234, portfolio_refresh_failed="cocos_access_blocked")
    assert args[-2:] == ["--portfolio-refresh-failed", "cocos_access_blocked"]
    assert "--portfolio-refresh-failed" not in full_analysis_args(1234)
    plan = mark_plan_not_operable(_plan(), "motivo <x>")
    assert _render_not_operable_plan(plan) == [
        "⛔ <b>Plan no operable</b>: motivo &lt;x&gt;. No operar con este plan."]
    assert _render_not_operable_plan(_plan()) == []
    assert plan_macro_payload({}, {}, plan)["plan_not_operable_reason"] == "motivo <x>"


def test_none_plan_stays_none():
    assert mark_plan_not_operable(None, "x") is None
