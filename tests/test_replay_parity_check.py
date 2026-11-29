from scripts.compare_replay_vs_production import (
    compare_inputs,
    compare_orders,
    evaluate,
    replay_orders,
)

PROD_PLAN = dict(id="p1", created_at="2026-11-27T11:02:00-03:00", feasible=True, gate="NORMAL")


def trace(buys=(), sells=(), **extra):
    base = dict(
        cutoff_art="2026-11-27T11:00:00-03:00",
        main_completed=True,
        engine_kwargs=dict(no_radar=True, no_llm=True),
        main_return=dict(execution_plan=dict(
            gate="NORMAL",
            buy_orders=[dict(ticker=t, amount_ars=a) for t, a in buys],
            sell_orders=[dict(ticker=t, amount_ars=a) for t, a in sells])),
        input_positions=[dict(ticker="AMD", quantity=10)],
        input_cash_ars=1000.0,
    )
    return {**base, **extra}


def prod(*orders, snapshot=None):
    return dict(plan=PROD_PLAN, blocked=0, snapshot=snapshot,
                orders=[dict(ticker=t, side=s, amount_ars=a) for t, s, a in orders])


def test_same_orders_within_tolerance_is_parity():
    result = compare_orders([dict(ticker="AMD", side="SELL", amount_ars=105_000)],
                            [dict(ticker="amd", side="SELL", amount_ars=100_000)])
    assert result["status"] == "PARITY_OK"
    assert result["matched"][0]["rel_diff"] == 0.05


def test_matched_rows_carry_units_price_and_theoretical_for_diagnosis():
    result = compare_orders(
        [dict(ticker="GE", side="BUY", amount_ars=356000, quantity_est=5, reference_price=71200, theoretical_ars=379783)],
        [dict(ticker="GE", side="BUY", amount_ars=283000, quantity_est=4, reference_price=70750, theoretical_ars=300000)],
        rule="v1")
    assert result["status"] == "PARITY_FAIL"  # rule v1, as registered for 27/11
    detail = result["matched"][0]["detail"]
    assert detail["replay"]["quantity_est"] == 5 and detail["production"]["quantity_est"] == 4


def test_amount_outside_tolerance_fails():
    result = compare_orders([dict(ticker="AMD", side="SELL", amount_ars=120_000)],
                            [dict(ticker="AMD", side="SELL", amount_ars=100_000)])
    assert result["status"] == "PARITY_FAIL"
    assert result["out_of_tolerance"][0]["ticker"] == "AMD"


def test_missing_or_extra_order_fails_and_side_matters():
    result = compare_orders([dict(ticker="AMD", side="BUY", amount_ars=1)],
                            [dict(ticker="AMD", side="SELL", amount_ars=1)])
    assert result["status"] == "PARITY_FAIL"
    assert result["only_replay"] == [dict(ticker="AMD", side="BUY", amount_ars=1)]
    assert result["only_production"] == [dict(ticker="AMD", side="SELL", amount_ars=1)]


def test_both_empty_agree_but_are_flagged_trivial():
    result = compare_orders([], [])
    assert result["status"] == "PARITY_OK" and result["trivial"] is True


def test_replay_orders_read_both_sides():
    orders = replay_orders(dict(buy_orders=[dict(ticker="nvda", amount_ars=5)], sell_orders=[dict(ticker="AMD")]))
    none = dict(quantity_est=None, reference_price=None, theoretical_ars=None)
    assert orders == [dict(ticker="NVDA", side="BUY", amount_ars=5.0, **none),
                      dict(ticker="AMD", side="SELL", amount_ars=0.0, **none)]


def test_legacy_cut_is_not_evaluable():
    result = evaluate(trace(engine_kwargs=dict(no_radar=False)), prod(), 0.10)
    assert result["status"] == "NOT_EVALUABLE"


def test_missing_production_plan_is_not_evaluable():
    result = evaluate(trace(), dict(plan=None, orders=[], blocked=0, snapshot=None), 0.10)
    assert result["status"] == "NOT_EVALUABLE"


def test_evaluate_reports_inputs_without_letting_them_decide():
    snapshot = dict(scraped_at="2026-11-27T10:58:00-03:00", cash=1000.0,
                    positions=[dict(ticker="AMD", quantity=12)])
    result = evaluate(trace(sells=[("AMD", 100)]), prod(("AMD", "SELL", 100), snapshot=snapshot), 0.10)
    assert result["status"] == "PARITY_OK"
    assert result["inputs"]["status"] == "INPUTS_DIFFER"
    assert result["inputs"]["quantity_diffs"] == [dict(ticker="AMD", replay=10.0, production=12.0)]


def test_same_inputs():
    snapshot = dict(scraped_at="x", cash=1000.0, positions=[dict(ticker="AMD", quantity=10)])
    assert compare_inputs(trace(), snapshot)["status"] == "SAME_INPUTS"


def test_gate_is_reported_as_an_input():
    t = trace(sells=[("AMD", 100)])
    t["main_return"]["execution_plan"]["gate"] = "CAUTIOUS"
    result = evaluate(t, prod(("AMD", "SELL", 100)), 0.10)
    assert result["gate"] == dict(replay="CAUTIOUS", production="NORMAL", same=False)


from scripts.compare_replay_vs_production import aggregate


def _ge(q_replay, q_prod, a_replay, a_prod):
    return ([dict(ticker="GE", side="BUY", amount_ars=a_replay, quantity_est=q_replay)],
            [dict(ticker="GE", side="BUY", amount_ars=a_prod, quantity_est=q_prod)])


def test_rule_v2_accepts_one_unit_difference_v1_does_not():
    replay, prod_ = _ge(5, 4, 356000, 283000)  # the 27/11 16:00 case
    assert compare_orders(replay, prod_, rule="v1")["status"] == "PARITY_FAIL"
    assert compare_orders(replay, prod_, rule="v2")["status"] == "PARITY_OK"


def test_rule_v2_rejects_two_units_beyond_ten_percent():
    replay, prod_ = _ge(6, 4, 427200, 283000)
    assert compare_orders(replay, prod_, rule="v2")["status"] == "PARITY_FAIL"


def test_rule_v2_requires_the_same_gate():
    t = trace(sells=[("AMD", 100)])
    t["main_return"]["execution_plan"]["gate"] = "CAUTIOUS"
    result = evaluate(t, prod(("AMD", "SELL", 100)), 0.10, "v2")
    assert result["status"] == "PARITY_FAIL" and result["gate_mismatch"]


def test_missing_anchor_snapshot_is_not_evaluable():
    result = evaluate(trace(start_portfolio=dict(missing=True)), prod(), 0.10)
    assert result["status"] == "NOT_EVALUABLE"


def test_run_verdict_needs_five_cuts_with_orders_and_eighty_percent():
    ok = dict(status="PARITY_OK", trivial=False)
    fail = dict(status="PARITY_FAIL", trivial=False)
    empty = dict(status="PARITY_OK", trivial=True)
    na = dict(status="NOT_EVALUABLE")
    assert aggregate([ok] * 4 + [empty] * 3 + [na])["status"] == "INSUFFICIENT"
    assert aggregate([ok] * 4 + [fail])["status"] == "PARITY_OK"   # 4/5 = 80%
    assert aggregate([ok] * 3 + [fail] * 2)["status"] == "PARITY_FAIL"
