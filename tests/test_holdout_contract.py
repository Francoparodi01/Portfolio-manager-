from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd
import pytest

from src.analysis.holdout_contract import (
    APPROVED,
    IN_PROGRESS,
    INCONCLUSIVE,
    INVALID_FREEZE,
    NOT_PREREGISTERED,
    REJECTED,
    _excess,
    evaluate_holdout,
    load_contract,
)

FROZEN = "2026-12-24T21:00:00+00:00"  # any freeze after the contract registration


@pytest.fixture
def contract():
    loaded = load_contract()
    assert loaded is not None, "config/holdout_contract.json missing"
    return loaded


def _cohort(n, n_dates, outcome, bench=0.0, decision="BUY", start="2026-12-25", seed=0):
    rng = np.random.default_rng(seed)
    day0 = datetime.fromisoformat(start).replace(hour=15, tzinfo=timezone.utc)
    rows = []
    for i in range(n):
        rows.append({
            "decided_at": (day0 + timedelta(days=i % n_dates, minutes=i)).isoformat(),
            "decision": decision,
            "effective_outcome_5d": outcome + rng.normal(0, 0.005),
            "benchmark_return_5d": bench,
        })
    return pd.DataFrame(rows).sort_values("decided_at").reset_index(drop=True)


def test_contract_file_fixes_the_preregistered_parameters(contract):
    assert contract["primary"]["metric"] == "net_excess"
    assert contract["primary"]["horizon"] == "5d"
    assert contract["primary"]["cost_bps_per_order"] == 75
    assert contract["sensitivity"]["cost_bps_per_order"] == 100
    assert contract["primary"]["orders"] == contract["sensitivity"]["orders"] == {"BUY": 2, "SELL": 1}
    assert contract["decision_rule"]["min_n"] == 40
    assert contract["decision_rule"]["min_dates"] == 20


def test_freeze_before_registration_is_not_preregistered(contract):
    result = evaluate_holdout(_cohort(45, 25, 0.03), contract,
                              frozen_since="2026-11-27T12:00:26+00:00", freeze_ok=True)
    assert result.status == NOT_PREREGISTERED


def test_below_target_is_in_progress_and_shows_partials(contract):
    result = evaluate_holdout(_cohort(30, 18, 0.03), contract, frozen_since=FROZEN, freeze_ok=True)
    assert result.status == IN_PROGRESS
    assert result.n == 30
    assert result.primary["estimate"] is not None  # partials visible, labeled not evaluable


def test_positive_excess_is_approved(contract):
    result = evaluate_holdout(_cohort(45, 25, 0.03), contract, frozen_since=FROZEN, freeze_ok=True)
    assert result.status == APPROVED
    assert result.n >= 40 and result.n_dates >= 20
    assert result.primary["lower"] > 0
    assert result.post_target_n == 45 - result.n


def test_negative_excess_is_rejected(contract):
    result = evaluate_holdout(_cohort(45, 25, -0.03), contract, frozen_since=FROZEN, freeze_ok=True)
    assert result.status == REJECTED


def test_noise_is_inconclusive(contract):
    cohort = _cohort(45, 25, 0.015)  # gross == primary cost: net excess around 0
    cohort["effective_outcome_5d"] += np.random.default_rng(1).normal(0, 0.03, len(cohort))
    result = evaluate_holdout(cohort, contract, frozen_since=FROZEN, freeze_ok=True)
    assert result.status == INCONCLUSIVE


def test_broken_freeze_invalidates(contract):
    result = evaluate_holdout(_cohort(45, 25, 0.03), contract, frozen_since=FROZEN, freeze_ok=False)
    assert result.status == INVALID_FREEZE


def test_decisions_after_the_target_do_not_change_the_verdict(contract):
    good = _cohort(45, 25, 0.03)
    bad = _cohort(200, 40, -0.10, start="2027-02-01", seed=2)
    result = evaluate_holdout(pd.concat([good, bad], ignore_index=True), contract,
                              frozen_since=FROZEN, freeze_ok=True)
    assert result.status == APPROVED
    assert result.post_target_n == 245 - result.n


def test_unmatured_decision_inside_the_sample_keeps_it_in_progress(contract):
    cohort = _cohort(45, 25, 0.03)
    cohort.loc[0, "effective_outcome_5d"] = np.nan
    result = evaluate_holdout(cohort, contract, frozen_since=FROZEN, freeze_ok=True)
    assert result.status == IN_PROGRESS
    assert result.pending == 1


def test_matured_without_benchmark_is_excluded_and_counted(contract):
    cohort = _cohort(46, 25, 0.03)
    cohort.loc[0, "benchmark_return_5d"] = np.nan
    result = evaluate_holdout(cohort, contract, frozen_since=FROZEN, freeze_ok=True)
    assert result.excluded_no_benchmark == 1
    assert result.status == APPROVED


def test_sell_inverts_the_benchmark():
    rows = pd.DataFrame([{"decision": "SELL", "effective_outcome_5d": 0.01, "benchmark_return_5d": -0.02}])
    assert _excess(rows, "5d", {"cost_bps": 75}).iloc[0] == pytest.approx(0.01 - 0.0075 - 0.02)


def test_render_lines_label_partials_and_are_valid_telegram_html(contract):
    from src.analysis.viability_audit import render_holdout_lines
    from src.core.telegram_format import validate_telegram_html

    partial = evaluate_holdout(_cohort(30, 18, 0.03), contract, frozen_since=FROZEN, freeze_ok=True)
    text = "\n".join(render_holdout_lines(partial))
    assert "en curso: no evaluable" in text and "parcial, no evaluable" in text
    assert "n<b>30</b>/40" in text
    assert validate_telegram_html(text)[0]
    final = evaluate_holdout(_cohort(45, 25, 0.03), contract, frozen_since=FROZEN, freeze_ok=True)
    text = "\n".join(render_holdout_lines(final))
    assert "APROBADO" in text and "parcial" not in text
    assert validate_telegram_html(text)[0]
