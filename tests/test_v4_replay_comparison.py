from copy import deepcopy

import pytest

from scripts.validate_v4_captures import compare_runs


def _run():
    return {"inputs_sha256": {"fixture": "same"}, "cases": [{
        "capture_hash": "test", "decision_at": "2026-12-23T00:00:00+00:00",
        "technical": {}, "radar_gate": "NORMAL", "vix": 20, "rsi": {},
        "optimizer": {"weights": {"TEST": 0.5}, "orders": []},
    }]}


def test_replay_control_detects_one_basis_point_weight_change():
    baseline = _run()
    changed = deepcopy(baseline)
    assert compare_runs(baseline, changed)["optimizer_identical"] == 1
    changed["cases"][0]["optimizer"]["weights"]["TEST"] += 0.0001
    result = compare_runs(baseline, changed)
    assert result["optimizer_identical"] == 0
    assert result["max_weight_difference"] == pytest.approx(0.0001)


def test_replay_refuses_different_inputs():
    baseline = _run()
    changed = deepcopy(baseline)
    changed["inputs_sha256"]["fixture"] = "different"
    with pytest.raises(ValueError, match="different replay inputs"):
        compare_runs(baseline, changed)
