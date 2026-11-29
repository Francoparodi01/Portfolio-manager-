import asyncio
import sys
import types

import pytest

from src.analysis import outcome_resolvers as resolvers


class _Acquire:
    async def __aenter__(self):
        return "conn"

    async def __aexit__(self, *args):
        return False


class _Pool:
    def acquire(self):
        return _Acquire()


class _Db:
    async def get_pool(self):
        return _Pool()


@pytest.fixture
def fakes(monkeypatch):
    calls = []

    async def hold(conn, *, lookback_days):
        calls.append(("hold", conn, lookback_days))
        return 3

    class Store:
        def __init__(self, pool):
            calls.append(("store",))

        async def resolve_pending_outcomes(self, db):
            calls.append(("discovery",))
            return 10

        async def resolve_pending_setup_events(self, db):
            calls.append(("setup_events",))
            return 7

        async def resolve_pending_setup_outcomes(self, db):
            calls.append(("setup_outcomes",))
            return 5

    monkeypatch.setitem(sys.modules, "src.analysis.position_hold_audit",
                        types.SimpleNamespace(resolve_position_hold_outcomes=hold))
    monkeypatch.setitem(sys.modules, "src.analysis.radar_discovery", types.SimpleNamespace(RadarDiscoveryStore=Store))
    return calls, Store


def test_all_resolvers_run_and_setup_events_precede_setup_outcomes(fakes):
    calls, _ = fakes
    result = asyncio.run(resolvers.resolve_auxiliary_outcomes(_Db(), lookback_days=90, discovery=True))
    assert result == dict(hold_audit=3, radar_discovery=10, radar_setup_events=7, radar_setup_outcomes=5)
    names = [c[0] for c in calls]
    assert names.index("setup_events") < names.index("setup_outcomes")
    assert ("hold", "conn", 90) in calls


def test_one_failure_does_not_stop_the_others(fakes):
    calls, Store = fakes

    async def boom(self, db):
        raise RuntimeError("db down")

    Store.resolve_pending_setup_events = boom
    result = asyncio.run(resolvers.resolve_auxiliary_outcomes(_Db(), discovery=True))
    assert result["radar_setup_events"] is None
    assert result["radar_setup_outcomes"] == 5 and result["hold_audit"] == 3


def test_discovery_flag_off_runs_only_hold(fakes, monkeypatch):
    monkeypatch.setenv("RADAR_DISCOVERY_LEDGER_ENABLED", "false")
    result = asyncio.run(resolvers.resolve_auxiliary_outcomes(_Db()))
    assert result == dict(hold_audit=3)


def test_scheduler_and_script_use_the_shared_resolvers():
    from pathlib import Path

    root = Path(__file__).resolve().parents[1]
    for path in ("src/scheduler/runner.py", "scripts/update_outcomes.py"):
        source = (root / path).read_text(encoding="utf-8")
        assert "resolve_auxiliary_outcomes" in source, path
        assert "resolve_pending_setup_outcomes" not in source, path  # no private copy that can drift


def test_setup_metadata_is_read_back_from_jsonb_text():
    from src.analysis.radar_discovery import _jsonb_dict

    assert _jsonb_dict('{"price_basis_as_of": "2026-11-27T19:00:00+00:00"}') == {
        "price_basis_as_of": "2026-11-27T19:00:00+00:00"}
    assert _jsonb_dict({"a": 1}) == {"a": 1}
    assert _jsonb_dict(None) == {} and _jsonb_dict("") == {} and _jsonb_dict(b'{"b": 2}') == {"b": 2}
    assert _jsonb_dict("[1, 2]") == {}
