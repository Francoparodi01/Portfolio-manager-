"""Lote v4: el macro que vio producción se guarda con cada plan formal (execution_plan_macro)."""
import json
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace as NS

from scripts.run_analysis import plan_macro_payload
from src.analysis.macro import MacroSnapshot
from src.collector.schema_migrations import EXECUTION_PLAN_PERSISTENCE_SQL

ROOT = Path(__file__).resolve().parents[1]


def test_payload_keeps_macro_regime_and_gate():
    snap = MacroSnapshot(fetched_at=datetime(2026, 12, 1, 14, tzinfo=timezone.utc), vix=31.5,
                         sp500=6800.0, sp500_chg=float("nan"), ccl=1480.0)
    report = NS(risk_gate_state="CAUTIOUS", risk_gate_reason="VIX 32 > 28",
                optimization=NS(method="MIN_VARIANCE", actual_engine="MIN_VARIANCE"))
    payload = plan_macro_payload(snap, {"market": "risk_off", "score": -0.4}, NS(gate="CAUTIOUS"), report)
    assert payload["macro_snapshot"]["vix"] == 31.5
    assert payload["macro_snapshot"]["sp500_chg"] is None          # NaN no entra al JSON
    assert payload["macro_snapshot"]["fetched_at"] == "2026-12-01T14:00:00+00:00"
    assert payload["macro_regime"] == {"market": "risk_off", "score": -0.4}
    assert (payload["plan_gate"], payload["risk_gate_state"]) == ("CAUTIOUS", "CAUTIOUS")
    assert payload["optimizer_method"] == "MIN_VARIANCE"
    json.dumps(payload, allow_nan=False)


def test_payload_never_raises_on_unexpected_inputs():
    payload = plan_macro_payload(NS(vix="x"), "NEUTRAL", NS(), None)
    assert payload["macro_regime"] == {"value": "NEUTRAL"}
    assert payload["risk_gate_state"] is None
    json.dumps(payload, allow_nan=False)


def test_table_is_created_with_the_plan_schema_and_in_init_sql():
    for sql in (EXECUTION_PLAN_PERSISTENCE_SQL, (ROOT / "init.sql").read_text(encoding="utf-8")):
        assert "CREATE TABLE IF NOT EXISTS execution_plan_macro" in sql
        assert "REFERENCES execution_plans(id) ON DELETE CASCADE" in sql


def test_macro_is_written_inside_the_plan_transaction():
    source = (ROOT / "scripts" / "run_analysis.py").read_text(encoding="utf-8")
    block = source[source.index("async with conn.transaction():"):]
    assert block.index("await _persist_execution_plan(conn)") < block.index("await _persist_plan_macro(conn)")
    assert "rebalance_report=rebalance_report," in source
