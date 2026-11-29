"""P1 (29/11/2026): the explorer's regex missed quoted/qualified relations and let a
query read other owners' rows and arbitrary tables. These cases must stay rejected."""
import pytest

from src.agentic.contracts import ToolValidationError
from src.agentic.sql_explorer import _scoped_query, validate_exploratory_sql


@pytest.mark.parametrize("sql", [
    # the reported bypass: an allowed relation + a quoted, schema-qualified one
    'SELECT d.ticker FROM decision_log d JOIN "public"."broker_fills" b ON true',
    'SELECT * FROM "public".decision_log',
    'SELECT * FROM public."decision_log"',
    # quoted names outside the allowlist
    'SELECT d.ticker FROM decision_log d JOIN "bot_users" u ON true',
    'SELECT * FROM decision_log d JOIN "Decision_Log" x ON true',
    'SELECT * FROM decision_log d JOIN pg_catalog.pg_authid a ON true',
    'SELECT * FROM decision_log d JOIN "pg_catalog"."pg_user" a ON true',
    # functions outside the allowlist, also qualified or quoted
    'SELECT "pg_read_file"(\'/etc/passwd\') FROM decision_log',
    'SELECT pg_catalog.current_setting(\'x\') FROM decision_log',
    'SELECT myschema.lower(ticker) FROM decision_log',
    'SELECT txid_current() FROM decision_log',
    # constructs that read outside the scoped CTEs or change state
    'SELECT * FROM decision_log WHERE ticker IN (SELECT ticker FROM broker_fills)',
    'SELECT * FROM decision_log d JOIN LATERAL generate_series(1, 3) g ON true',
    'SELECT * INTO new_table FROM decision_log',
    'SELECT * FROM decision_log FOR UPDATE',
    'SELECT * FROM decision_log WHERE owner_chat_id = $1',
    'SELECT * FROM decision_log TABLESAMPLE SYSTEM (10)',
    'SELECT 1',
])
def test_parse_tree_rejects_bypasses(sql):
    with pytest.raises(ToolValidationError):
        validate_exploratory_sql(sql)


def test_quoted_allowlisted_name_resolves_to_the_scoped_cte():
    query, relations = validate_exploratory_sql('SELECT ticker FROM "decision_log" WHERE outcome_5d IS NOT NULL')
    assert relations == ("decision_log",)
    wrapped = _scoped_query(query, relations, allow_legacy_null=False, max_rows=10)
    # Postgres resolves "decision_log" to the CTE named decision_log, which filters by owner.
    assert wrapped.startswith("WITH decision_log AS (SELECT * FROM public.decision_log WHERE owner_chat_id = $1)")


@pytest.mark.parametrize("sql", [
    "SELECT decision, COUNT(*) AS n, AVG(outcome_20d) FROM decision_log GROUP BY decision",
    "SELECT ticker, pg_catalog.lower(ticker), date_trunc('day', decided_at) FROM decision_log",
    "SELECT ticker, ROW_NUMBER() OVER (PARTITION BY ticker ORDER BY decided_at) FROM decision_log",
    "SELECT COALESCE(outcome_5d, 0), CASE WHEN outcome_5d > 0 THEN 1 ELSE 0 END FROM decision_log",
    "SELECT d.ticker, COUNT(*) FROM decision_log d LEFT JOIN broker_fills b ON b.ticker = d.ticker GROUP BY d.ticker",
])
def test_ordinary_analytics_still_pass(sql):
    validate_exploratory_sql(sql)


def test_conversational_chat_never_triggers_an_operational_sync():
    from pathlib import Path

    source = (Path(__file__).resolve().parents[1] / "scripts" / "telegram_conversational.py").read_text(encoding="utf-8")
    assert "refresh_callback=None" in source
    assert "sync_operational_state" not in source


def test_agent_image_installs_the_parser():
    from pathlib import Path

    root = Path(__file__).resolve().parents[1]
    assert "pglast" in (root / "requirements-agent.txt").read_text(encoding="utf-8")
    assert "requirements-agent.txt" in (root / "Dockerfile").read_text(encoding="utf-8")
