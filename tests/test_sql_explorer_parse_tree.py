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
    "SELECT decision, COUNT(*) AS n, AVG(outcome_20d) FROM decision_log WHERE is_primary_metric GROUP BY decision",
    "SELECT ticker, pg_catalog.lower(ticker), date_trunc('day', decided_at) FROM decision_log",
    "SELECT ticker, ROW_NUMBER() OVER (PARTITION BY ticker ORDER BY decided_at) FROM decision_log",
    "SELECT COALESCE(outcome_5d, 0), CASE WHEN outcome_5d > 0 THEN 1 ELSE 0 END FROM decision_log",
    "SELECT d.ticker, COUNT(*) FROM decision_log d LEFT JOIN broker_fills b ON b.ticker = d.ticker "
    "WHERE d.metric_scope = 'primary' GROUP BY d.ticker",
])
def test_ordinary_analytics_still_pass(sql):
    validate_exploratory_sql(sql)


@pytest.mark.parametrize("sql", [
    "SELECT date_trunc('month', decided_at), COUNT(*) FROM decision_log WHERE decision = 'SELL' GROUP BY 1",
    "SELECT COUNT(*) FROM decision_log",
    "SELECT AVG(outcome_5d) FROM position_hold_observations",
    "SELECT d.ticker, COUNT(*) FROM decision_log d JOIN broker_fills b ON b.ticker = d.ticker GROUP BY d.ticker",
])
def test_aggregates_over_decisions_must_separate_metric_scope(sql):
    with pytest.raises(ToolValidationError, match="metric_scope"):
        validate_exploratory_sql(sql)


@pytest.mark.parametrize("sql", [
    "SELECT date_trunc('month', decided_at), COUNT(*) FROM decision_log WHERE decision = 'SELL' AND is_primary_metric = true GROUP BY 1",
    "SELECT metric_scope, COUNT(*) FROM decision_log GROUP BY metric_scope",
    "SELECT COUNT(*) FROM decision_log WHERE metric_scope = 'primary'",
    "SELECT d.ticker, COUNT(*) FROM decision_log d JOIN broker_fills b ON b.ticker = d.ticker AND d.is_primary_metric GROUP BY d.ticker",
    "SELECT ticker, decision, final_score FROM decision_log ORDER BY decided_at DESC",
    "SELECT ticker, COUNT(*) FROM broker_fills GROUP BY ticker",
])
def test_scope_filtered_aggregates_and_row_reads_pass(sql):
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


# ── Layer 2: database role bound to the owner ───────────────────────────────
import asyncio
from types import SimpleNamespace

from src.agentic import sql_explorer


class _Conn:
    def __init__(self, bound):
        self.bound, self.closed, self.dsn = bound, False, None

    async def fetchval(self, sql):
        assert sql == "SELECT agent_scope.bound_owner()"
        return self.bound

    async def close(self):
        self.closed = True


def _context(owner=123):
    return SimpleNamespace(database_url="postgresql://app@db/quantia", owner_chat_id=owner)


def _patch_connect(monkeypatch, conn):
    async def connect(dsn, **kwargs):
        conn.dsn = dsn
        return conn
    monkeypatch.setattr(sql_explorer, "connect_read_only", connect)


def test_without_role_url_the_explorer_reports_app_only_scope(monkeypatch):
    monkeypatch.delenv("AGENT_SQL_DATABASE_URL", raising=False)
    conn = _Conn(None)
    _patch_connect(monkeypatch, conn)
    _, schema, scope = asyncio.run(sql_explorer._explorer_connection(_context()))
    assert (schema, scope) == ("public", "app_only")
    assert conn.dsn.startswith("postgresql://app@db/quantia")


def test_role_url_reads_agent_scope_views_when_bound_to_this_chat(monkeypatch):
    monkeypatch.setenv("AGENT_SQL_DATABASE_URL", "postgresql://quantia_agent_ro:x@db/quantia")
    conn = _Conn(123)
    _patch_connect(monkeypatch, conn)
    _, schema, scope = asyncio.run(sql_explorer._explorer_connection(_context(123)))
    assert (schema, scope) == ("agent_scope", "database_role")
    assert conn.dsn.startswith("postgresql://quantia_agent_ro")
    query, relations = validate_exploratory_sql("SELECT ticker FROM decision_log")
    wrapped = _scoped_query(query, relations, allow_legacy_null=False, max_rows=5, schema=schema)
    assert "FROM agent_scope.decision_log WHERE owner_chat_id = $1" in wrapped


def test_role_bound_to_another_owner_refuses_and_closes(monkeypatch):
    monkeypatch.setenv("AGENT_SQL_DATABASE_URL", "postgresql://quantia_agent_ro:x@db/quantia")
    conn = _Conn(999)
    _patch_connect(monkeypatch, conn)
    with pytest.raises(ToolValidationError, match="AGENT_DB_ROLE_OWNER_MISMATCH"):
        asyncio.run(sql_explorer._explorer_connection(_context(123)))
    assert conn.closed


def test_scoped_query_only_accepts_known_schemas():
    with pytest.raises(ValueError):
        _scoped_query("SELECT 1 FROM decision_log", ("decision_log",), allow_legacy_null=False,
                      max_rows=1, schema="pg_catalog")


def test_migration_binds_views_to_the_role_and_self_checks():
    from pathlib import Path

    sql = (Path(__file__).resolve().parents[1] / "migrations" / "20261129_agent_readonly_scope.sql").read_text(encoding="utf-8")
    for table in ("decision_log", "portfolio_snapshots", "broker_fills", "position_hold_observations"):
        assert f"CREATE OR REPLACE VIEW agent_scope.{table} WITH (security_barrier = true)" in sql
    assert "b.role_name = current_user" in sql            # owner comes from the role, not a session setting
    assert "current_setting" not in sql
    assert "AGENT_ROLE_CAN_READ_PUBLIC_DECISION_LOG" in sql and "AGENT_VIEW_LEAKS_OTHER_OWNERS" in sql
    assert sql.index("SET LOCAL ROLE quantia_agent_ro") < sql.index("COMMIT;")  # checks run before commit
    # SECURITY DEFINER switches current_user to the owner: bound_owner() would always be NULL.
    assert "SECURITY DEFINER" not in sql
    assert "agent_scope.my_binding TO quantia_agent_ro" in sql
