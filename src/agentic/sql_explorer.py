from __future__ import annotations

import hashlib
import json
import os
import re
import time
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from .contracts import ToolObservation, ToolSpec, ToolValidationError
from .read_only import connect_read_only
from .tools import ToolContext, ToolRegistry, read_only_dsn


_ALLOWED_TABLES = {
    "decision_log",
    "portfolio_snapshots",
    "broker_fills",
    "position_hold_observations",
}
_FORBIDDEN = re.compile(
    r"\b(insert|update|delete|merge|copy|alter|drop|create|truncate|grant|revoke|call|do|execute|prepare|deallocate|vacuum|analyze|refresh|reindex|cluster|listen|notify|lock|begin|commit|rollback|savepoint|release|set|reset|show|union|intersect|except)\b",
    re.IGNORECASE,
)
_DANGEROUS_FUNCTIONS = re.compile(
    r"\b(pg_sleep|set_config|current_setting|nextval|setval|dblink|lo_import|lo_export|pg_read_file|pg_ls_dir|pg_stat_file)\s*\(",
    re.IGNORECASE,
)


def _json_safe(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    if isinstance(value, dict):
        return {str(key): _json_safe(item) for key, item in value.items()}
    return str(value)


def validate_exploratory_sql(sql: str) -> tuple[str, tuple[str, ...]]:
    query = " ".join(str(sql or "").strip().split())
    if not query:
        raise ToolValidationError("sql cannot be empty")
    if len(query) > 8000:
        raise ToolValidationError("sql exceeds 8000 characters")
    if ";" in query or "--" in query or "/*" in query or "*/" in query:
        raise ToolValidationError("comments and statement separators are not allowed")
    if not re.match(r"^select\b", query, re.IGNORECASE):
        raise ToolValidationError("only a single SELECT statement is allowed")
    if len(re.findall(r"\bselect\b", query, re.IGNORECASE)) != 1:
        raise ToolValidationError("nested SELECTs are not allowed in the generic explorer")
    if _FORBIDDEN.search(query):
        raise ToolValidationError("sql contains a forbidden statement/operator")
    if _DANGEROUS_FUNCTIONS.search(query):
        raise ToolValidationError("sql contains a forbidden database function")

    # The regexes above are a cheap first filter. The decision is taken on the real
    # PostgreSQL parse tree: a regex missed quoted/qualified names, so
    # 'JOIN "public"."broker_fills"' skipped the owner-scoped CTE (P1, 29/11/2026).
    relations = _validate_parse_tree(query)
    return query, relations


# Functions the explorer may call (unqualified or pg_catalog.*). Anything else is rejected.
_ALLOWED_FUNCTIONS = frozenset({
    # aggregates
    "count", "sum", "avg", "min", "max", "stddev", "stddev_samp", "stddev_pop", "variance",
    "var_samp", "var_pop", "corr", "covar_samp", "covar_pop", "regr_slope", "regr_intercept",
    "regr_r2", "percentile_cont", "percentile_disc", "mode", "string_agg", "array_agg",
    "bool_and", "bool_or", "every",
    # window
    "row_number", "rank", "dense_rank", "percent_rank", "cume_dist", "ntile", "lag", "lead",
    "first_value", "last_value",
    # scalar
    "abs", "round", "trunc", "floor", "ceil", "ceiling", "sign", "sqrt", "power", "exp", "ln",
    "log", "width_bucket", "lower", "upper", "length", "substr", "substring", "left", "right",
    "trim", "btrim", "ltrim", "rtrim", "concat", "replace", "split_part", "position", "to_char",
    "to_date", "to_timestamp", "date_trunc", "date_part", "extract", "age", "now", "timezone",
    "make_date", "jsonb_extract_path_text", "json_extract_path_text", "jsonb_typeof",
    "jsonb_array_length",
})
# Node types that could read outside the scoped relations or change state.
_FORBIDDEN_NODES = (
    "RangeSubselect", "RangeFunction", "RangeTableFunc", "RangeTableSample", "SubLink",
    "CommonTableExpr", "WithClause", "IntoClause", "LockingClause", "ParamRef",
)


def _walk(node):
    from pglast import ast

    if isinstance(node, ast.Node):
        yield node
        for name in node.__slots__:
            yield from _walk(getattr(node, name))
    elif isinstance(node, (list, tuple)):
        for item in node:
            yield from _walk(item)


def _validate_parse_tree(query: str) -> tuple[str, ...]:
    try:
        from pglast import ast, parse_sql
        from pglast.parser import ParseError
    except ImportError as exc:  # fail closed: never run unparsed SQL
        raise ToolValidationError("sql parser unavailable (pglast)") from exc
    try:
        statements = parse_sql(query)
    except ParseError as exc:
        raise ToolValidationError(f"sql does not parse: {exc}") from exc
    if len(statements) != 1 or not isinstance(statements[0].stmt, ast.SelectStmt):
        raise ToolValidationError("only a single SELECT statement is allowed")
    select = statements[0].stmt
    if select.larg is not None or select.rarg is not None or select.valuesLists:
        raise ToolValidationError("set operations and VALUES are not allowed")
    if select.fromClause and len(select.fromClause) > 1:
        raise ToolValidationError("comma-style FROM lists are not allowed; use explicit JOIN")
    relations: list[str] = []
    for node in _walk(select):
        kind = type(node).__name__
        if kind in _FORBIDDEN_NODES:
            raise ToolValidationError(f"sql construct not allowed: {kind}")
        if isinstance(node, ast.RangeVar):
            if node.schemaname is not None or node.catalogname is not None:
                raise ToolValidationError("schema-qualified relations are not allowed")
            if node.relname not in _ALLOWED_TABLES:
                raise ToolValidationError(f"relation not allowed: {node.relname}")
            relations.append(node.relname)
        elif isinstance(node, ast.FuncCall):
            parts = [getattr(part, "sval", None) for part in node.funcname]
            name = parts[-1]
            schema = parts[:-1]
            if schema not in ([], ["pg_catalog"]) or name not in _ALLOWED_FUNCTIONS:
                raise ToolValidationError(f"function not allowed: {'.'.join(str(p) for p in parts)}")
    if not relations:
        raise ToolValidationError("sql must read at least one allowlisted relation")
    relations = tuple(dict.fromkeys(relations))
    _require_metric_scope(select, relations)
    return relations


_AGGREGATES = frozenset({
    "count", "sum", "avg", "min", "max", "stddev", "stddev_samp", "stddev_pop", "variance",
    "var_samp", "var_pop", "corr", "covar_samp", "covar_pop", "regr_slope", "regr_intercept",
    "regr_r2", "percentile_cont", "percentile_disc", "mode", "string_agg", "array_agg",
    "bool_and", "bool_or", "every",
})
# Relations whose rows mix the primary plan with audit copies (planner_audit, blocked_audit,
# debug). An aggregate over them without separating the scope counts audits as decisions:
# "SELL por mes" gave 137 for November 2026 when the primary decisions were 19.
_SCOPED_DECISION_RELATIONS = {
    "decision_log": ("metric_scope", "is_primary_metric"),
    "position_hold_observations": ("metric_scope",),
}


def _require_metric_scope(select, relations: tuple[str, ...]) -> None:
    from pglast import ast

    scoped = [r for r in relations if r in _SCOPED_DECISION_RELATIONS]
    if not scoped:
        return
    aggregated = bool(select.groupClause) or any(
        isinstance(node, ast.FuncCall) and getattr(node.funcname[-1], "sval", None) in _AGGREGATES
        for node in _walk(select.targetList)
    )
    if not aggregated:
        return
    filters = [select.whereClause, select.groupClause, select.havingClause]
    filters += [node.quals for node in _walk(select.fromClause) if isinstance(node, ast.JoinExpr)]
    columns = {
        getattr(field, "sval", None)
        for node in _walk(filters) if isinstance(node, ast.ColumnRef)
        for field in node.fields
    }
    allowed = {name for relation in scoped for name in _SCOPED_DECISION_RELATIONS[relation]}
    if columns & allowed:
        return
    hint = ("filtrá is_primary_metric = true (o metric_scope = 'primary') o agrupá por metric_scope"
            if "decision_log" in scoped else "filtrá o agrupá por metric_scope")
    raise ToolValidationError(
        f"{', '.join(scoped)} mezcla el plan primario con copias de auditoría "
        f"(metric_scope: primary, planner_audit, blocked_audit, debug). Para contar o agregar: {hint}."
    )


AGENT_SQL_URL_ENV = "AGENT_SQL_DATABASE_URL"
AGENT_SCHEMA = "agent_scope"


def _scoped_query(query: str, relations: tuple[str, ...], *, allow_legacy_null: bool, max_rows: int,
                  schema: str = "public") -> str:
    owner_predicate = "owner_chat_id = $1"
    if allow_legacy_null:
        owner_predicate = "(owner_chat_id = $1 OR owner_chat_id IS NULL)"
    if schema not in ("public", AGENT_SCHEMA):
        raise ValueError(f"unexpected schema {schema}")
    ctes = [
        f"{table} AS (SELECT * FROM {schema}.{table} WHERE {owner_predicate})"
        for table in relations
    ]
    return f"WITH {', '.join(ctes)} SELECT * FROM ({query}) AS agent_query LIMIT {int(max_rows)}"


async def _explorer_connection(context: ToolContext):
    """Connection for the explorer and the schema its relations live in.

    Layer 2 (29/11/2026): with AGENT_SQL_DATABASE_URL the explorer connects as the
    quantia_agent_ro role, which can only read agent_scope views filtered by the owner
    bound to the role; the app refuses to answer for a chat the role is not bound to.
    Without it, only layer 1 (parse tree + owner CTE) protects the query.
    """
    role_url = os.environ.get(AGENT_SQL_URL_ENV, "").strip()
    if not role_url:
        conn = await connect_read_only(read_only_dsn(context.database_url), command_timeout=30)
        return conn, "public", "app_only"
    conn = await connect_read_only(read_only_dsn(role_url), command_timeout=30)
    try:
        bound = await conn.fetchval(f"SELECT {AGENT_SCHEMA}.bound_owner()")
    except BaseException:
        await conn.close()
        raise
    if bound is None or int(bound) != int(context.owner_chat_id or 0):
        await conn.close()
        raise ToolValidationError("AGENT_DB_ROLE_OWNER_MISMATCH: the agent role is not bound to this chat")
    return conn, AGENT_SCHEMA, "database_role"


async def _inspect_catalog(context: ToolContext) -> dict[str, Any]:
    conn, schema, db_scope = await _explorer_connection(context)
    try:
        rows = await conn.fetch(
            """
            SELECT table_name, column_name, data_type, ordinal_position
            FROM information_schema.columns
            WHERE table_schema=$2 AND table_name = ANY($1::text[])
            ORDER BY table_name, ordinal_position
            """,
            sorted(_ALLOWED_TABLES),
            schema,
        )
    finally:
        await conn.close()
    tables: dict[str, list[dict[str, Any]]] = {name: [] for name in sorted(_ALLOWED_TABLES)}
    for row in rows:
        tables[str(row["table_name"])].append(
            {"name": str(row["column_name"]), "type": str(row["data_type"])}
        )
    return {
        "schema_version": "quantia-agent-data-catalog-v1",
        "owner_scoped": True,
        "db_scope": db_scope,
        "relations": {
            name: {"available": bool(columns), "columns": columns}
            for name, columns in tables.items()
        },
        "notes": [
            "final_score is not return or PnL",
            "outcome_* fields are directional outcomes under outcome_basis",
            "Decision Lab owns canonical PLAN vs HOLD / DVA semantics",
            "Historical Edge owns canonical independent episode methodology",
        ],
    }


def register_sql_explorer_tools(registry: ToolRegistry, context: ToolContext) -> ToolRegistry:
    async def inspect_handler(arguments: dict[str, Any]) -> ToolObservation:
        started = time.monotonic()
        try:
            payload = await _inspect_catalog(context)
            content = json.dumps(payload, ensure_ascii=False, allow_nan=False)
            return ToolObservation(
                tool_name="inspect_quantia_schema",
                arguments={},
                ok=True,
                content=content[: context.output_limit_chars],
                elapsed_ms=int((time.monotonic() - started) * 1000),
                content_sha256=hashlib.sha256(content.encode()).hexdigest(),
            )
        except Exception as exc:
            return ToolObservation(
                tool_name="inspect_quantia_schema", arguments={}, ok=False, content="",
                elapsed_ms=int((time.monotonic() - started) * 1000),
                error=f"{type(exc).__name__}: {exc}",
            )

    async def query_handler(arguments: dict[str, Any]) -> ToolObservation:
        started = time.monotonic()
        query = str(arguments.get("sql") or "")
        max_rows = max(1, min(200, int(arguments.get("max_rows", 100))))
        purpose = str(arguments.get("purpose") or "exploratory analysis")[:500]
        normalized = ""
        relations: tuple[str, ...] = ()
        try:
            normalized, relations = validate_exploratory_sql(query)
            conn, schema, db_scope = await _explorer_connection(context)
            wrapped = _scoped_query(
                normalized,
                relations,
                allow_legacy_null=bool(context.legacy_single_owner),
                max_rows=max_rows,
                schema=schema,
            )
            try:
                rows = await conn.fetch(wrapped, int(context.owner_chat_id or 0))
            finally:
                await conn.close()
            records = [_json_safe(dict(row)) for row in rows]
            payload = {
                "schema_version": "quantia-sql-explorer-v1",
                "status": "observed",
                "purpose": purpose,
                "owner_scoped": True,
                "db_scope": db_scope,
                "legacy_null_included": bool(context.legacy_single_owner),
                "relations": list(relations),
                "row_count": len(records),
                "max_rows": max_rows,
                "query_sha256": hashlib.sha256(normalized.encode()).hexdigest(),
                "rows": records,
                "limitations": [
                    "exploratory SQL does not redefine canonical PnL, DVA or Historical Edge episode semantics",
                    "result set is bounded by the runtime",
                ],
            }
            content = json.dumps(payload, ensure_ascii=False, allow_nan=False)
            if len(content) > context.output_limit_chars:
                payload["rows"] = records[: max(1, len(records) // 2)]
                payload["truncated"] = True
                content = json.dumps(payload, ensure_ascii=False, allow_nan=False)
                content = content[: context.output_limit_chars]
            return ToolObservation(
                tool_name="query_quantia_sql",
                arguments={"sql": normalized, "purpose": purpose, "max_rows": max_rows},
                ok=True,
                content=content,
                elapsed_ms=int((time.monotonic() - started) * 1000),
                content_sha256=hashlib.sha256(content.encode()).hexdigest(),
            )
        except Exception as exc:
            return ToolObservation(
                tool_name="query_quantia_sql",
                arguments={"sql": normalized or query[:8000], "purpose": purpose, "max_rows": max_rows},
                ok=False,
                content="",
                elapsed_ms=int((time.monotonic() - started) * 1000),
                error=f"{type(exc).__name__}: {exc}",
            )

    registry.register(
        ToolSpec(
            name="inspect_quantia_schema",
            description="Inspect the live columns/types of the small allowlisted Quantia analytical data surface. Use when exact column availability is uncertain. Read-only and does not expose other relations.",
            input_schema={"type": "object", "properties": {}, "additionalProperties": False},
            read_only=True,
            timeout_seconds=30,
            capability="READ",
        ),
        inspect_handler,
    )
    registry.register(
        ToolSpec(
            name="query_quantia_sql",
            description=(
                "Run one exploratory owner-scoped SELECT over allowlisted Quantia relations. Use for open-ended grouping, filtering, joins and pattern exploration not already defined by a canonical metric. "
                "Do not use it to reinvent canonical account PnL, Decision Lab DVA or Historical Edge independent-episode metrics. No nested SELECT/CTE/UNION; use explicit JOINs."
            ),
            input_schema={
                "type": "object",
                "properties": {
                    "sql": {"type": "string", "maxLength": 8000},
                    "purpose": {"type": "string", "maxLength": 500, "default": "exploratory analysis"},
                    "max_rows": {"type": "integer", "minimum": 1, "maximum": 200, "default": 100},
                },
                "required": ["sql"],
                "additionalProperties": False,
            },
            read_only=True,
            timeout_seconds=30,
            capability="READ",
        ),
        query_handler,
    )
    return registry


__all__ = ["register_sql_explorer_tools", "validate_exploratory_sql"]
