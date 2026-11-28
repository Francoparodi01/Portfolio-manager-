"""Fondo Sombra USD: cartera FICTICIA con reglas deterministas.

Nada de este paquete envía órdenes reales ni toca Cocos, el planner productivo,
scoring, optimizer o decision_log. Todo vive en un ledger SQLite append-only.
"""

ENGINE_VERSION = "fund-shadow-engine-v1"
RULES_VERSION = "fund-shadow-rules-v1"
PLAN_SCHEMA_VERSION = "fund-shadow-plan-v1"
