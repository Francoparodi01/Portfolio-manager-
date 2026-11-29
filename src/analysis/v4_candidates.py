"""Candidatos del lote v4, preregistrados el 29/11/2026.

Definiciones: claude/v4-candidatos-preregistro-2026-11-29.md (proyecto Quantia).
Solo para el A/B: todos apagados por defecto, así que con este módulo el motor decide
igual que con el freeze v3. El replay del backtest los prende desde spec['v4_candidates'].
El 11/12 los ganadores quedan fijos en el código y este módulo se borra.
"""
from __future__ import annotations

import os
from typing import Iterable

CANDIDATES = (
    "cash_as_asset",               # 2: cash como activo de retorno 0 en Black-Litterman
    "optimizer_follows_planner",   # 3: sin subir el peso de lo que el planner no compra
    "no_common_layers",            # 4: macro y drawdown del portfolio fuera del score por ticker
    "concentration_on_invested",   # 5: concentración medida sobre lo invertido
)
ENV_PREFIX = "QUANTIA_V4_"


def env_name(name: str) -> str:
    if name not in CANDIDATES:
        raise ValueError(f"UNKNOWN_V4_CANDIDATE:{name}")
    return ENV_PREFIX + name.upper()


def enabled(name: str) -> bool:
    return os.environ.get(env_name(name)) == "1"


def validate(names: Iterable[str] | None) -> list[str]:
    result = list(dict.fromkeys(str(n) for n in (names or [])))
    for name in result:
        env_name(name)
    return result


def activate(names: Iterable[str] | None) -> list[str]:
    """Prende los candidatos pedidos en el proceso actual (replay del backtest)."""
    result = validate(names)
    for name in result:
        os.environ[env_name(name)] = "1"
    return result
