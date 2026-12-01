"""Momentum 12-1 (regla A, `momentum-a-v1`). Control del banco: tiene que reproducir v5_local.

Estado: RECHAZADA el 01/12/2026 (v5, enmienda 2). Se mantiene como regresión del banco:
SP500_PIT con 0,75% por lado debe dar el mismo resultado que `scripts/v5_local.py` (MOM 8,6% anual).
Con `--costo 0 --diagnostico` mide la prima bruta (solo informativo, no decide).
"""
import pandas as pd

NAME = "momentum_12_1"
VERSION = "momentum-a-v1"
KIND = "retorno"
HOLD = 21
TOP = 0.10
ASCENDING = False
LOOKBACK, SKIP = 252, 21


def score(close: pd.DataFrame) -> pd.DataFrame:
    """Retorno de t−252 a t−21 en posiciones del calendario de SPY, sin ffill; exige cierre en t."""
    return (close.shift(SKIP) / close.shift(LOOKBACK) - 1).where(close.notna())
