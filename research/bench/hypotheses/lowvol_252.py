"""Baja volatilidad (P1). Pre-registro: queda fijado con el commit que trae este archivo, antes de correr.

Hipótesis: dentro del S&P 500, las acciones de menor volatilidad de los últimos 12 meses rinden mejor
ajustado por riesgo que el igual peso del índice, después de costos (anomalía de baja volatilidad,
Ang et al. 2006; Baker, Bradley y Wurgler 2011). La promesa no es rendir más, sino caer menos.

Regla (fija):
- Puntaje: desvío estándar de los retornos diarios simples de las últimas 252 ruedas (calendario de SPY,
  sin ffill), con al menos 240 retornos válidos y cierre en t. Se compran los MÁS BAJOS.
- Lista: el 20% de menor volatilidad del universo elegible (≈ 95 papeles, como SPLV), mínimo 5.
- Igual peso, rebalanceo cada 63 ruedas (trimestral: poca rotación), banda de 25%, cierre t+1.
- Universo, costos, motor y carteras de control: los del banco (core.py).

Tipo "riesgo":
- C1 = Sharpe STRAT − Sharpe EW ≥ 0,10 en 2017–2026 y > 0 en 2017–21 y en 2022–26.
- C2 = Sharpe y Calmar de STRAT ≥ los de SPY; C2b = Sharpe y Calmar de MIX > los de SPY.
- C3 = la misma variante sostiene C1 y su criterio de riesgo con 1% por lado.

Expectativa declarada antes de correr: 2017–2026 fue una década de liderazgo tecnológico (alta beta), así que
es probable que pase C1 por caída y falle C2 contra SPY. Si pasa C1 y falla C2, sirve como dato para la capa
de riesgo, no como BUY.
"""
import pandas as pd

NAME = "lowvol_252"
VERSION = "lowvol-v1"
KIND = "riesgo"
HOLD = 63
TOP = 0.20
ASCENDING = True
WINDOW, MIN_OBS = 252, 240


def score(close: pd.DataFrame) -> pd.DataFrame:
    r = close / close.shift(1) - 1
    vol = r.rolling(WINDOW, min_periods=MIN_OBS).std()
    return vol.where(close.notna())
