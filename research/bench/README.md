# Banco de pruebas estándar (compras)

Corre en local, sin cuentas ni la DB, con precios de yfinance (caché compartida con v5) y la membresía histórica del S&P 500.

```
python -m pytest tests/test_bench.py -q
python scripts/bench.py momentum_12_1                        # control: tiene que repetir v5 (STRAT 8,6%)
python scripts/bench.py momentum_12_1 --costo 0 --diagnostico  # prima bruta del momentum (no decide)
python scripts/bench.py lowvol_252                           # P1: veredicto pre-registrado
```

**Agregar una hipótesis**
1. Crear `hypotheses/<nombre>.py` con `NAME`, `VERSION`, `KIND` (retorno o riesgo), `HOLD`, `TOP`, `ASCENDING` y `score(close) -> DataFrame`.
2. Escribir el pre-registro en el docstring.
3. Hacer el commit **antes** de correr.

El banco ejecuta solo el control de lookahead (si falla, no corre), la cobertura, el bootstrap y los criterios.

**Qué queda fijo:** universo, costos (0,75% y 1% por lado), motor estricto, ejecución al cierre de t+1, banda de 25%, carteras de control (EW, MIX y SPY), ventana y subperíodos. Detalle en `core.py`.

**Limitación:** a yfinance le faltan las deslistadas (cobertura mediana ≈ 92%). Es una corrección parcial del sesgo de supervivencia.
