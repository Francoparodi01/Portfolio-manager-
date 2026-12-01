# Registro de hipótesis de compra

Cada hipótesis es un archivo en `hypotheses/` con su pre-registro en el docstring. Se congela con el commit que la trae, antes de correr. Se corre con `python scripts/bench.py <nombre>`. La metodología fija está en `core.py`; si la metodología cambia, todas las hipótesis se vuelven a correr.

**Corte de salida:** si dos o tres hipótesis bien probadas fallan, el BUY queda en SPY como referencia por defecto, hasta que una nueva demuestre una ventaja neta reproducible.

| # | Hipótesis | Tipo | Pre-registro | Estado | Resultado |
|---|---|---|---|---|---|
| 0 | `momentum_12_1` | retorno | v5 (01/12) | ❌ rechazada (01/12) | MOM 8,6% contra EW 11,8% y SPY 14,4%; C1, C2 y C2b fallan. Es el control del banco (el banco lo reproduce exacto). Sin costos (diagnóstico): 14,5% contra EW 12,1% y SPY 14,4%; rota 6,9× por año, ≈ 6 pp de costo. |
| 1 | `lowvol_252` | riesgo | `e708340` | ❌ rechazada (01/12, `9cc9081`) | Sharpe 0,62 contra EW 0,70 y SPY 0,83; CAGR 8,6%; caída −36,7% contra −39,0% de EW. C1, C2 y C2b fallan, también con 1%. Rota 1,4× por año: los costos no explican el fallo. |
| 2 | `high_52w` | retorno | — | sin pre-registrar | — |
| 3 | timing de entrada sobre una misma selección | — | — | sin diseñar | — |
| ∥ | SELL prospectivo | — | — | acumulando casos | — |

## Lecciones acumuladas (01/12/2026)
- **Vara estructural:** en 2017–2026, SPY (ponderado por capitalización) le ganó al igual peso del mismo índice por unos 2,6 pp anuales. Una cartera a igual peso elegida dentro del S&P arranca con esa desventaja contra SPY.
- **Costo de rotar:** cada vez que la cartera se renueva entera en un año, cuesta ≈ 1,5 pp con 0,75% por lado.
- **Antes de correr la próxima hipótesis, calcular la prima bruta mínima que necesitaría:** ≈ rotación por año × 1,5 pp + 2,6 pp. Si la literatura no respalda una prima de ese tamaño para la señal, no vale la corrida.
- **Corte:** fallaron las hipótesis 0 y 1. El BUY queda en SPY como referencia por defecto hasta que una hipótesis nueva demuestre una ventaja neta reproducible.
