# Registro de hipótesis de compra

Cada hipótesis es un archivo en `hypotheses/` con su pre-registro en el docstring. Se congela con el commit que la trae, antes de correr. Se corre con `python scripts/bench.py <nombre>`. La metodología fija está en `core.py`; si la metodología cambia, todas las hipótesis se vuelven a correr.

**Corte de salida:** si dos o tres hipótesis bien probadas fallan, el BUY queda en SPY como referencia por defecto, hasta que una nueva demuestre una ventaja neta reproducible.

| # | Hipótesis | Tipo | Pre-registro | Estado | Resultado |
|---|---|---|---|---|---|
| 0 | `momentum_12_1` | retorno | v5 (01/12) | ❌ rechazada (01/12) | MOM 8,6% contra EW 11,8% y SPY 14,4%; C1, C2 y C2b fallan. Es el control del banco. |
| 1 | `lowvol_252` | riesgo | commit de este archivo | pendiente | — |
| 2 | `high_52w` | retorno | — | sin pre-registrar | — |
| 3 | timing de entrada sobre una misma selección | — | — | sin diseñar | — |
| ∥ | SELL prospectivo | — | — | acumulando casos | — |
