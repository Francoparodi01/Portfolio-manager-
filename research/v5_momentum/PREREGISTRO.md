# v5: ¿el momentum reemplaza al BUY? Pre-registro P0–P2

**Se congela con el commit que trae este archivo a la rama `research/v5-momentum-lean`, antes de correr P1.**
Desde ese commit no se cambian reglas, universos, criterios ni ventanas. Copia en el proyecto:
`claude/v5-momentum-preregistro-2026-12-01.md`.

## Preguntas
- **P0:** ¿calculamos bien?
- **P1:** ¿la ventaja existe sin sesgo de supervivencia?
- **P2:** ¿vale el riesgo?

## Regla A, leída del código (`src/analysis/momentum_shadow.py`, `momentum-a-v1`)
- **Puntaje:** `close[t−21] / close[t−252] − 1`, en posiciones del calendario de SPY y sobre el cierre sin ffill. Exige cierre en t, t−21 y t−252.
- **Lista:** si hay al menos 20 papeles con puntaje, se toma el top `ceil(10% · n)`, con un mínimo de 5, en orden descendente. Desempate (en `engine.py`) por clave.
- **Exclusiones:** apalancados, inversos, volatilidad, SPY y QQQ (`NOT_LONGS`).
- **Calendario:** señal en la primera rueda de la ventana y después cada 21 ruedas desde la última señal con lista. Si no hay lista, reintenta al día siguiente.
- **Ejecución al cierre de t+1**, en este orden:
  1. Venta total de los que salen.
  2. Recorte de los que siguen con exceso.
  3. Compras limitadas por el efectivo.
- **Banda de 25%:** un papel que sigue en la lista no se toca si `|objetivo − actual| / objetivo ≤ 0,25`.
- **Costo:** 0,75% por lado sobre el notional operado. El efectivo no rinde. Sin stops ni filtros.

## P0: reconciliación
1. **Paridad lógica (ya hecha):** `engine.py` replica `momentum_shadow.simulate` al 100% en paneles sintéticos (`tests/test_v5_engine_parity.py`). La prueba de punta a punta con un stub de LEAN dio el mismo NAV (error relativo 4e−16) y los mismos 124 rebalanceos.
2. **Paridad de datos:** el radar fijo corre en Quantia (yfinance) y en LEAN.
   - **Pasa si:** la mediana del Jaccard por rebalanceo es ≥ 0,90 y las fechas de señal coinciden.
   - **Si no pasa:** se diagnostica la primera divergencia en este orden: calendario → universo → precios → lookback → ranking → selección → pesos → órdenes → fills → costos → caja → NAV. Nunca se ajusta la estrategia para que coincida.

## P1: supervivencia
- **Período:** 03/01/2017 → 30/11/2026, en una sola curva continua.
  - Subperíodos: 2017–2021 y 2022–2026, como tramos de esa curva. La base de cada tramo es el cierre anterior a su inicio.
- **Universos:** mismo código y misma corrida para todas las carteras.
  - A = radar congelado (control con sesgo).
  - **B = S&P 500 histórico, de fja05680 congelado (commit `a2430f2`, último cambio 18/08/2026; las altas y bajas posteriores no están).**
  - C = integrantes de fja al 18/08/2026, proyectados hacia atrás.
  - B' = holdings históricos de SPY en QuantConnect (solo sensibilidad).
- **Identidad de los papeles:** la membresía se compara con el ticker vigente en cada fecha (`symbol.value` de LEAN). En A y C, los tickers actuales se resuelven con el mapa de hoy (META trae la historia de FB).
- **Benchmark de C1:** EW = igual peso de todo el universo elegible del día (miembros con cierre en t), con el mismo calendario, banda y costos.
- **Deslistadas:**
  - Caso base: liquidación al último precio, con costo (ciclo de vida de LEAN).
  - Estrés: −30% y −100% sobre toda posición que llegue a `Delisted`, declarado como castigo.

## P2: riesgo
- Candidata: MOM al 100%.
- **Única alternativa:** MIX = 50% SPY + 0,5/k en cada nombre de la lista, con las mismas fechas y los mismos costos. SPY vuelve exacto a 50% en cada rebalanceo (sin banda); los nombres usan la banda de 25% (enmienda 1).
- **SPY de referencia:** comprado y mantenido, sin costo (conservador contra MOM).
- **Sharpe:** √252 · media / desvío (ddof=1) de los retornos diarios simples, con tasa libre de riesgo 0%.
- **Calmar:** CAGR / |caída máxima| sobre el NAV diario.
- **CAGR:** (final / base)^(252/n) − 1.

## Criterios (universo B, 0,75% por lado, deslistadas BASE)
| | Criterio |
|---|---|
| C1 | CAGR MOM − CAGR EW ≥ 2,00 pp en el período completo, y > 0 en cada subperíodo |
| C2 | Sharpe y Calmar de MOM ≥ los de SPY |
| C2b | Si falla C2, Sharpe y Calmar de MIX **>** los de SPY |
| C3 | C1 y (C2 o C2b) se sostienen con 1% por lado, y con estrés de −30% y de −100% |

- **Capa inferencial (obligatoria, no bloquea):** bootstrap circular por bloques de 63 ruedas, 10.000 repeticiones, semilla 7.
  - Mide: exceso de CAGR MOM−EW, Sharpe y Calmar de MOM−SPY y de MIX−SPY.
  - Si el IC del exceso incluye 0, se escribe "pasa el umbral económico, evidencia estadística débil".

## Decisión
- **Falla P0:** se corrige la implementación y no se juzga v5.
- **Falla C1:** se rechaza v5.
- **Pasa C1, fallan C2 y C2b:** el BUY por defecto pasa a ser indexación (SPY).
- **Pasan C1, (C2 o C2b) y C3:** v5 va a papel prospectivo, no a capital.
- **BUY = SPY no hereda el SELL actual.** Qué hace un SELL sobre un núcleo de SPY se define y pre-registra aparte.

## Lecturas secundarias (no deciden)
- C − B = sesgo de usar supervivientes.
- A − C = efecto del radar (mezcla varias cosas).
- B' contra B = sensibilidad a la fuente de la membresía.

## Enmienda 1 (01/12/2026, ~19:30 ART, antes de correr cualquier cosa en QuantConnect)
Sale de la revisión externa de la rama. No cambia la hipótesis, la regla de selección ni los umbrales de C1 y C2.

1. **Precios viejos:** LEAN corre en modo estricto (`strict_prices=1`): nada se opera a un precio que no sea el cierre del día.
   - Si una clave no tiene cierre en t+1, no se compra ni se recorta, y el efectivo queda.
   - Si sale de la lista, se vende con su próximo cierre.
   - `deferred` cuenta cuántas veces pasó.
   - `strict_prices=0` reproduce Quantia y sirve solo para diagnosticar P0. *La cartera en papel de Quantia tiene el mismo comportamiento; no se toca (producción congelada).*
2. **MIX:** SPY vuelve exacto a 50% en cada rebalanceo (antes la banda de 25% le permitía quedar en ~58–62%).
3. **C3 sin cambio de variante:** la variante candidata sale de la corrida principal (MOM si pasa C2; si no, MIX si pasa C2b). Esa misma variante tiene que pasar C1 y su criterio de riesgo en las tres corridas de C3.
4. **Compuertas obligatorias antes del veredicto (`v5_decide.py`):**
   - P0 de datos pasado (Jaccard mediana ≥ 0,90 y mismas fechas).
   - `hist_lag = 0`.
   - Cobertura de la membresía fja en LEAN con mediana ≥ 98% y mínima ≥ 95%, en la principal y en las de C3.
5. **Identidad de las corridas:** universo + costo + deslistadas + inicio + fin. Solo deciden las de ventana completa; el smoke no puede pisar a la principal.
6. **P0 tiene dos partes:**
   - (a) paridad Quantia–LEAN.
   - (b) reconciliación original: diagnóstico +188% contra historia +162% con el mismo costo, en `scripts/v5_reconcile_diag.py`, con puentes de a una diferencia (mirar el futuro, modelo de costos, NAV diario, banda).
   - (b) no se da por cerrada por pasar (a).

**Deslistadas, sin cambios:** se mantiene lo acordado en el último protocolo. LEAN no informa el motivo del deslistamiento (desempeño o adquisición), así que aplicar −30% solo a los deslistamientos por desempeño no es reproducible. El caso base es el ciclo de vida real (venta al último precio). El estrés de −30% y −100% castiga todas las deslistadas, también las adquisiciones, así que es más exigente que lo propuesto originalmente, no menos.

## Enmienda 2 (01/12/2026, ~20:00 ART, antes de correr): ejecución local, sin QuantConnect
Franco decidió no usar QuantConnect ni ninguna cuenta externa. P1 y P2 corren en local con `scripts/v5_local.py`: el mismo motor (modo estricto), las mismas métricas y los mismos criterios C1/C2/C2b.

- **Precios:** yfinance (`auto_adjust`), calendario de SPY.
- **Membresía:** fja congelada (`sp500_pit.py`).
- **Tickers:** el ticker de cada fecha se mapea al actual de yfinance con una tabla fija de renombres (`RENAMES`, por ejemplo FB→META y BRK.B→BRK-B).
- **Límite conocido:** yfinance no tiene precios de las deslistadas (casi todas adquiridas). Faltan de MOM y de EW por igual, así que la corrección es **parcial**.
- **Tickers reutilizados:** una serie con un hueco interno de más de 60 ruedas se excluye y se lista.
- **Nueva compuerta de cobertura** (reemplaza la de 98% y 95%): la fracción de integrantes de fja con precio en cada señal tiene que dar mediana ≥ 85% y mínima ≥ 75%. Si no, no hay veredicto.
- **C3:** solo costo de 1% por lado, con la misma variante. No hay estrés de deslistamiento porque no hay eventos de deslistamiento en yfinance.
- **P0 (a), paridad entre proveedores:** no aplica, porque el motor y la fuente son los mismos. P0 (b), la reconciliación de +188% contra +162%, sigue siendo informativa (`v5_reconcile_diag.py`, necesita `radar.py`).
- **Ancla externa sin sesgo:** carteras de Ken French por tamaño y momentum (CRSP, diarias, ponderadas por capitalización), de 2017 al último dato. No decide: sirve para leer el resultado local. Si el exceso local de MOM es mucho mayor que el de Big–High contra el mercado, se refuerza la sospecha de sesgo residual.
- **Universos:**
  - SP500_PIT, 0,75%: principal.
  - SP500_CURRENT, 0,75%.
  - SP500_PIT, 1%: C3.
  - RADAR, 0,75%: solo si existe `radar.py`.
