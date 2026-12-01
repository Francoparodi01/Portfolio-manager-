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
- **Única alternativa:** MIX = 50% SPY + 0,5/k en cada nombre de la lista, con las mismas fechas, la misma banda y los mismos costos.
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
