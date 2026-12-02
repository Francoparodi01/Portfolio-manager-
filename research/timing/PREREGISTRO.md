# Timing de entrada sobre SPY: pre-registro (01/12/2026, ~21:00 ART, antes de correr)

**Pregunta:** con el activo fijo (SPY), ¿alguna regla de entrada mejora el precio de compra frente a comprar apenas llega el capital? ¿Lo logra por la información que usa, y no solo por esperar?

## Diseño
- **Datos:** SPY diario ajustado por dividendos (yfinance, `period=max`).
  - No hay sesgo de supervivencia, así que se usa toda la historia disponible.
  - **Aportes:** uno cada 21 ruedas, desde la primera rueda ≥ 03/01/1994 hasta 126 ruedas antes del 30/11/2026 (≈ 390 aportes de 1 unidad cada uno).
- **Decisión y ejecución:** la regla mira el cierre del día d (d ≥ día de llegada) y compra al cierre de d+1.
  - **Espera máxima: 126 ruedas.** Si la condición no se da, compra forzada al cierre de llegada + 126.
  - Cada aporte se compra una sola vez y se mantiene hasta el final. Solo se prueba la entrada; la salida es igual para todas.
- **Costo:** una compra de 0,75% por aporte, igual en todas las reglas, así que se cancela. El efectivo en espera **no rinde** (convención de Quantia; es conservador contra esperar).
- **Métrica por aporte:** ventaja = precio de entrada inmediata / precio de entrada de la regla − 1. Equivale a la diferencia de patrimonio final por esa unidad, porque todas mantienen hasta el final.

## Reglas (parámetros fijos, sin optimizar)
| Regla | Cuándo compra |
|---|---|
| R0 inmediata | Decide el día de llegada y compra al cierre siguiente (referencia) |
| R1 corrección | Primer cierre que queda ≥ 3% debajo del máximo de cierre de las últimas 20 ruedas |
| R2 confirmación | Primer cierre por encima de la SMA200 |
| R3 demora al azar | Demora uniforme de 0 a 63 ruedas (control genérico, semilla 7) |
| Placebo de demoras de R1 y R2 | Mismas demoras que la regla, asignadas al azar entre aportes (descriptivo) |

Si la condición ya se cumple el día de llegada, R1 y R2 compran igual que R0.

## Criterios (para R1 y R2 por separado)
- **T1, económico:** ventaja media ≥ +0,5% por aporte en todo el período, y > 0 en las dos mitades (llegadas antes y después del 01/01/2010).
- **T2, información (Brock, Lakonishok y LeBaron 1992):** se generan 1.000 trayectorias alternativas de SPY reordenando bloques de 21 retornos diarios reales. Conservan la deriva, la volatilidad y la dependencia de hasta un mes, pero no las tendencias más largas. La regla pasa si su ventaja media supera a la de las trayectorias con p < 0,05.
- **Pasa** T1 y T2: la regla aporta valor de entrada, y el paso siguiente es un pre-registro de su uso en el BUY (papel).
- **Falla** cualquiera: esa regla no mejora la entrada en SPY.
- **Informativo:** el tramo 2017–2026 y el placebo de demoras.

**Por qué cambió T2 antes de correr:** el placebo de demoras era la versión original de T2. Se calibró con caminatas aleatorias y dio falsos positivos: los aportes comparten las mismas tendencias, así que no son independientes, y mezclar las demoras subestima la variabilidad. El test de trayectorias quedó calibrado: 0 de 24 falsos positivos en caminatas aleatorias, y detecta tendencias persistentes de ~1 año en 5 de 5 casos. El IC por bloques de aportes se descartó por el mismo motivo.

## Control de lookahead
Para una muestra de aportes, la regla se recalcula con los precios truncados al día anterior a la compra. Tiene que dar la misma fecha de compra; si no, no hay veredicto.

## Expectativa declarada antes de correr
- SPY sube la mayor parte del tiempo, así que esperar suele costar.
- **R1** probablemente quede cerca de 0 o negativa, y no le gane a su placebo.
- **R2** espera solo en tendencias bajistas. Puede ayudar en 2000–2003 y 2008 y perder en rebotes en V (2020). Resultado incierto.

## Resultado (01/12/2026, ~20:55 ART; commit `ea0354d`)
SPY 1993-01-29 → 2026-11-30: 389 aportes (03/01/1994 → 19/05/2026). Control de lookahead OK.

| Regla | Media | 1994–2009 | 2010–2026 | 2017–2026 | Espera media | p contra el nulo |
|---|---|---|---|---|---|---|
| R1 corrección | −0,55% | −0,59% | −0,51% | −1,05% | 27,5 ruedas | 0,691 |
| R2 confirmación | +0,20% | +1,27% | −0,83% | −0,91% | 12,1 ruedas | **0,028** |
| R3 al azar | −0,99% | −0,71% | −1,27% | −1,34% | 32,9 ruedas | — |

**Veredicto:** R1 ❌ (falla T1 y T2). R2 ❌ (falla T1: pasa T2, pero +0,20% < +0,5% y es negativa en 2010–2026).

**Lectura:** hay información de tendencia en SPY, pero toda la ventaja de R2 sale de dos mercados bajistas largos (2000–03 y 2008). Después de 2010 pierde.
