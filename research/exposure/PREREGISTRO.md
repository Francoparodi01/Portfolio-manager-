# Gestión de exposición sobre SPY: pre-registro (01/12/2026, ~21:15 ART, antes de correr)

**Pregunta:** ¿una señal de riesgo que sube o baja la exposición a SPY mejora la relación rendimiento/riesgo frente a mantener una exposición constante, con la misma exposición media y después de costos?

## Carteras
- **FULL:** 100% SPY permanente. Informativa: muestra cuánto rendimiento cuesta reducir riesgo.
- **DYN:** exposición según la señal. Se evalúa cada 21 ruedas al cierre t y se opera al cierre t+1.
- **CONST:** exposición fija igual a la exposición media que tuvo DYN en esa misma ventana. Se rebalancea cada 21 ruedas a ese peso.

**Mecánica común:**
- Costo de 0,75% por lado sobre el notional operado; sensibilidad con 1%.
- El efectivo no rinde (convención de Quantia). Afecta igual a DYN y a CONST porque tienen la misma exposición media.
- Entre rebalanceos, el peso deriva con el precio.

## Señales (dos, cada una con su veredicto; Bonferroni: p < 0,025)
| Señal | Exposición objetivo |
|---|---|
| TREND | 100% si el cierre está sobre la SMA200; 0% si está debajo (filtro de tendencia, Faber 2007) |
| VOLT | min(1, 15% / volatilidad realizada de 21 ruedas anualizada) (vol targeting, Moreira y Muir 2017) |

Parámetros fijos, sin optimizar. TREND es de la misma familia que la R2 del estudio de timing, que pasó T2 sobre SPY 1994–2026 (p=0,028). Por eso la prueba fuera de muestra (E4) es obligatoria.

## Criterios (cada señal por separado)
- **E1, económico:**
  - Sharpe(DYN) − Sharpe(CONST) ≥ 0,10 en SPY 1994–2026.
  - > 0 en las dos mitades (1994–2009 y 2010–2026).
- **E2, caída:** Calmar(DYN) ≥ Calmar(CONST) en 1994–2026.
- **E3, información:**
  - Se generan 1.000 trayectorias alternativas de SPY reordenando bloques de 21 retornos diarios.
  - En cada trayectoria se corre DYN y su CONST emparejada.
  - El exceso de Sharpe real tiene que superar al de las trayectorias con p < 0,025. Es el mismo método ya calibrado en el estudio de timing.
- **E4, fuera de muestra:**
  - Índice S&P 500 (^GSPC, sin dividendos), 1950–1993.
  - Período previo a SPY y no mirado.
  - Sharpe(DYN) − Sharpe(CONST) > 0.
- **E5, costos:** E1 se sostiene con 1% por lado.

**Decisión:**
- **Pasan E1 a E5:** la señal es candidata a capa de riesgo y pasa a papel prospectivo (pre-registro aparte). No va a capital.
- **Falla cualquiera:** la señal no aporta información útil para gestionar exposición en SPY.

**Informativo:** CAGR, caída, Sharpe y Calmar de FULL; exposición media; operaciones por año; tramo 2017–2026.

## Límites
- Prueba señales de precio sobre el índice. No prueba el SELL del planner sobre acciones individuales (que depende de LLM y noticias y no se puede reproducir hacia atrás). Ese sigue acumulando casos prospectivos.
- ^GSPC no incluye dividendos. DYN y CONST pierden por igual el dividendo cuando están en efectivo, en proporción a su exposición media, así que la comparación entre ellas se sostiene.

## Expectativa declarada antes de correr
- **VOLT:** es probable que mejore el Sharpe de forma modesta, porque la volatilidad persiste. Puede quedar por debajo de +0,10.
- **TREND:** es probable que mejore la caída (2008) y pierda en rebotes en V. Puede fallar E1 en 2010–2026, como la R2.

## Resultado (01/12/2026, ~21:50 ART; commit `1d86b9a`)
| | TREND | VOLT |
|---|---|---|
| Exposición media | 78% | 88% |
| 1994–2026: CAGR · caída · Sharpe · Calmar | DYN 8,5% · −26,7% · 0,69 · 0,32 / CONST 8,4% · −46,1% · 0,63 · 0,18 | DYN 8,0% · −41,7% · 0,62 · 0,19 / CONST 9,4% · −50,1% · 0,63 · 0,19 |
| Sharpe DYN−CONST (94–09 / 10–26 / con 1%) | +0,06 (+0,22 / −0,13 / +0,04) | −0,01 (+0,03 / −0,09 / −0,03) |
| Nulo (p) | **0,004** | 0,060 |
| Fuera de muestra ^GSPC 1950–1993 | Sharpe −0,05; caída −33,2% contra −36,3% | Sharpe −0,03; caída −43,1% contra −46,7% |
| Criterios | E1 ❌ E2 ✅ E3 ✅ E4 ❌ E5 ❌ | E1 ❌ E2 ✅ E3 ❌ E4 ❌ E5 ❌ |

FULL 1994–2026: 10,6% · −55,2% · Sharpe 0,63.

**Veredicto:** las dos señales quedan rechazadas.

**Lectura:**
- TREND tiene información real (p=0,004, consistente con la R2 del estudio de timing).
- Recorta mucho las caídas lentas (2000–02, 2008), pero en 2010–2026 cuesta rendimiento sin mejorar la caída, y fuera de muestra no mejora el Sharpe y casi no mejora la caída. Es un seguro episódico, no una ventaja robusta.
- A igual Sharpe, bajar el riesgo con exposición constante (CONST) es equivalente y no necesita señal.
