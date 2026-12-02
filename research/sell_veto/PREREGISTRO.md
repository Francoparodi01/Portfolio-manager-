# Auditoría de SELL y veto: pre-registro (registrado 02/12/2026 01:30 UTC = 01/12 22:30 ART, antes de mirar datos)

**Pregunta:** cuando el bot vende, ¿le va mejor a la cartera que si hubiera mantenido, o que si hubiera vendido otra posición cualquiera del mismo día? Cuando el sistema bloquea una operación, ¿bloquea las peores o bloquea a ciegas?

## Población (definiciones canónicas, sin redefinir métricas)
- **Cargador:** `viability_audit.load_viability_decision_log` + `_prepare_frame`, que solo toma outcomes canónicos.
- **Ventas:** `_scope_mask(df, "bot_only")` = `source='execution_plan'` y `status='EXECUTED'`, con `decision` en SELL, SELL_PARTIAL o SELL_FULL. Es la misma población del "+2,8% contra SPY" de /auditoria.
- **Veto:** planes `source='execution_plan'`, deduplicados por ticker + lado + día (`unified_audit.dedupe_intentions`).
  - Permitidos: APPROVED y EXECUTED.
  - Vetados: BLOCKED.
  - El motivo (`block_reason`) se informa aparte.
- **Cartera del día:** último snapshot de `positions` anterior o igual a la decisión, con hasta 5 días de antigüedad.

## Precios y ventanas
- **Precios:** USD del subyacente (yfinance, ajustado), mapeado con `usd_symbol_for`. El placebo necesita precio de todas las posiciones del día y la base canónica en ARS no las cubre todas. El tipo de cambio (CCL) se cancela entre la acción y SPY.
- **Control canónico:** se informa también el `net_excess` oficial (CEDEAR ARS) de las mismas ventas.
- **Ventana:** igual que `update_outcomes`. Entrada en el último cierre ≤ día local de la decisión; salida en el primer cierre ≥ día + N días calendario. **N = 5 (principal, igual que el hallazgo y el contrato vigente) y 20 (durabilidad).**
- **Costo:** 0,75% por operación. Vender y quedarse en efectivo = 1 operación; vender y comprar SPY = 2 operaciones.

## Carteras comparadas (por cada venta, una unidad)
| Cartera | Resultado relativo a HOLD |
|---|---|
| HOLD | 0 (mantiene la posición: rinde r_X) |
| SELL + efectivo | −r_X − c |
| SELL + SPY | r_SPY − r_X − 2c |
| SELL al azar (placebo) | Vender otra posición del mismo día. La diferencia contra vender X es (r_Ȳ − r_X), donde r_Ȳ es el promedio de las demás posiciones de ese día (sin X, sin lo vendido ese día y sin SPY ni apalancados/inversos) |

- **"Detectar deterioro"** = selectividad: r_Ȳ − r_X > 0.
- **"Mejorar la rentabilidad total"** = SELL + SPY > 0 neto de costos.

## Contrato prospectivo (decide)
- **Cohorte:** ventas con `decided_at ≥ 2026-12-02T01:30:00Z`, con las reglas de producción congeladas (freeze OK).
- **Muestra:** misma regla que `holdout_contract.json`. Las primeras k ventas en orden cronológico, con el menor k que alcanza **40 ventas en 20 fechas distintas**. Las posteriores no cambian el veredicto.
- **Inferencia:** `audit_inference.mean_interval` (bootstrap por bloques de fecha que respeta el solapamiento del horizonte), IC 95%.
- **P1, mejora total:** SELL + SPY a 5 días, límite inferior del IC > 0.
- **P2, selectividad:** r_Ȳ − r_X a 5 días, límite inferior del IC > 0.
- **D, durabilidad:** la estimación de SELL + SPY a 20 días es > 0.
- **Veredicto:**
  - P1, P2 y D pasan: el SELL tiene valor y es candidato a capa de venta.
  - El límite superior de P1 es < 0: se rechaza.
  - Cualquier otro caso: NO CONCLUYENTE.
  - Sensibilidad: costo de 1% por operación.

## Retrospectivo (no decide)
Ventas previas al registro: se informa todo, etiquetado **exploratorio**. El hallazgo original salió de esos mismos datos, así que no se puede confirmar con ellos.

## Veto retrospectivo (descriptivo; por lado y por motivo de bloqueo)
- **Discriminación (métrica principal):** retorno medio de los permitidos − retorno medio de los vetados (`difference_interval`). Un veto que bloquea todo evita pérdidas pero no discrimina. Esta métrica separa las dos cosas.
- **Pérdida evitada:** −r medio de los vetados, y r_SPY − r de los vetados.
- **Oportunidades perdidas:** vetados que le habrían ganado a SPY por más de 2c (cantidad, proporción y media).

## Veto futuro sobre operaciones manuales (diseño; no implementado, producción congelada)
Si el BUY pasa a ser SPY, el veto actuaría sobre las operaciones manuales. Para validarlo hace falta un registro prospectivo:
- Franco carga la operación que piensa hacer.
- Quantia responde VETO u OK, sin bloquear nada.
- Se registra el resultado de todas, la haya hecho o no.

Métricas: las mismas tres de arriba, más la tasa de veto.

## Límites conocidos
- La ventana de entrada usa el cierre del día de la decisión, no el precio de ejecución intradiario (igual que la auditoría vigente).
- 40 casos en 20 fechas puede no alcanzar significancia con efectos de ~2–3%. Si el resultado es NO CONCLUYENTE, eso no es un rechazo.
- Muchas ventas pueden ser recortes de rebalanceo (`SELL_PARTIAL`), no señales de deterioro. Se informan separadas (descriptivo).
