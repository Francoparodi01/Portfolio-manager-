# v5 · momentum sin sesgo de supervivencia

**Camino vigente: local, sin cuentas (enmienda 2).** Corré `python scripts/v5_local.py` y listo. No hace falta la DB ni QuantConnect.
La primera vez baja unos 800 símbolos de yfinance (varios minutos) y los guarda en `outputs/v5/local/close.pkl`.
El resultado sale en pantalla y en `outputs/v5/local/resultados.json`. El camino de QuantConnect de abajo queda como alternativa.

Reglas y criterios: [PREREGISTRO.md](PREREGISTRO.md). No toca producción, DB (solo lectura del radar) ni órdenes.

```
research/v5_momentum/
  lean/main.py        algoritmo LEAN (universos, carteras MOM/MIX/EW/SPY, métricas, bootstrap)
  lean/engine.py      motor puro de la regla A (paridad 100% con momentum_shadow.simulate)
  lean/stats.py       métricas y criterios C1–C2b
  lean/sp500_pit.py   membresía S&P 500 congelada (fja05680 @ a2430f2)
  lean/radar.py       radar congelado (lo genera el paso 2)
  build_sp500_pit.py  regenera sp500_pit.py (no hace falta)
scripts/v5_quantia_radar.py   P0: congela el radar y corre Quantia en la misma ventana
scripts/v5_compare_p0.py      P0: LEAN vs Quantia (Jaccard por rebalanceo, primera divergencia)
scripts/v5_reconcile_diag.py  P0 (b): diagnóstico +188% vs historia +162%, puente por puente
scripts/v5_decide.py          tabla de corridas, compuertas (P0, cobertura, hist_lag) y decisión
```

## 1. Pull y tests (local)
```
git fetch origin && git checkout research/v5-momentum-lean
python -m pytest tests/test_v5_engine_parity.py tests/test_v5_scripts.py -q
```

## 2. Radar congelado + corrida de Quantia (local, con la DB levantada)
```
python scripts/v5_quantia_radar.py
```
Esto genera `research/v5_momentum/lean/radar.py` y la carpeta `outputs/v5/quantia_radar/`. Hacé commit de `radar.py` antes de correr en LEAN, así queda congelado.
Si la DB corre en Docker, usá el mismo entorno que `run_momentum.py` (por ejemplo, `docker compose exec <servicio> python scripts/v5_quantia_radar.py`).

## 3. Proyecto en QuantConnect (web, plan gratis)
1. En quantconnect.com, andá a Algorithm Lab → **Create new algorithm** → Python, y nombralo `v5_momentum`.
2. Reemplazá `main.py` y agregá los archivos `engine.py`, `stats.py`, `sp500_pit.py` y `radar.py`, copiados tal cual desde `research/v5_momentum/lean/`.
3. En la pestaña **Parameters**, creá estos parámetros: `universe`, `cost_side`, `delist_stress`, `bootstrap_reps`, `start`, `end` y `strict_prices`.

Alternativa con CLI: `pip install lean`, `lean login`, copiar la carpeta a un proyecto y correr `lean cloud backtest <proyecto> --push`.

## 4. Corridas (una por fila; todo lo que no se indica queda en el default)
| # | Nombre del log | universe | cost_side | delist_stress | otros |
|---|---|---|---|---|---|
| 0 | smoke | SP500_PIT | 0.0075 | BASE | `end=2017-06-30`, `bootstrap_reps=0` |
| 1 | radar_base | RADAR_FIXED | 0.0075 | BASE | |
| 2 | **pit_base** | **SP500_PIT** | 0.0075 | BASE | corrida principal |
| 3 | current_base | SP500_CURRENT | 0.0075 | BASE | |
| 4 | spyholdings_base | SPY_HOLDINGS_PIT | 0.0075 | BASE | |
| 5 | pit_cost1 | SP500_PIT | 0.01 | BASE | |
| 6 | pit_stress30 | SP500_PIT | 0.0075 | -0.30 | |
| 7 | pit_stress100 | SP500_PIT | 0.0075 | -1.00 | |

- **Smoke (0):** tiene que terminar sin errores, con líneas `V5REB` y sin `V5WARN|...historia termina`. Si algo de la API de LEAN no anda, el error sale acá en un par de minutos.
- **Cobertura (corrida 2):** `v5_decide.py` muestra qué parte de la membresía de fja encontró LEAN en cada señal. Si la mediana queda por debajo de ~98%, revisar los tickers sin match antes de leer C1.
- **Después de cada corrida:** pestaña **Logs** → descargar → guardar como `outputs/v5/lean/<nombre>.txt`.
- **Orden sugerido:** 0 → 1 (y comparar P0) → 2 → 3 → 4 → 5 → 6 → 7.

## 5. P0 y decisión (local)
```
python scripts/v5_reconcile_diag.py           # P0 (b): no necesita LEAN, se puede correr antes
python scripts/v5_compare_p0.py outputs/v5/lean/radar_base.txt
python scripts/v5_decide.py outputs/v5/lean/*.txt
```
Si P0 no pasa, la cobertura queda baja o hay `hist_lag`, `v5_decide.py` no da veredicto y dice qué falta. Si P0 de datos falla por NAV y no por listas, repetir la corrida 1 con `strict_prices=0`: es lo que separa datos de modo de ejecución.
- `v5_compare_p0.py` falla (exit 1): no se juzga v5. Primero se diagnostica la primera divergencia.
- `v5_decide.py` imprime la tabla de todas las corridas, C1/C2/C2b/C3, los IC del bootstrap y la decisión.

## Qué se exporta de QuantConnect
Solo los logs del algoritmo: listas de compra por rebalanceo, NAV de la cartera en las fechas de señal y métricas agregadas. No se extraen precios, por los términos de QuantConnect.

## Limitaciones conocidas
- **Membresía de fja:** termina el 18/08/2026; no tiene los cambios posteriores. Los renombres (FB→META) pueden no coincidir por algún día con el mapa de LEAN.
- **No probado en LEAN real:** el algoritmo se validó con un stub de LEAN fuera de QuantConnect (lógica idéntica, NAV exacto), no contra la nube. La corrida 0 existe para detectar diferencias de la API.
- **Ventana del radar en Quantia:** `v5_quantia_radar.py` baja `period=max` de yfinance para tener el lookback desde 2016. Tarda unos minutos con unos 390 símbolos.
