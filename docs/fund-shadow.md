# Fondo Sombra USD (cartera FICTICIA)

Simulación prospectiva de un fondo en USD con aportes de USD 100 por semana. No envía órdenes reales y no
toca Cocos, el planner productivo, el scoring, el optimizer ni decision_log. Todo vive en un ledger SQLite
append-only en `output/fund-shadow/fund_shadow.sqlite3`.

## Cuentas (todas reciben los mismos depósitos)

| Cuenta | Núcleo SPY | Para qué |
|---|---:|---|
| `BENCH_SPY` | 100% | Referencia: compra SPY con cada aporte y nunca vende. No acepta planes. |
| `RULES_100` | 0% | Control: PM determinista de reglas. Mide si el LLM le agrega algo a una regla simple. |
| `AGENTS_100` | 0% | Todo el aporte lo maneja el PM LLM. |
| `CORE_SAT` | 70% | Núcleo SPY + satélite del PM LLM con el 30% de cada aporte. |
| `RULES_STOP3` | 0% | Prueba hacia adelante: mismo PM de reglas con stop 3 ATR y trailing 3,5 ATR (`pm.account_overrides`). Fue la mejor en validación 2025–2026 pero no en 2023–2024; sólo reemplaza a la base si le gana en datos nuevos. |

El núcleo no lleva stop, por diseño: es la referencia pasiva. Las reglas del fondo se aplican al satélite.

## Reglas (código, no prompt)

| Regla | Dónde se aplica |
|---|---|
| Solo spot: acciones y ETF; sin apalancados ni inversos | `gate.symbol_reasons` (lista negra + nombre); excepciones explícitas en `allowed_exceptions` |
| Sin apalancamiento ni cortos | `gate.check_buy` (monto ≤ efectivo del sleeve menos compras pendientes), `check_sell` (≤ tenencia) |
| Stop desde el primer día | `check_buy` (sin stop = rechazo); el stop inicial se escribe al ejecutarse la compra |
| El stop nunca se baja | `check_raise_stop` y `check_buy` en sumas + trigger `t_stops_monotonic` en la base |
| Nunca se retira plata | No existe asiento de retiro: `cash_flows.kind = 'DEPOSIT'` y `amount > 0` por CHECK |
| Riesgo máximo por posición | `(entrada − stop) × cantidad ≤ risk_per_position_pct × NAV`; se vuelve a chequear al ejecutar |
| Historia inmutable | Triggers anti UPDATE/DELETE en todas las tablas del ledger |

## Simulación

- **PIT:** una orden decidida en `t` se ejecuta en la primera rueda cuya apertura es posterior a `t`. El
  precio de referencia del gate es el último cierre **final** (cierre + 30 min) anterior a `t`.
- **Planes retrofechados:** rechazados si `created_at` es más viejo que `plan_max_backdate_minutes` (60).
  Así un agente no puede decidir con precios que ya conoce.
- **Fills:** MARKET a la apertura más slippage. LIMIT a la apertura si la mejora; si no, al límite si el rango
  del día lo toca. Una compra se cancela si la apertura ya está debajo del stop.
- **Stops:** si la apertura está por debajo, la venta sale a la apertura (gap); si no, al stop si el mínimo
  lo toca. Objetivos: gap a la apertura primero; intradía, **si el mismo día se tocan stop y objetivo, gana
  el stop**.
- **Eventos:** splits ajustan cantidad, stop, objetivos y órdenes pendientes sin mover el NAV. Dividendos
  con retención configurable (30% por defecto, residente argentino sin tratado con EE.UU.; editable).
- **Métricas:** TWR (neutraliza depósitos), MWR anualizado desde 90 días, caída máxima, costos (fee +
  slippage), exceso vs `BENCH_SPY`.
- **Sin velas, no avanza:** si falta la vela de un ticker con posición u orden, la corrida se frena en
  esa rueda y lo informa.

## Portfolio Manager semanal (`pm.py`)

Lunes después del `daily_job`. Arma un **paquete PIT** por cuenta: estado de la cuenta, posiciones,
y para cada ticker del universo (`pm.universe`) features de velas finales y la vista de reglas.
- **Features:** SMA20/50, ATR14, retorno y fuerza relativa vs SPY a 20/60 ruedas, distancia a SMA20 en ATR.
- **Vista de reglas:** elegible / bloqueos, stop propuesto, objetivos, señal de salida, trailing.

| Modo | Quién decide | Precios, stops, objetivos y tamaño |
|---|---|---|
| `rules` | Compra hasta `max_new_positions_per_week` elegibles por RS60 (tendencia: cierre > SMA50, SMA20 > SMA50, RS60 > 0, no extendida > 1,5 ATR sobre SMA20). Vende si cierra bajo SMA50. | Código |
| `llm` | El LLM elige BUY / SELL / HOLD / SKIP por ticker con convicción 1–5 y motivo. Puede contradecir la regla. | Código (el LLM no puede fijarlos; campos extra se ignoran) |

- Stop inicial = cierre − `stop_atr_mult` × ATR. Objetivos en múltiplos de R (`targets_r`, por defecto 2R 50% y 4R 100%).
  Tamaño por riesgo máximo.
- **Mantenimiento de riesgo igual para todas las cuentas:** trailing = cierre − `trailing_atr_mult` × ATR, sólo si
  supera el stop vigente.
- **Si el LLM falla** (respuesta truncada, vacía, JSON o schema inválido, sin API key, error de red), esa semana la
  cuenta sólo hace mantenimiento de riesgo. No cae al PM de reglas, para no contaminar la comparación.
- El LLM: OpenRouter sólo modelos `:free` (salvo `allow_paid`) u Ollama local; `finish_reason` debe ser `stop`.
  Cada corrida queda en `agent_runs`: paquete, hash de prompt, modelo, tokens, estado, decisiones y descartes.
  Nunca se guarda la API key.
- `macro_state` va fijo en `NORMAL` hasta que exista el agente Macro.

## Analista de Gemas (`gems.py`, `fundamentals.py`, `sec.py`)

Semanal (domingo). Para cada ticker de `gems.universe`:

- **Fundamentals PIT desde la SEC** (XBRL `companyfacts`): sólo hechos con `filed` ≤ fecha de decisión; una
  reexpresión posterior no cambia el pasado.
  - TTM con trimestres de 3 meses y Q4 derivado (anual − 3 trimestres).
  - Ventas y crecimiento (y el del año previo), ganancia, márgenes, flujo libre, caja, deuda, acciones, dilución.
- **Precio PIT:** valuación (P/E, P/S, EV/ventas, rendimiento FCF), caída desde el máximo de 52 semanas y zona
  de compra técnica (mínimo de 20 ruedas a +1 ATR).
- **Filtro:** ventas creciendo ≥ `min_revenue_growth`, ganancia o flujo libre > 0, deuda neta ≤
  `max_net_debt_to_fcf` × FCF, caída ≤ `min_drawdown`, balance no viejo.
- **Puntaje:** promedio de percentiles (crecimiento, rendimiento FCF, castigo, EV/ventas barato).
- **Por qué cayó:** sólo lo que dicen los datos (caída propia vs SPY, desaceleración, margen, ganancia,
  compresión del múltiplo). Las causas por noticias quedan para el analista de noticias/X.
- **Riesgos:** FCF negativo, deuda, dilución, valuación exigente, capitalización chica, datos viejos.
- **Integración:** las `top_n` se suman al universo del PM (`feed_pm`) y cada candidato del paquete lleva su
  bloque `fundamentals`. El PM de reglas usa el mismo universo, así la comparación sigue siendo justa.
- **Opcional `llm_writer`:** el LLM redacta "qué hace" y una lectura de los números, marcados como generados.
- Requiere `SEC_USER_AGENT="Nombre email@dominio"`. Sin eso, o con 403, la corrida queda `SEC_UNAVAILABLE`
  (nunca "cero gemas"). Emisores IFRS o en otra moneda (p. ej. TSM) quedan sin datos.
- Fichas en `output/fund-shadow/gems/<semana>-gems.md` y en las tablas `gem_runs` / `gem_cards`.

## Analista de X, costo cero (`xdesk.py`)

Sin API paga de X, sin credenciales y sin scraping. Vos elegís qué posts entran.

1. **Entrada:** `/x <link>` en el bot (o `x add` en la CLI, o un `.txt` en `output/fund-shadow/x-inbox/`, una
   línea por post). Si el post no se puede leer, mandá el link con el texto pegado.
2. **Texto:** oEmbed oficial de X (`publish.x.com/oembed`, sin autenticación). Links `t.co` resueltos.
3. **Extracción:** LLM gratis (mismo modelo del PM), con tope `x.max_llm_calls_per_day` (15) porque el cupo
   gratis es compartido. Sin cupo o con respuesta inválida: extracción por cashtags (`$NVDA`).
4. **Verificación con fuentes gratis:**

   | Estado | Cuándo | ¿Llega al PM? |
   |---|---|---|
   | `CORROBORADO_SEC` | Hay un filing compatible en la SEC en la ventana (−3/+5 días): 8-K 2.02 para resultados, Form 4 para insiders, 8-K 1.01/2.01 para acuerdos, etc. | Sí |
   | `FUENTE_PRIMARIA_CITADA` | El post enlaza sec.gov, un comunicado oficial (Business Wire, PR Newswire…) o un sitio de inversores | Sí |
   | `FUENTE_PERIODISTICA` | Enlaza Reuters, Bloomberg, WSJ… | No |
   | `OPINION` | Opiniones, precios objetivo | No |
   | `NO_VERIFICADO` / `RUMOR_NO_VERIFICADO` | Nada lo respalda | No |

   "Compatible" quiere decir que existe un filing oficial del tipo esperado alrededor de la fecha, no que el
   contenido coincida palabra por palabra: la ficha guarda el link para revisarlo.
5. **Reacción del precio:** retorno desde el post y volumen del día del post vs. el promedio de 20 ruedas, para
   ver si el tema ya está en el precio.
6. **Salida:** bloque `news` en el paquete del PM (sólo lo corroborado, últimos 14 días) y sección "X y noticias"
   en el resumen semanal (lo corroborado y lo que no se usó).

## Backtest del PM de reglas (`backtest.py`)

```bash
python scripts/backtest_fund_shadow_rules.py --universe etf --start 2023-01-03
python scripts/backtest_fund_shadow_rules.py --universe growth22 --start 2023-01-03   # sesgado
```

- Mismo motor, reloj simulado rueda por rueda, precios de yfinance precargados una sola vez.
- Cuentas: BENCH_SPY, RULES_100, CORE_SAT_RULES.
- Salidas: `report.md`, `summary.json`, `nav_daily.csv`, `trades.csv`.
- Exceso semanal vs SPY con IC 95% por bootstrap de bloques de 4 semanas.
- `etf` usa 20 ETFs sectoriales. `growth22` son ganadores elegidos en 2026 y el reporte lo marca como sesgado.
- El PM con LLM no se backtestea (leakage).
- Velas inválidas (precio ≤ 0, máximo < mínimo, apertura/cierre fuera de rango) se descartan y se reportan.
- Efectivo ocioso del satélite: se estaciona en SPY al cierre y se vende lo justo antes de una compra del PM
  (`park_idle_cash`, reglas `PARK_IN`/`PARK_OUT`). `--no-park` lo apaga.
- `--variants`: 5 variantes fijadas de antemano (`sin_estacionar`, `base`, `stop3`, `max4`, `stop3_max4`), elegidas con
  2023–2024 y validadas con 2025 en adelante. Se adopta una sólo si mejora a la base en los dos tramos; "le gana a SPY"
  exige además IC 95% de validación > 0. Salida: `variants.md` y `variants.json`.

## Cruce con el technical desk (`technical.py`)

- Lee los `evaluation.json` del desk (`technical.eval_globs`). Si un debate aparece varias veces, gana el de datos más nuevos.
- Al PM con LLM le llega un bloque `technical` por candidato: sólo la predicción (dirección, niveles, horizonte, votos por
  rol) del último debate con corte ≤ hoy y de hasta `max_age_days`. Nunca el estado resuelto ni el movimiento posterior.
- `python scripts/run_fund_shadow.py technical`: cómo resolvió cada llamada del moderador (acierto, error, vencida,
  abierta) y si coincide con el PM de reglas en la misma fecha. Es evaluación; no entra a ninguna decisión.

## Horarios (ART)

| Job | Cuándo | Qué hace |
|---|---|---|
| `jobs.daily_job` | L–V 19:00 | Trae precios, procesa ruedas pendientes; el viernes escribe el resumen semanal |
| `jobs.vigia_job` | L–V 12:00 y 16:30 | Alertas: stop cerca, stop cruzado, objetivo tocado, candidata en zona |
| `jobs.gems_job` | Domingo 20:00 | Analista de Gemas: fichas y top para el PM |
| `jobs.x_job` | L–V 18:45 | Procesa la bandeja `x-inbox` (el comando `/x` es inmediato) |
| `jobs.pm_job` | Lunes 19:15 | PM de cada cuenta; ve el depósito del lunes y se ejecuta en la apertura del martes |

## CLI

```bash
python scripts/run_fund_shadow.py init
python scripts/run_fund_shadow.py run
python scripts/run_fund_shadow.py plan docs/fund-shadow-plan.example.json
python scripts/run_fund_shadow.py gems --print
python scripts/run_fund_shadow.py x add "https://x.com/usuario/status/123"
python scripts/run_fund_shadow.py x inbox
python scripts/run_fund_shadow.py pm [--account AGENTS_100]
python scripts/run_fund_shadow.py watch
python scripts/run_fund_shadow.py report --print
python scripts/run_fund_shadow.py status
```

Opciones: `--prices-csv CARPETA` (precios offline), `--now ISO` (reloj simulado). Códigos de salida:
`plan` devuelve 2 si el plan se rechazó; `run` devuelve 3 si faltan velas.

## Contrato para los agentes: `fund-shadow-plan-v1`

Ver `docs/fund-shadow-plan.example.json`. Acciones: `BUY`, `SELL`, `RAISE_STOP`, `SET_TARGETS`, `CANCEL`;
más `watchlist` (zonas de compra que vigila el Vigía).

- `BUY` sin `amount_usd` dimensiona por riesgo máximo.
- `stop_price` es obligatorio salvo al sumar a una posición que ya tiene stop.
- El mismo `plan_id` con el mismo contenido devuelve `ALREADY_APPLIED`; con otro contenido, `CONFLICT`.

## Activación

Ya está cableado en el repo (rama `feat/fund-shadow`), todo apagado por defecto:

- **Scheduler** (`src/scheduler/runner.py`): con `FUND_SHADOW_ENABLED=true` registra:

  | Job | Horario (ART) |
  |---|---|
  | `fund_shadow_x` | L–V 18:45 |
  | `fund_shadow_daily` | L–V 19:00 (el viernes manda el resumen semanal como `.md`) |
  | `fund_shadow_pm` | lunes 19:15 (antes corre la rueda del día) |
  | `fund_shadow_gems` | domingo 20:00 |
  | `fund_shadow_vigia_HHMM` | según `vigia_times_art` |

  Cada job corre en un hilo, con un lock para no procesar la misma rueda dos veces, y no frena el scheduler si falla.
- **Bot** (`scripts/telegram_bot.py`): `/fondo` (estado), `/fondo resumen` (resumen semanal en `.md`) y
  `/x <link> [texto]`. Usan el mismo chequeo de chat autorizado que el resto. No se agregan al menú visible
  (`BOT_COMMAND_SPECS`): son experimentales.
- **Docker** (`docker-compose.yml`): volumen nombrado `fund_shadow_data` en `/app/output/fund-shadow` para
  `scheduler` y `telegram_bot`. La base SQLite no va en una carpeta de OneDrive, porque la sincronización la
  puede corromper.

Pasos:

1. Prueba con datos reales, sin tocar nada real:
   `powershell -ExecutionPolicy Bypass -File scripts\fund_shadow_smoke.ps1 -SecUserAgent "Nombre mail@dominio"`
   (opcional: `-XUrl <link>`, `-SkipBacktest`). El log queda en `tmp\fund-shadow-smoke\`.
2. En `.env`:
   - obligatorias: `FUND_SHADOW_ENABLED=true` y `SEC_USER_AGENT="Nombre mail@dominio"`;
   - opcional: `FUND_SHADOW_TELEGRAM_ENABLED=true`;
   - la clave de OpenRouter se lee de `OPENROUTER_API_KEY` o `openrouter`.
3. Ajustar `start_date` en `config/fund_shadow.json` al **lunes siguiente al deploy**. Si queda en el pasado,
   la primera corrida rellena esas ruedas y el PM con LLM entra tarde.
4. Rebuild y recreate de `scheduler` y `telegram_bot`.

## Límites conocidos

- Con riesgo 1% y stops de 2 ATR, cada posición pesa ~10% del NAV y entran como máximo 2 por semana: las cuentas
  de agentes quedan con mucho efectivo al principio (columna "Invertido"). RULES_100 vs AGENTS_100 es la
  comparación justa; contra SPY, el resultado mezcla selección y exposición.

- Yahoo ajusta la historia por splits. La caché guarda el primer valor visto y el split se aplica como
  evento; una vela revisada después no reescribe la historia.
- Sin liquidación T+1, sin pre/post-market, sin fracciones mínimas del broker. Fee por defecto 0 y
  slippage 0,15% por lado, ambos editables.
- El Vigía alerta con el último precio; los fills se resuelven con la vela diaria.
- Un solo camino, sin intervalo de confianza. Con decisiones semanales, la primera lectura seria es a ~26
  semanas.
