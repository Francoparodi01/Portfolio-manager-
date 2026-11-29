# Imágenes y gráficos del análisis técnico por ticker

Revisión: 2026-11-29. Alcance: circuito `/ticker` y `/tecnico`, verificado en código.

## Cómo hace las imágenes del análisis técnico / technical analysis chart image generation
`/ticker NVDA` o `/tecnico NVDA` llama `scripts/run_ticker_analysis.py` con ticker,
owner y ruta PNG. Python genera las imágenes usando Matplotlib y mplfinance.
Nemotron/OpenRouter no genera, interpreta ni dibuja esos PNG dentro de este circuito.
El agente conversacional y el renderer técnico son componentes separados.
Se entregan dos PNG: precio/volumen con SMA20/50/200 y niveles técnicos; y momentum
con RSI14 y MACD. Ambas fotos muestran las últimas 120 velas, o todas si hay menos.
Los indicadores se calculan sobre toda la historia disponible antes de recortar la
ventana visible: el recorte no reinicia SMA, RSI ni MACD ni altera el análisis.

## Precios, velas y fuentes
El informe lee hasta 260 velas diarias de `market_candles`. La selección de una vela
por día prioriza COCOS, TRADINGVIEW_BYMA y luego internal_snapshot. Se controla la
identidad de serie: no mezclar monedas, instrumentos, mercados o ajustes incompatibles.
Se requieren al menos 60 velas para calcular el análisis.

Si faltan velas y está habilitada la alternativa, `fetch_history(ticker, period="1y")`
consulta yfinance. El informe declara fuente externa y moneda USD. Esto no demuestra
precio local de un CEDEAR en ARS. Citar fuente y fecha final, no llamarlo precio en vivo.

Los títulos muestran ticker, tipo de activo, moneda e intervalo sólo cuando esos
datos están disponibles; no infieren CEDEAR ni ARS. Ambas fotos identifican la
ventana visible y la fecha de corte, además del total de velas y sus fuentes.
Los conteos por fuente corresponden a la historia completa utilizada, no sólo a
las 120 velas visibles; las velas internas se identifican como reconstruidas.

## Imagen 1: precio, medias móviles y volumen
Velas japonesas OHLC, volumen, SMA20, SMA50 y SMA200 cuando hay historia suficiente.
La leyenda muestra el último valor de cada SMA sin abreviarlo a miles, para no
confundir medias cercanas. La ausencia de una SMA por falta de datos no equivale
a valor cero.

El último precio tiene su propia referencia lateral. Soporte crítico y recuperación
se etiquetan fuera de las velas, con nivel y distancia porcentual al último precio;
el soporte inmediato aparece como una banda con su rango. La recuperación es una
referencia calculada y no necesariamente una media móvil. Estos niveles conservan
los cálculos determinísticos existentes; no son objetivos elegidos por el LLM.

## Imagen 2: momentum, RSI y MACD
RSI de 14 períodos con referencias 30/50/70; MACD, línea de señal e histograma.
El resumen distingue el signo de la línea MACD (EMA12 menos EMA26) del signo y
cambio del histograma (MACD menos señal). Una línea positiva puede coexistir con
un histograma negativo; no se rotula ese caso simplemente como «MACD negativo».
La lectura técnica y las leyendas se calculan desde la serie. No interpretar un
color de vela, RSI o cruce de MACD aislado como orden ejecutada o retorno esperado.

## Orden del informe de texto
La conclusión aparece al comienzo, seguida de precio, señal operativa, advertencias,
niveles y condiciones que cambiarían la lectura. Tesis, riesgos y contexto de cartera
preceden al detalle técnico. El score, sus umbrales e intensidad o neutralidad internas,
y los experimentos V2/V3 quedan en ese detalle; conservan las advertencias de falta
de calibración y de uso shadow. El escenario cita la referencia de recuperación
explícita, sin pedir «recuperar medias» cuando el precio ya las supera.

## Envío y persistencia
El renderer devuelve dos rutas PNG. Telegram envía ambas fotos y después el informe
de texto; elimina los PNG temporales al terminar. La consulta `/ticker` es read-only:
no genera órdenes, no escribe `decision_log` ni cambia umbrales. Los cambios de
presentación no modifican indicadores, scoring, señales, planes ni reglas de decisión.
Puede mostrar V2/V3 como información
shadow calculada en la consulta; eso no crea una señal histórica persistida.

La tool conversacional `analyze_ticker` reutiliza el análisis determinístico de un
activo. No asumir que envía las mismas dos imágenes: el envío PNG pertenece al
handler `/ticker`.

## Implementación
- `scripts/telegram_bot.py`: `action_ticker_analysis`, envío y limpieza.
- `scripts/run_ticker_analysis.py`: consulta y rutas de salida.
- `src/analysis/ticker_technical_report.py`: informe, indicadores gráficos y PNG.
- `src/analysis/technical.py`: motor técnico reutilizado.
- `src/collector/db.py` y `src/collector/cocos_history.py`: velas y selección de fuente.
