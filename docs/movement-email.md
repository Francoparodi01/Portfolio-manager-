# Correo de movimientos ejecutados (Quantia → Gmail)

`src/scheduler/movement_email.py`. Avisa compras y ventas **ejecutadas** en Cocos, no señales.
Lee cada 60 s las filas BUY/SELL ya guardadas en `broker_movements` (solo lectura), las pasa a una
cola SQLite y las envía por SMTP en una tarea aparte. No toca el scraper ni el aviso de Telegram.

## Configuración (fuera de git)
En `.env`, o el equivalente del entorno del contenedor:

| Variable | Valor |
|---|---|
| `MOVEMENT_EMAIL_ENABLED` | `false` por defecto |
| `MOVEMENT_EMAIL_FROM` | Remitente: la cuenta Gmail que autentica. Es la dirección del filtro |
| `MOVEMENT_EMAIL_TO` | Un solo destinatario |
| `MOVEMENT_EMAIL_SMTP_PASSWORD` | Contraseña de aplicación de Google (requiere verificación en dos pasos) |
| `MOVEMENT_EMAIL_SMTP_PASSWORD_FILE` | Alternativa: ruta, dentro del contenedor, de un archivo con la clave |
| `MOVEMENT_EMAIL_SMTP_USER` | Opcional; por defecto `FROM` |
| `MOVEMENT_EMAIL_SMTP_HOST` / `_PORT` | Opcional; por defecto `smtp.gmail.com` / `465` |
| `MOVEMENT_EMAIL_OUTBOX` | Opcional; por defecto `/app/secrets/movement_email.db` (volumen `secrets_data`) |

Si falta algo, el scheduler arranca igual y el log nombra la variable.

## Contrato del correo
Asunto: `[Quantia] MOVIMIENTO QM-<16 hex>`. Cuerpo en texto plano, una línea `Clave: valor` por dato:
`ID`, `Ticker`, `Lado` (COMPRA/VENTA), `Cantidad`, `Precio`, `Moneda`, `Fecha`.
Cuando Cocos no informa precio, es el que ya calcula Quantia: monto / cantidad.

## Duplicados: regla para el receptor
La entrega es **al menos una vez**. Si el proceso muere después de que Gmail acepta el correo y antes de
anotarlo, el reintento lo manda de nuevo con el mismo ID, asunto y `Message-ID`.
El receptor debe guardar los `QM-…` procesados e ignorar cualquier correo cuyo ID ya esté guardado.
No deduplicar por ticker, cantidad o fecha: dos operaciones iguales del mismo día tienen ID distinto.

## Reglas de la cola
- **Primera activación:** lo ya guardado y lo ejecutado en días anteriores queda como historial, sin enviar.
  Cocos suele informar solo la fecha: una operación del mismo día que Quantia todavía no guardó sí se envía.
- **Reactivación:** lo guardado en las últimas 72 h con el correo apagado se envía; lo anterior no.
- **Provisional (`synthetic:*`) u orden parcial:** espera 30 min a su versión definitiva. Si ya salió y después
  llega el definitivo (o se completa la orden), no hay segundo correo ni corrección. Para los provisionales,
  un cambio de cantidad deja un WARNING en el log.
- **Fallas:** reintentos a 1, 2, 4… hasta 60 min, sin descartar nunca.
- Borrar el archivo de la cola equivale a una primera activación.

## Pruebas
- `python -m src.scheduler.movement_email demo`: simulada, sin red ni configuración.
- `python -m src.scheduler.movement_email enviar-prueba-real`: manda **un correo real** con datos ficticios
  (`QM-PRUEBA-…`, ticker `PRUEBA`) usando la configuración del entorno, aunque `ENABLED` sea `false`.
- `tests/test_movement_email.py`. El test de PostgreSQL pide `QUANTIA_TEST_PG_DSN` (base descartable).
