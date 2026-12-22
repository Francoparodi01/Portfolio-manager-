"""Aviso por correo de operaciones ejecutadas en Cocos (Quantia -> Gmail).

Lee los movimientos BUY/SELL que el scheduler ya guardó en ``broker_movements``
(no scrapea, no lee Telegram, no mira señales) y los envía desde una cola SQLite
propia. Corre como tarea aparte: ni la base ni el SMTP frenan al scheduler.

* Apagado por defecto (``MOVEMENT_EMAIL_ENABLED``).
* La primera corrida registra lo existente como línea de base y no lo envía.
* Un evento por operación. El ID sale del primer registro visto y se conserva
  cuando el provisional ``synthetic:*`` pasa a ser el ticket definitivo.
* Entrega "al menos una vez": si el proceso muere entre que el SMTP acepta y la
  cola lo anota, el reintento repite el correo con el mismo ID y Message-ID.

Prueba ficticia, sin red ni configuración:
    python -m src.scheduler.movement_email demo
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import smtplib
import sqlite3
import ssl
import sys
import tempfile
import uuid
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from email.message import EmailMessage
from email.utils import format_datetime, parseaddr
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Optional

import asyncpg

from src.collector.broker_movements import (
    ART_TZ,
    BrokerMovement,
    _is_real_ticket_movement,
    _is_synthetic_ticket_placeholder,
    _movement_execution_day,
    _ticket_dedupe_key,
)
from src.core.logger import get_logger

logger = get_logger(__name__)

UTC = timezone.utc
POLL_SECONDS = 60
SMTP_TIMEOUT_SECONDS = 20
BATCH_SIZE = 20
RETRY_BASE_SECONDS = 60
RETRY_MAX_SECONDS = 3600
# Un provisional (o una orden con ejecución parcial) espera su versión definitiva este tiempo.
PROVISIONAL_HOLD = timedelta(minutes=30)
# Lo guardado hace más que esto sin haber entrado a la cola (flag apagado) no se envía.
MAX_UNSEEN_AGE = timedelta(hours=72)
BASELINE_WINDOW = timedelta(days=30)
SCAN_WINDOW = timedelta(days=10)

SIDE_LABEL = {"BUY": "COMPRA", "SELL": "VENTA"}

# ─── Configuración ────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class EmailConfig:
    sender: str
    recipient: str
    user: str
    password: str
    host: str = "smtp.gmail.com"
    port: int = 465

    def __repr__(self) -> str:  # nunca exponer la clave en logs o trazas
        return f"EmailConfig(host={self.host!r}, port={self.port})"


def is_enabled(env: Mapping[str, str] = os.environ) -> bool:
    return env.get("MOVEMENT_EMAIL_ENABLED", "false").strip().lower() in {"1", "true", "yes", "on"}


def load_config(env: Mapping[str, str] = os.environ) -> EmailConfig:
    """Lee la configuración; el error nombra las variables, nunca sus valores."""
    password = env.get("MOVEMENT_EMAIL_SMTP_PASSWORD", "").strip()
    password_file = env.get("MOVEMENT_EMAIL_SMTP_PASSWORD_FILE", "").strip()
    if not password and password_file:
        try:
            password = Path(password_file).read_text(encoding="utf-8").strip()
        except OSError:
            raise ValueError("no se pudo leer MOVEMENT_EMAIL_SMTP_PASSWORD_FILE") from None
    sender = env.get("MOVEMENT_EMAIL_FROM", "").strip()
    recipient = env.get("MOVEMENT_EMAIL_TO", "").strip()
    invalid = [
        name
        for name, value in (("MOVEMENT_EMAIL_FROM", sender), ("MOVEMENT_EMAIL_TO", recipient))
        if parseaddr(value)[1] != value or "@" not in value
    ]
    if not password:
        invalid.append("MOVEMENT_EMAIL_SMTP_PASSWORD")
    if invalid:
        raise ValueError("falta o es inválido: " + ", ".join(invalid))
    return EmailConfig(
        sender=sender,
        recipient=recipient,
        user=env.get("MOVEMENT_EMAIL_SMTP_USER", "").strip() or sender,
        password=password,
        host=env.get("MOVEMENT_EMAIL_SMTP_HOST", "").strip() or "smtp.gmail.com",
        port=int(env.get("MOVEMENT_EMAIL_SMTP_PORT", "").strip() or 465),
    )


# ─── Movimiento guardado ──────────────────────────────────────────────────────


@dataclass(frozen=True)
class SavedMovement:
    """Fila BUY/SELL de ``broker_movements`` más lo necesario para conciliarla."""

    row_id: int
    created_at: datetime
    movement: BrokerMovement

    @property
    def key(self) -> tuple[str, str]:
        return self.movement.source, self.movement.external_movement_id

    @property
    def synthetic(self) -> bool:
        return self.movement.external_movement_id.startswith("synthetic:")

    @property
    def partial(self) -> bool:
        quantity = (self.movement.raw_payload or {}).get("quantity")
        if not isinstance(quantity, dict):
            return False
        executed, total = quantity.get("executed"), quantity.get("total")
        return executed is not None and total is not None and executed != total

    @property
    def group(self) -> str:
        """Operaciones que pueden ser el mismo movimiento (criterio de ``broker_movements``)."""
        m = self.movement
        return json.dumps(
            [m.source, m.ticker, m.movement_type, _movement_execution_day(m).isoformat(), m.currency]
        )

    @property
    def ticket_key(self) -> Optional[str]:
        """Criterio estricto de ``broker_fills``: vale aunque la cantidad difiera."""
        if not (_is_synthetic_ticket_placeholder(self.movement) or _is_real_ticket_movement(self.movement)):
            return None
        return json.dumps(_ticket_dedupe_key(self.movement), default=str)


def saved_movement_from_row(row: Mapping[str, Any]) -> Optional[SavedMovement]:
    side = str(row["movement_type"] or "").upper()
    ticker = " ".join(str(row["ticker"] or "").upper().split())
    if side not in SIDE_LABEL or not ticker or not row["quantity"] or not row["price"]:
        return None
    raw = row["raw_payload"]
    if isinstance(raw, str):
        raw = json.loads(raw)
    return SavedMovement(
        row_id=int(row["id"]),
        created_at=row["created_at"],
        movement=BrokerMovement(
            external_movement_id=str(row["external_movement_id"]),
            executed_at=row["executed_at"],
            movement_type=side,
            currency=str(row["currency"] or "").upper(),
            quantity=abs(Decimal(str(row["quantity"]))),
            price=abs(Decimal(str(row["price"]))),
            ticker=ticker,
            settlement_date=row["settlement_date"],
            source=str(row["source"]),
            raw_payload=raw if isinstance(raw, dict) else {},
            executed_at_precision=str(row["executed_at_precision"] or "").lower(),
        ),
    )


async def fetch_saved_movements(dsn: str, since: datetime) -> list[SavedMovement]:
    conn = await asyncpg.connect(
        dsn.replace("postgresql+asyncpg://", "postgresql://"), timeout=10, command_timeout=20
    )
    try:
        async with conn.transaction(readonly=True):
            rows = await conn.fetch(
                """
                SELECT id, source, external_movement_id, executed_at, executed_at_precision,
                       movement_type, currency, quantity, price, ticker, settlement_date,
                       raw_payload, created_at
                FROM broker_movements
                WHERE created_at >= $1
                  AND UPPER(movement_type) IN ('BUY', 'SELL')
                ORDER BY id
                """,
                since,
            )
    finally:
        await conn.close()
    return [saved for row in rows if (saved := saved_movement_from_row(row)) is not None]


# ─── Cola persistente ─────────────────────────────────────────────────────────

_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS events (
    event_id        TEXT PRIMARY KEY,
    status          TEXT NOT NULL CHECK (status IN ('BASELINE', 'PENDING', 'SENT', 'MERGED')),
    row_id          INTEGER NOT NULL,
    group_key       TEXT NOT NULL,
    ticket_key      TEXT,
    synthetic       INTEGER NOT NULL,
    ticker          TEXT NOT NULL,
    side            TEXT NOT NULL,
    currency        TEXT NOT NULL,
    quantity        TEXT NOT NULL,
    price           TEXT NOT NULL,
    executed_at     TEXT NOT NULL,
    precision       TEXT NOT NULL,
    first_seen_at   TEXT NOT NULL,
    next_attempt_at TEXT NOT NULL,
    attempts        INTEGER NOT NULL DEFAULT 0,
    last_error      TEXT,
    sent_at         TEXT
);
CREATE INDEX IF NOT EXISTS idx_events_group ON events (group_key);
CREATE INDEX IF NOT EXISTS idx_events_due ON events (status, next_attempt_at);
CREATE TABLE IF NOT EXISTS aliases (
    source      TEXT NOT NULL,
    external_id TEXT NOT NULL,
    event_id    TEXT NOT NULL REFERENCES events (event_id),
    PRIMARY KEY (source, external_id)
);
"""


def event_id_for(source: str, external_id: str) -> str:
    return "QM-" + hashlib.sha256(f"{source}|{external_id}".encode("utf-8")).hexdigest()[:16]


def _iso(value: datetime) -> str:
    return value.astimezone(UTC).isoformat(timespec="microseconds")


class Outbox:
    def __init__(self, path: str | Path):
        self._path = str(path)
        Path(self._path).parent.mkdir(parents=True, exist_ok=True)
        with closing(self._connect()) as conn:
            conn.executescript(_SCHEMA)

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self._path, timeout=10)
        conn.row_factory = sqlite3.Row
        return conn

    def activated_at(self) -> Optional[datetime]:
        with closing(self._connect()) as conn:
            return self._activated_at(conn)

    @staticmethod
    def _activated_at(conn: sqlite3.Connection) -> Optional[datetime]:
        row = conn.execute("SELECT value FROM meta WHERE key = 'activated_at'").fetchone()
        return datetime.fromisoformat(row["value"]) if row else None

    def events(self) -> list[dict[str, Any]]:
        with closing(self._connect()) as conn:
            return [dict(r) for r in conn.execute("SELECT * FROM events ORDER BY first_seen_at, rowid")]

    # ── Ingreso ──

    def ingest(self, rows: Iterable[SavedMovement], now: datetime) -> dict[str, int]:
        """Incorpora movimientos guardados. Todo o nada, e idempotente."""
        counts = {"queued": 0, "baseline": 0, "reconciled": 0, "stale": 0}
        with closing(self._connect()) as conn, conn:
            conn.execute("BEGIN IMMEDIATE")
            activated = self._activated_at(conn)
            first_run = activated is None
            if first_run:
                activated = now
                conn.execute("INSERT INTO meta VALUES ('activated_at', ?)", (_iso(now),))

            unknown: list[SavedMovement] = []
            for row in sorted(rows, key=lambda r: r.row_id):
                event = self._known_event(conn, row)
                if event is None:
                    unknown.append(row)
                elif event["synthetic"] and not row.synthetic:
                    # save_broker_movements renombró el provisional en la misma fila.
                    self._reconcile(conn, [event], row, now)
                    counts["reconciled"] += 1
                elif event["status"] == "PENDING" and event["row_id"] == row.row_id:
                    self._refresh(conn, event, row, now)

            # Primero los definitivos, y entre ellos los de cantidad igual a un provisional:
            # así un ticket no consume el provisional de otra operación del mismo día.
            rest = []
            for row in (r for r in unknown if not r.synthetic):
                same = [e for e in self._open_synthetics(conn, row)
                        if e["group_key"] == row.group
                        and Decimal(e["quantity"]) == row.movement.quantity]
                if same:
                    best = min(same, key=lambda e: abs(Decimal(e["price"]) - row.movement.price))
                    self._reconcile(conn, [best], row, now)
                    counts["reconciled"] += 1
                else:
                    rest.append(row)
            for row in rest:
                targets = self._aggregate_targets(conn, row)
                if targets:
                    self._reconcile(conn, targets, row, now)
                    counts["reconciled"] += 1
                else:
                    counts[self._insert(conn, row, now, activated, first_run)] += 1
            for row in (r for r in unknown if r.synthetic):
                if not self._covered_by_ticket(conn, row):
                    counts[self._insert(conn, row, now, activated, first_run)] += 1
        return counts

    @staticmethod
    def _known_event(conn: sqlite3.Connection, row: SavedMovement) -> Optional[sqlite3.Row]:
        found = conn.execute(
            "SELECT e.* FROM aliases a JOIN events e USING (event_id) WHERE a.source = ? AND a.external_id = ?",
            row.key,
        ).fetchone()
        # El grupo evita confundir filas si la base se reconstruye y repite ids.
        return found or conn.execute(
            "SELECT * FROM events WHERE row_id = ? AND group_key = ?", (row.row_id, row.group)
        ).fetchone()

    @staticmethod
    def _open_synthetics(conn: sqlite3.Connection, row: SavedMovement) -> list[sqlite3.Row]:
        return conn.execute(
            "SELECT * FROM events WHERE synthetic = 1 AND status <> 'MERGED'"
            " AND (group_key = ? OR ticket_key = ?) ORDER BY first_seen_at, rowid",
            (row.group, row.ticket_key),
        ).fetchall()

    def _aggregate_targets(self, conn: sqlite3.Connection, row: SavedMovement) -> list[sqlite3.Row]:
        """Provisionales que este ticket reemplaza: suman su cantidad o comparten la clave estricta."""
        open_events = self._open_synthetics(conn, row)
        same_group = [e for e in open_events if e["group_key"] == row.group]
        if same_group and sum(Decimal(e["quantity"]) for e in same_group) == row.movement.quantity:
            return same_group
        return [e for e in open_events if e["ticket_key"] and e["ticket_key"] == row.ticket_key]

    @staticmethod
    def _covered_by_ticket(conn: sqlite3.Connection, row: SavedMovement) -> bool:
        """Provisional que llega después de un definitivo equivalente: espera su propio ticket."""
        events = conn.execute(
            "SELECT * FROM events WHERE synthetic = 0 AND (group_key = ? OR ticket_key = ?)",
            (row.group, row.ticket_key),
        ).fetchall()
        return any(
            (e["ticket_key"] and e["ticket_key"] == row.ticket_key)
            or Decimal(e["quantity"]) == row.movement.quantity
            for e in events
        )

    @staticmethod
    def _due(row: SavedMovement, first_seen: datetime, now: datetime) -> datetime:
        return first_seen + PROVISIONAL_HOLD if row.synthetic or row.partial else now

    def _insert(
        self, conn: sqlite3.Connection, row: SavedMovement, now: datetime, activated: datetime, first_run: bool
    ) -> str:
        m = row.movement
        before_activation = _movement_execution_day(m) < activated.astimezone(ART_TZ).date() or (
            m.executed_at_precision == "exact" and m.executed_at < activated
        )
        stale = row.created_at < now - MAX_UNSEEN_AGE
        outcome = (
            "baseline" if first_run or before_activation else "stale" if stale else "queued"
        )
        event_id = event_id_for(*row.key)
        conn.execute(
            "INSERT INTO events (event_id, status, row_id, group_key, ticket_key, synthetic, ticker, side,"
            " currency, quantity, price, executed_at, precision, first_seen_at, next_attempt_at)"
            " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                event_id, "PENDING" if outcome == "queued" else "BASELINE", *self._values(row),
                _iso(now), _iso(self._due(row, now, now)),
            ),
        )
        conn.execute("INSERT INTO aliases VALUES (?,?,?)", (*row.key, event_id))
        return outcome

    @staticmethod
    def _values(row: SavedMovement) -> tuple:
        m = row.movement
        return (
            row.row_id, row.group, row.ticket_key, int(row.synthetic), m.ticker, m.movement_type,
            m.currency, str(m.quantity), str(m.price), _iso(m.executed_at), m.executed_at_precision,
        )

    def _refresh(
        self, conn: sqlite3.Connection, event: sqlite3.Row, row: SavedMovement, now: datetime
    ) -> None:
        """Actualiza un evento todavía no enviado con los datos vigentes de su movimiento."""
        next_attempt = event["next_attempt_at"]
        if event["attempts"] == 0:
            due = self._due(row, datetime.fromisoformat(event["first_seen_at"]), now)
            next_attempt = min(next_attempt, _iso(due))
        conn.execute(
            "UPDATE events SET row_id=?, group_key=?, ticket_key=?, synthetic=?, ticker=?, side=?, currency=?,"
            " quantity=?, price=?, executed_at=?, precision=?, next_attempt_at=?"
            " WHERE event_id=? AND status='PENDING'",
            (*self._values(row), next_attempt, event["event_id"]),
        )

    def _reconcile(
        self, conn: sqlite3.Connection, events: list[sqlite3.Row], row: SavedMovement, now: datetime
    ) -> None:
        """Une el ticket definitivo a su(s) provisional(es) sin crear otro evento."""
        closed = [e for e in events if e["status"] != "PENDING"]
        target = (closed or events)[0]
        conn.execute("INSERT OR REPLACE INTO aliases VALUES (?,?,?)", (*row.key, target["event_id"]))
        others = [e for e in events if e["event_id"] != target["event_id"]]
        total = sum(Decimal(e["quantity"]) for e in events)
        if closed and total == row.movement.quantity:
            # Ya salió una parte: las restantes siguen siendo correctas y completan el total.
            conn.executemany(
                "UPDATE events SET synthetic=0, next_attempt_at=MIN(next_attempt_at, ?) WHERE event_id=?",
                [(_iso(now), e["event_id"]) for e in others],
            )
        else:
            conn.executemany(
                "UPDATE events SET status='MERGED' WHERE event_id=? AND status='PENDING'",
                [(e["event_id"],) for e in others],
            )
            conn.executemany("UPDATE events SET synthetic=0 WHERE event_id=?", [(e["event_id"],) for e in others])
        if target["status"] == "PENDING":
            self._refresh(conn, target, row, now)
            return
        conn.execute(
            "UPDATE events SET synthetic=0, row_id=?, ticket_key=? WHERE event_id=?",
            (row.row_id, row.ticket_key, target["event_id"]),
        )
        if target["status"] == "SENT" and total != row.movement.quantity:
            logger.warning(
                "movement_email: %s se envió como provisional con cantidad %s y el definitivo trae %s; no se reenvía",
                target["event_id"], total, row.movement.quantity,
            )

    # ── Envío ──

    def deliver(self, send: Callable[[dict[str, Any]], None], now: datetime) -> dict[str, int]:
        """Envía lo vencido. Ante una falla agenda el reintento y corta la tanda."""
        result = {"sent": 0, "failed": 0}
        with closing(self._connect()) as conn:
            due = conn.execute(
                "SELECT * FROM events WHERE status='PENDING' AND next_attempt_at <= ?"
                " ORDER BY next_attempt_at, rowid LIMIT ?",
                (_iso(now), BATCH_SIZE),
            ).fetchall()
            for event in due:
                try:
                    send(dict(event))
                except Exception as exc:  # noqa: BLE001 - cualquier falla del transporte se reintenta
                    attempts = event["attempts"] + 1
                    wait = min(RETRY_BASE_SECONDS * 2 ** min(attempts - 1, 10), RETRY_MAX_SECONDS)
                    error = _safe_error(exc)
                    with conn:
                        conn.execute(
                            "UPDATE events SET attempts=?, last_error=?, next_attempt_at=? WHERE event_id=?",
                            (attempts, error, _iso(now + timedelta(seconds=wait)), event["event_id"]),
                        )
                    logger.warning(
                        "movement_email: %s falló (intento %d, %s); reintento en %ds",
                        event["event_id"], attempts, error, wait,
                    )
                    result["failed"] += 1
                    break
                with conn:
                    conn.execute(
                        "UPDATE events SET status='SENT', sent_at=?, last_error=NULL, attempts=attempts+1"
                        " WHERE event_id=?",
                        (_iso(now), event["event_id"]),
                    )
                logger.info("movement_email: %s enviado", event["event_id"])
                result["sent"] += 1
        return result


def _safe_error(exc: BaseException) -> str:
    """Tipo y código SMTP; el texto del servidor puede traer direcciones."""
    code = getattr(exc, "smtp_code", None)
    return type(exc).__name__ + (f" {code}" if code else "")


# ─── Correo ───────────────────────────────────────────────────────────────────


def _number(value: str) -> str:
    text = format(Decimal(value), "f")
    return text.rstrip("0").rstrip(".") if "." in text else text


def _when(executed_at: str, precision: str) -> str:
    local = datetime.fromisoformat(executed_at).astimezone(ART_TZ)
    day = local.strftime("%Y-%m-%d")
    if precision == "exact":
        return f"{day} {local:%H:%M} ART"
    if precision == "observed_after":
        return f"{day} (hora no informada; observada {local:%H:%M} ART)"
    return f"{day} (hora no informada)"


def build_message(event: Mapping[str, Any], *, sender: str, recipient: str) -> EmailMessage:
    event_id = event["event_id"]
    msg = EmailMessage()
    msg["Subject"] = f"[Quantia] MOVIMIENTO {event_id}"
    msg["From"] = sender
    msg["To"] = recipient
    msg["Date"] = format_datetime(datetime.now(tz=UTC))
    msg["Message-ID"] = f"<{event_id.lower()}@quantia.invalid>"
    msg["Auto-Submitted"] = "auto-generated"
    msg["X-Quantia-Event-ID"] = event_id
    msg.set_content(
        f"ID: {event_id}\n"
        f"Ticker: {event['ticker']}\n"
        f"Lado: {SIDE_LABEL[event['side']]}\n"
        f"Cantidad: {_number(event['quantity'])}\n"
        f"Precio: {_number(event['price'])}\n"
        f"Moneda: {event['currency']}\n"
        f"Fecha: {_when(event['executed_at'], event['precision'])}\n"
    )
    return msg


def smtp_sender(config: EmailConfig) -> Callable[[Mapping[str, Any]], None]:
    def send(event: Mapping[str, Any]) -> None:
        msg = build_message(event, sender=config.sender, recipient=config.recipient)
        context = ssl.create_default_context()
        if config.port == 465:
            smtp = smtplib.SMTP_SSL(config.host, config.port, timeout=SMTP_TIMEOUT_SECONDS, context=context)
        else:
            smtp = smtplib.SMTP(config.host, config.port, timeout=SMTP_TIMEOUT_SECONDS)
        try:
            if config.port != 465:
                smtp.starttls(context=context)
            smtp.login(config.user, config.password)
            smtp.send_message(msg)
        finally:
            # Sin QUIT: si fallara después de aceptado el mensaje, provocaría un reenvío.
            smtp.close()

    return send


# ─── Tarea del scheduler ──────────────────────────────────────────────────────


async def run_once(
    outbox: Outbox,
    fetch: Callable[[datetime], Any],
    send: Callable[[dict[str, Any]], None],
    now: datetime,
) -> Optional[str]:
    """Un ciclo: leer lo guardado, encolar y enviar. Devuelve el error de lectura, si hubo."""
    read_error = None
    try:
        first_run = outbox.activated_at() is None
        rows = await fetch(now - (BASELINE_WINDOW if first_run else SCAN_WINDOW))
        counts = await asyncio.to_thread(outbox.ingest, rows, now)
        if first_run:
            logger.info(
                "movement_email: activado; %d movimiento(s) previos quedan como historial, sin enviar",
                counts["baseline"],
            )
        elif any(counts.values()):
            logger.info("movement_email: cola %s", counts)
    except Exception as exc:  # noqa: BLE001 - la cola pendiente se envía igual
        read_error = _safe_error(exc)
    # En un hilo, y el hilo anota el resultado: un apagado espera a que termine.
    await asyncio.to_thread(outbox.deliver, send, now)
    return read_error


async def _loop(outbox: Outbox, dsn: str, send: Callable[[dict[str, Any]], None]) -> None:
    last_error = None
    while True:
        try:
            error = await run_once(
                outbox, lambda since: fetch_saved_movements(dsn, since), send, datetime.now(tz=UTC)
            )
        except Exception as exc:  # noqa: BLE001 - nunca debe terminar la tarea
            error = _safe_error(exc)
        if error != last_error:
            if error:
                logger.warning("movement_email: ciclo con error (%s); sigue reintentando", error)
            else:
                logger.info("movement_email: ciclo recuperado")
            last_error = error
        await asyncio.sleep(POLL_SECONDS)


def start_movement_email(dsn: str, env: Mapping[str, str] = os.environ) -> Optional[asyncio.Task]:
    """Crea la tarea si está habilitada y bien configurada. Nunca rompe el arranque."""
    if not is_enabled(env):
        return None
    try:
        config = load_config(env)
        outbox = Outbox(env.get("MOVEMENT_EMAIL_OUTBOX", "").strip() or "/app/secrets/movement_email.db")
    except Exception as exc:  # noqa: BLE001
        detail = str(exc) if isinstance(exc, ValueError) else type(exc).__name__
        logger.error("movement_email: no arranca: %s", detail)
        return None
    logger.info("movement_email: habilitado")
    return asyncio.create_task(_loop(outbox, dsn, smtp_sender(config)), name="movement_email")


# ─── Prueba ficticia ──────────────────────────────────────────────────────────


def _fake(row_id: int, external_id: str, ticker: str, now: datetime) -> SavedMovement:
    return SavedMovement(
        row_id=row_id,
        created_at=now,
        movement=BrokerMovement(
            external_movement_id=external_id, executed_at=now, movement_type="BUY", currency="ARS",
            quantity=Decimal(10), price=Decimal("1234.5"), ticker=ticker, source="prueba",
            raw_payload={}, executed_at_precision="date_only",
        ),
    )


def demo() -> int:
    """Recorre historial, operación nueva, falla, reintento y repetición con transporte simulado."""
    now = datetime.now(tz=UTC)
    mailbox: list[EmailMessage] = []
    failures = [smtplib.SMTPServerDisconnected()]

    def fake_send(event: Mapping[str, Any]) -> None:
        if failures:
            raise failures.pop()
        mailbox.append(build_message(event, sender="quantia@example.com", recipient="asistente@example.com"))

    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "demo.db"
        old, new = _fake(1, "previo", "VIEJO", now), _fake(2, "nuevo", "PRUEBA", now)
        Outbox(path).ingest([old], now)
        Outbox(path).ingest([old, new], now)
        print("falla simulada:", Outbox(path).deliver(fake_send, now))
        later = now + timedelta(seconds=RETRY_BASE_SECONDS)
        print("reintento:     ", Outbox(path).deliver(fake_send, later))
        Outbox(path).ingest([old, new], later)
        print("repetido:      ", Outbox(path).deliver(fake_send, later))
    print(f"\nCorreos simulados: {len(mailbox)} (esperado: 1)\n")
    for msg in mailbox:
        print(msg.as_string())
    return 0 if len(mailbox) == 1 else 1


def send_test() -> int:
    """Envía UN correo real con datos ficticios, usando la configuración del entorno."""
    config = load_config()
    now = datetime.now(tz=UTC)
    event = {
        "event_id": f"QM-PRUEBA-{uuid.uuid4().hex[:8]}", "ticker": "PRUEBA", "side": "BUY", "currency": "ARS",
        "quantity": "10", "price": "1234.5", "executed_at": _iso(now), "precision": "date_only",
    }
    smtp_sender(config)(event)
    print(f"Enviado: [Quantia] MOVIMIENTO {event['event_id']}")
    return 0


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Correo de movimientos de Quantia: pruebas manuales")
    parser.add_argument("comando", choices=["demo", "enviar-prueba-real"],
                        help="demo: simulado, sin red. enviar-prueba-real: manda un correo real ficticio")
    args = parser.parse_args(argv)
    return demo() if args.comando == "demo" else send_test()


if __name__ == "__main__":
    sys.exit(main())
