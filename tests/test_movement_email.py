"""Correo de movimientos ejecutados: cola, ID estable, historial, reintentos. Nunca usa red."""
from __future__ import annotations

import asyncio
import json
import os
import re
import signal
import smtplib
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from src.collector.broker_movements import BrokerMovement, broker_movements_from_cocos_payloads
from src.scheduler import movement_email as me

UTC = timezone.utc
T0 = datetime(2026, 12, 15, 14, 0, tzinfo=UTC)  # 11:00 ART
ROOT = Path(__file__).resolve().parents[1]


def saved(row_id, external_id, *, qty=10, price=100, side="BUY", ticker="NU", created=T0,
          day="2026-12-15", precision="date_only", raw=None):
    return me.saved_movement_from_row({
        "id": row_id, "source": "cocos_movements", "external_movement_id": external_id,
        "executed_at": datetime.fromisoformat(f"{day}T00:00:00-03:00"), "executed_at_precision": precision,
        "movement_type": side, "currency": "ARS", "quantity": Decimal(str(qty)), "price": Decimal(str(price)),
        "ticker": ticker, "settlement_date": None, "raw_payload": json.dumps(raw or {}), "created_at": created,
    })


class Mailbox:
    """Transporte simulado; `fail` es la cantidad de envíos que fallan antes de andar."""

    def __init__(self, fail=0):
        self.messages, self.fail = [], fail

    def __call__(self, event):
        if self.fail:
            self.fail -= 1
            raise smtplib.SMTPServerDisconnected("caido")
        self.messages.append(me.build_message(event, sender="from@example.com", recipient="to@example.com"))

    @property
    def ids(self):
        return [m["X-Quantia-Event-ID"] for m in self.messages]


@pytest.fixture
def path(tmp_path):
    """Cola ya activada, sin historial."""
    me.Outbox(tmp_path / "q.db").ingest([], T0)
    return tmp_path / "q.db"


def cycle(path, rows, box, now):
    """Un ciclo con una instancia nueva: equivale a un reinicio entre ciclo y ciclo."""
    outbox = me.Outbox(path)
    counts = outbox.ingest(rows, now)
    outbox.deliver(box, now)
    return counts


def test_new_operation_sends_one_email_with_only_the_agreed_fields(path):
    box = Mailbox()
    cycle(path, [saved(1, "900000001", qty="9.00000000", price="1234.5678", side="SELL", ticker="YPFD",
                       raw={"balance": 987654, "id_account": 555555})], box, T0)

    (msg,) = box.messages
    event_id = msg["X-Quantia-Event-ID"]
    assert re.fullmatch(r"QM-[0-9a-f]{16}", event_id)
    assert msg["Subject"] == f"[Quantia] MOVIMIENTO {event_id}"
    assert (msg["From"], msg["To"]) == ("from@example.com", "to@example.com")
    assert msg.get_content().splitlines() == [
        f"ID: {event_id}", "Ticker: YPFD", "Lado: VENTA", "Cantidad: 9", "Precio: 1234.5678",
        "Moneda: ARS", "Fecha: 2026-12-15 (hora no informada)",
    ]
    assert "987654" not in msg.as_string() and "555555" not in msg.as_string()


def test_repeated_and_restarted_syncs_do_not_send_again(path):
    box, row = Mailbox(), saved(1, "T1")
    for minute in range(5):
        cycle(path, [row], box, T0 + timedelta(minutes=minute))
    assert len(box.messages) == 1


def test_existing_history_is_never_sent(tmp_path):
    path, box = tmp_path / "q.db", Mailbox()
    history = [saved(1, "T1"), saved(2, "T2", side="SELL")]
    assert cycle(path, history, box, T0)["baseline"] == 2
    cycle(path, history, box, T0 + timedelta(hours=1))
    # Operación anterior a la activación que Cocos recién muestra después.
    late = saved(3, "T3", day="2026-12-10", created=T0 + timedelta(hours=1))
    cycle(path, [*history, late], box, T0 + timedelta(hours=1))
    assert box.messages == []
    cycle(path, [*history, late, saved(4, "T4")], box, T0 + timedelta(hours=2))
    assert len(box.messages) == 1


def test_movements_saved_long_ago_while_disabled_are_not_sent(path):
    box, now = Mailbox(), T0 + timedelta(days=6)
    rows = [saved(1, "T1", day="2026-12-16", created=T0 + timedelta(days=1)),
            saved(2, "T2", day="2026-12-21", created=now)]
    assert cycle(path, rows, box, now) == {"queued": 1, "baseline": 0, "reconciled": 0, "stale": 1}
    assert len(box.messages) == 1


def test_failure_is_kept_and_retried_with_backoff_and_same_id(path):
    box, row = Mailbox(fail=2), saved(1, "T1")
    cycle(path, [row], box, T0)
    (event,) = me.Outbox(path).events()
    assert (event["status"], event["attempts"], event["last_error"]) == ("PENDING", 1, "SMTPServerDisconnected")
    cycle(path, [row], box, T0 + timedelta(seconds=59))
    assert box.fail == 1  # todavía no vencía
    cycle(path, [row], box, T0 + timedelta(seconds=60))
    cycle(path, [row], box, T0 + timedelta(seconds=179))
    assert (box.fail, box.messages) == (0, [])  # segunda espera: 120 s
    cycle(path, [row], box, T0 + timedelta(seconds=180))
    cycle(path, [row], box, T0 + timedelta(hours=5))
    assert box.ids == [event["event_id"]]


def test_crash_after_smtp_accepts_repeats_the_same_id(path):
    class Killed(BaseException):
        pass

    box = Mailbox()

    def accepted_then_killed(event):
        box(event)
        raise Killed

    outbox = me.Outbox(path)
    outbox.ingest([saved(1, "T1")], T0)
    with pytest.raises(Killed):
        outbox.deliver(accepted_then_killed, T0)
    cycle(path, [saved(1, "T1")], box, T0 + timedelta(minutes=1))
    assert len(box.ids) == 2 and len(set(box.ids)) == 1
    assert box.messages[0]["Message-ID"] == box.messages[1]["Message-ID"]


SYN = "synthetic:2026-12-15:NU:BUY:aaa"
LATER = T0 + timedelta(minutes=10)
AFTER_HOLD = T0 + timedelta(minutes=31)


def test_definitive_within_hold_sends_once_with_definitive_data(path):
    box = Mailbox()
    cycle(path, [saved(1, SYN, price=100)], box, T0)
    assert box.messages == []
    cycle(path, [saved(1, "T1", price=101)], box, LATER)  # misma fila, renombrada
    cycle(path, [saved(1, "T1", price=101), saved(2, SYN)], box, AFTER_HOLD)  # Cocos repite el provisional
    assert box.ids == [me.event_id_for("cocos_movements", SYN)]
    assert "Precio: 101\n" in box.messages[0].get_content()


@pytest.mark.parametrize("definitive_row", [1, 7])
def test_definitive_after_provisional_was_sent_does_not_send_again(path, definitive_row):
    box = Mailbox()
    cycle(path, [saved(1, SYN)], box, T0)
    cycle(path, [saved(1, SYN)], box, AFTER_HOLD)
    assert len(box.messages) == 1
    rows = [saved(definitive_row, "T1")] + ([saved(1, SYN)] if definitive_row != 1 else [])
    for hours in (1, 2):
        cycle(path, rows, box, T0 + timedelta(hours=hours))
    assert len(box.messages) == 1


def test_one_ticket_for_several_provisionals(path):
    parts = [saved(1, SYN, qty=3), saved(2, SYN + "b", qty=5)]
    box = Mailbox()
    cycle(path, parts, box, T0)
    cycle(path, [*parts, saved(3, "T1", qty=8)], box, LATER)
    cycle(path, [*parts, saved(3, "T1", qty=8)], box, AFTER_HOLD)
    assert len(box.messages) == 1 and "Cantidad: 8\n" in box.messages[0].get_content()


def test_one_ticket_after_several_provisionals_were_sent(path):
    parts = [saved(1, SYN, qty=3), saved(2, SYN + "b", qty=5)]
    box = Mailbox()
    cycle(path, parts, box, T0)
    cycle(path, parts, box, AFTER_HOLD)
    cycle(path, [*parts, saved(3, "T1", qty=8)], box, T0 + timedelta(hours=1))
    assert len(box.messages) == 2


def test_ticket_does_not_consume_the_provisional_of_another_operation(path):
    box = Mailbox()
    parts = [saved(1, SYN, qty=3), saved(2, SYN + "b", qty=5)]
    cycle(path, parts, box, T0)
    cycle(path, [*parts, saved(3, "T3", qty=3)], box, LATER)
    cycle(path, [*parts, saved(3, "T3", qty=3), saved(4, "T5", qty=5)], box, T0 + timedelta(minutes=20))
    assert sorted(re.search(r"Cantidad: (\d+)", m.get_content())[1] for m in box.messages) == ["3", "5"]


def test_placeholder_with_other_quantity_follows_the_fills_rule(path):
    raw = {"id_instrument": 2129, "label": "Compra"}
    ticket = {**raw, "id_ticket": "900000002", "has_ticket_pdf": True, "description": "Compra"}
    box = Mailbox()
    cycle(path, [saved(1, SYN, qty=3, raw=raw)], box, T0)
    cycle(path, [saved(1, SYN, qty=3, raw=raw), saved(2, "900000002", qty=4, raw=ticket)], box, LATER)
    cycle(path, [saved(1, SYN, qty=3, raw=raw), saved(2, "900000002", qty=4, raw=ticket)], box, AFTER_HOLD)
    assert len(box.messages) == 1 and "Cantidad: 4\n" in box.messages[0].get_content()


def test_two_equal_tickets_are_two_operations(path):
    box = Mailbox()
    cycle(path, [saved(1, "T1"), saved(2, "T2")], box, T0)
    assert len(set(box.ids)) == 2


def test_partial_execution_waits_for_the_total(path):
    box = Mailbox()
    cycle(path, [saved(1, "T1", qty=3, raw={"quantity": {"executed": 3, "total": 9}})], box, T0)
    assert box.messages == []
    cycle(path, [saved(1, "T1", qty=9, raw={"quantity": {"executed": 9, "total": 9}})], box, LATER)
    assert "Cantidad: 9\n" in box.messages[0].get_content()


def test_rows_without_an_executed_trade_are_ignored():
    assert saved(1, "D1", side="DEPOSIT") is None
    assert saved(1, "D1", qty=0) is None
    assert saved(1, "D1", ticker="") is None


ENV = {"MOVEMENT_EMAIL_FROM": "from@example.com", "MOVEMENT_EMAIL_TO": "to@example.com",
       "MOVEMENT_EMAIL_SMTP_PASSWORD": "clave-secreta"}


def test_disabled_by_default_and_never_breaks_startup(tmp_path, caplog):
    queue = tmp_path / "q.db"
    assert me.start_movement_email("postgresql://x", {**ENV, "MOVEMENT_EMAIL_OUTBOX": str(queue)}) is None
    assert me.start_movement_email("postgresql://x", {
        "MOVEMENT_EMAIL_ENABLED": "true", "MOVEMENT_EMAIL_SMTP_PASSWORD": "clave-secreta",
        "MOVEMENT_EMAIL_FROM": "no-es-direccion", "MOVEMENT_EMAIL_OUTBOX": str(queue)}) is None
    assert not queue.exists()
    assert "MOVEMENT_EMAIL_TO" in caplog.text
    assert "clave-secreta" not in caplog.text and "no-es-direccion" not in caplog.text


def test_password_file_and_repr_do_not_leak(tmp_path):
    secret = tmp_path / "clave"
    secret.write_text("de-archivo\n", encoding="utf-8")
    env = {k: v for k, v in ENV.items() if "PASSWORD" not in k}
    config = me.load_config({**env, "MOVEMENT_EMAIL_SMTP_PASSWORD_FILE": str(secret)})
    assert (config.password, config.user, config.port) == ("de-archivo", "from@example.com", 465)
    assert "de-archivo" not in repr(config) and "example.com" not in repr(config)


def test_smtp_transport_logs_in_and_sends_one_message(monkeypatch):
    calls = []

    class FakeSMTP:
        def __init__(self, host, port, **kw):
            calls.append((host, port, kw["timeout"]))

        def login(self, user, password):
            calls.append((user, password))

        def send_message(self, msg):
            calls.append(msg["To"])

        def close(self):
            calls.append("close")

    monkeypatch.setattr(me.smtplib, "SMTP_SSL", FakeSMTP)
    me.smtp_sender(me.load_config(ENV))({
        "event_id": "QM-x", "ticker": "NU", "side": "BUY", "currency": "ARS", "quantity": "1", "price": "2",
        "executed_at": T0.isoformat(), "precision": "exact"})
    assert calls == [("smtp.gmail.com", 465, 20), ("from@example.com", "clave-secreta"), "to@example.com", "close"]


def test_database_failure_still_delivers_the_queue(path):
    box, outbox = Mailbox(), me.Outbox(path)
    outbox.ingest([saved(1, "T1")], T0)

    async def down(since):
        raise ConnectionRefusedError

    assert asyncio.run(me.run_once(outbox, down, box, T0)) == "ConnectionRefusedError"
    assert len(box.messages) == 1


def test_slow_smtp_does_not_block_the_event_loop(path):
    import time

    me.Outbox(path).ingest([saved(1, "T1")], T0)

    async def nothing(since):
        return []

    async def run():
        ticks = 0
        task = asyncio.create_task(me.run_once(me.Outbox(path), nothing, lambda e: time.sleep(0.5), T0))
        while not task.done():
            await asyncio.sleep(0.01)
            ticks += 1
        return ticks

    assert asyncio.run(run()) > 20


@pytest.mark.parametrize("enabled", [False, True])
def test_scheduler_starts_and_stops_the_task_only_when_enabled(monkeypatch, enabled):
    from src.scheduler import runner

    class FakeScheduler:
        def __init__(self, **kw): pass
        def add_job(self, *a, **kw): pass
        def start(self): pass
        def shutdown(self, **kw): pass

    tasks = []

    def fake_start(dsn):
        if enabled:
            tasks.append(asyncio.create_task(asyncio.sleep(60)))
            return tasks[0]

    async def noop(*a, **kw):
        pass

    monkeypatch.setattr(runner, "AsyncIOScheduler", FakeScheduler)
    monkeypatch.setattr(runner, "_scheduler_heartbeat_loop", noop)
    monkeypatch.setattr(runner, "start_intraday_loops", noop)
    monkeypatch.setattr(runner, "stop_intraday_loops", noop)
    monkeypatch.setattr(me, "start_movement_email", fake_start)

    async def run():
        asyncio.get_running_loop().call_later(0.1, os.kill, os.getpid(), signal.SIGTERM)
        await asyncio.wait_for(runner._scheduler_main(), 5)
        await asyncio.sleep(0)

    asyncio.run(run())
    assert [t.cancelled() for t in tasks] == ([True] if enabled else [])


# ── PostgreSQL descartable: QUANTIA_TEST_PG_DSN (nunca la base operativa) ──

PG_DSN = os.getenv("QUANTIA_TEST_PG_DSN")


def _table(name):
    sql = (ROOT / "init.sql").read_text(encoding="utf-8")
    return re.search(rf"CREATE TABLE IF NOT EXISTS {name} \(.*?\n\);", sql, re.S)[0]


def _ticker_row(**kw):
    return {"execution_date": "2026-12-15", "settlement_date": "2026-12-15", "id_currency": "ARS",
            "id_instrument": 7, "instrument_code": "NU", "label": "Compra", "quantity": 9, "price": 100,
            "amount": 900, **kw}


@pytest.mark.skipif(not PG_DSN, reason="requiere QUANTIA_TEST_PG_DSN descartable")
def test_postgres_real_save_path_and_signals(tmp_path):
    import asyncpg
    from src.collector.db import PortfolioDatabase

    schema = f"movement_email_{uuid.uuid4().hex[:8]}"
    dsn = f"{PG_DSN}{'&' if '?' in PG_DSN else '?'}search_path={schema}"

    async def run():
        admin = await asyncpg.connect(dsn)
        db = PortfolioDatabase(dsn)
        box, outbox, now = Mailbox(), me.Outbox(tmp_path / "q.db"), datetime.now(tz=UTC)
        today = now.astimezone(me.ART_TZ).date().isoformat()

        async def sync(now, *rows):
            rows = [{**r, "execution_date": today, "settlement_date": today} for r in rows]
            await db.save_broker_movements(broker_movements_from_cocos_payloads([{"tickerMovements": rows}]))
            assert await me.run_once(outbox, lambda s: me.fetch_saved_movements(dsn, s), box, now) is None

        try:
            await admin.execute(f"CREATE SCHEMA {schema}")
            for name in ("portfolio_snapshots", "positions", "broker_fills", "broker_movements"):
                await admin.execute(re.sub(r"REFERENCES [^,\n]*", "", _table(name)))
            await admin.execute("CREATE TABLE decision_log (ticker text, decision text, decided_at timestamptz)")
            await db.connect()

            history = _ticker_row(id_ticket="1", instrument_code="AMD")
            await sync(now, history)
            # Señales BUY/SELL sin movimiento ejecutado: no hay correo.
            await admin.execute("INSERT INTO decision_log VALUES ('NU','BUY',now()),('AMD','SELL',now())")
            await sync(now, history)
            assert box.messages == []

            provisional = _ticker_row()
            await sync(now, history, provisional)
            assert box.messages == []  # provisional en espera
            ticket = _ticker_row(id_ticket="2", description="Compra", has_ticket_pdf=True)
            await sync(now, history, ticket)  # save_broker_movements renombra la fila
            await sync(now + timedelta(hours=1), history, ticket, provisional)
            assert len(box.messages) == 1
            assert await admin.fetchval("SELECT count(*) FROM broker_movements WHERE ticker='NU'") == 2

            # Ya enviado como provisional; el ticket llega después y con otra fila.
            await sync(now, history, ticket, _ticker_row(instrument_code="MU"))
            later = now + timedelta(hours=1)
            await sync(later, history, ticket, _ticker_row(instrument_code="MU"))
            await sync(later, history, ticket, _ticker_row(instrument_code="MU", id_ticket="3", price=101, amount=909))
            assert len(box.messages) == 2 and len(set(box.ids)) == 2
        finally:
            await db.close()
            await admin.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
            await admin.close()

    asyncio.run(run())
