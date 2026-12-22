"""Guardia 07/12/2026: el deploy del parser v3 abortó en `freeze_decision_rules.py --check`.

La fase 1 (breaker) metió el handler LOG_FILE dentro de src/core/logger.py, que está en el
freeze de reglas de decisión -> FREEZE_BROKEN (changed: src/core/logger.py) -> el .bat de la
fase 2 cortó antes de `docker compose up` y el scheduler siguió con el parser viejo.
"""

import logging

from src.analysis.rules_freeze import check_manifest, load_manifest
from src.core.log_file import attach_log_file
from src.core.logger import get_logger


def test_decision_rules_freeze_is_intact():
    manifest = load_manifest()
    assert manifest is not None
    result = check_manifest(manifest, check_env=False)
    assert result["changed"] == [] and result["added"] == [] and result["removed"] == []
    assert result["status"] == "FROZEN_OK"


def test_attach_log_file_writes_and_is_idempotent(tmp_path, monkeypatch):
    log_path = tmp_path / "sched" / "scheduler.log"
    monkeypatch.setenv("LOG_FILE", str(log_path))
    root = logging.getLogger()
    get_logger("oncall.test")
    before = list(root.handlers)
    try:
        h1 = attach_log_file()
        h2 = attach_log_file()
        assert h1 is not None and h1 is h2
        assert sum(1 for h in root.handlers if h is h1) == 1
        get_logger("oncall.test").warning("token=abc123 visible")
        h1.flush()
        text = log_path.read_text(encoding="utf-8")
        assert "oncall.test" in text and "visible" in text
        assert "abc123" not in text  # misma redacción de secretos que stderr
    finally:
        for h in list(root.handlers):
            if h not in before:
                root.removeHandler(h)
                h.close()


def test_attach_log_file_is_noop_without_env(monkeypatch):
    monkeypatch.delenv("LOG_FILE", raising=False)
    assert attach_log_file() is None
