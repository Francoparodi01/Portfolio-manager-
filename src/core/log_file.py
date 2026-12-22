"""src/core/log_file.py — copia opcional del logging a archivo (LOG_FILE).

Vive fuera de src/core/logger.py a propósito: logger.py está en el freeze de reglas de
decisión (config/decision_rules_freeze.json) y cualquier cambio ahí rompe
`freeze_decision_rules.py --check`. Este módulo lo importa solo el entrypoint del
scheduler, que no es un módulo de decisión.

Deja los logs del scheduler en el host (logs/scheduler/), legibles por el agente de
guardia sin acceso a `docker logs`. Los subprocesos (scripts/run_analysis.py, etc.)
no lo llaman: siguen escribiendo solo a stderr, como antes del 07/12.
"""
from __future__ import annotations

import logging
import os
import sys
from logging.handlers import RotatingFileHandler

_MARK = "_quantia_log_file"


def attach_log_file(path: str | None = None) -> logging.Handler | None:
    """Agrega un RotatingFileHandler al root logger si LOG_FILE (o `path`) está definido.

    Idempotente. Llamar después del primer get_logger(): get_logger limpia los handlers
    del root la primera vez que configura el logging.
    """
    log_file = path if path is not None else os.getenv("LOG_FILE")
    if not log_file:
        return None
    root = logging.getLogger()
    for existing in root.handlers:
        if getattr(existing, _MARK, False):
            return existing
    try:
        os.makedirs(os.path.dirname(log_file) or ".", exist_ok=True)
        handler = RotatingFileHandler(
            log_file, maxBytes=10 * 1024 * 1024, backupCount=5, encoding="utf-8"
        )
    except OSError as exc:  # sin archivo seguimos con stderr
        sys.stderr.write(f"LOG_FILE {log_file} no disponible: {exc}\n")
        return None
    formatter = next((h.formatter for h in root.handlers if h.formatter is not None), None)
    if formatter is None:
        from src.core.logger import RedactingFormatter

        formatter = RedactingFormatter("%(asctime)s [%(levelname)s] %(name)s — %(message)s")
    handler.setFormatter(formatter)
    setattr(handler, _MARK, True)
    root.addHandler(handler)
    return handler
