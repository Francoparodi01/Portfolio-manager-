"""Fixtures compartidos de la suite."""
import sys

import pytest


@pytest.fixture(autouse=True)
def _optimizer_core_overrides_do_not_leak():
    """La fachada src.analysis.optimizer copia sus monkeypatches al core congelado
    (_sync_core_overrides) y monkeypatch solo deshace los de la fachada. Al terminar
    cada test (después de que monkeypatch restaura la fachada) se vuelve a sincronizar,
    así el core recupera las funciones originales y nada se filtra al test siguiente."""
    yield
    facade = sys.modules.get("src.analysis.optimizer")
    if facade is not None:
        facade._sync_core_overrides()
