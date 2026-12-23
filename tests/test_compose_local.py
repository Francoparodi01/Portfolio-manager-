"""El compose tiene que describir la base que corre y no abrir puertos a la red."""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _text(name):
    return (ROOT / name).read_text(encoding="utf-8")


def test_no_port_is_published_on_every_interface():
    ports = re.findall(r'^\s+- "(\S*:\d+|\S*:\$\{MONITOR_API_PORT:-8010\})"$', _text("docker-compose.yml"), re.M)

    assert len(ports) == 3, ports
    assert all(p.startswith(("127.0.0.1:", "${MONITOR_BIND_ADDRESS:-127.0.0.1}:")) for p in ports), ports


def test_override_keeps_the_production_database():
    override = _text("docker-compose.override.yml")

    assert re.search(r"^    image: postgres@sha256:[0-9a-f]{64}$", override, re.M)
    assert "    name: cocos_copilot_local_postgres_data\n    external: true\n" in override
