"""Las imágenes instalan versiones exactas: un build sin caché no puede cambiar librerías."""

import re
from pathlib import Path

import pytest
from packaging.requirements import Requirement
from packaging.utils import canonicalize_name

ROOT = Path(__file__).resolve().parents[1]
REQUIREMENTS = ("requirements.txt", "requirements-analytics.txt", "requirements-agent.txt")


def _requirements(name):
    lines = (line.split("#")[0].strip() for line in (ROOT / name).read_text(encoding="utf-8").splitlines())
    return [Requirement(line) for line in lines if line]


def _pins():
    pins = {}
    for req in _requirements("constraints.txt"):
        (spec,) = req.specifier
        assert spec.operator == "==" and "*" not in spec.version, req
        pins[canonicalize_name(req.name)] = spec.version
    return pins


@pytest.mark.parametrize("name", REQUIREMENTS)
def test_every_requirement_has_an_exact_pin_inside_its_range(name):
    pins = _pins()
    for req in _requirements(name):
        version = pins.get(canonicalize_name(req.name))
        assert version is not None, f"{req.name} no está en constraints.txt"
        assert req.specifier.contains(version, prereleases=True), f"{req} no admite {version}"


@pytest.mark.parametrize("name", ("Dockerfile", "Dockerfile.api"))
def test_images_pin_base_and_every_pip_install(name):
    text = (ROOT / name).read_text(encoding="utf-8")
    assert re.search(r"^FROM python:3\.12-slim@sha256:[0-9a-f]{64}$", text, re.M)
    installs = [line for line in text.splitlines() if "pip install" in line]
    assert installs and all("-c constraints.txt" in line for line in installs)
    assert text.index("constraints.txt ./") < text.index("pip install")
