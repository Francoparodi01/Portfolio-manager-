"""Freeze of the decision rules for a prospective (holdout) evaluation.

Contract v2 (``decision-rules-freeze-v2``). These break the holdout:

1. Code: every ``src`` module reachable by import from the decision entry point
   (``scripts/run_analysis.py``), minus ``EXCLUDED_MODULES``. Those modules are
   reachable but do not feed scores, plans or orders, and each one carries its
   reason. Imports are not followed through an excluded module, so code reached
   only through it (e.g. ``decision_lab/queries``, via the agent tools) is
   outside the contract too.
2. Config: only the ``config/*.json`` files whose name appears literally in
   that code (the files the decision path opens), plus ``EXTRA_CONFIG``.
3. Effective configuration: the environment variables read by that code that
   are not secrets or operational settings, stored as the SHA-256 of their
   value. They are compared only against the production environment (inside
   the container, or when the caller passes ``environ`` explicitly).

These are reported but do not break the holdout:

- Runtime drift: the versions of Python and of the numeric libraries
  (``RUNTIME_PACKAGES``).
- Unclassified environment variables: read by decision code but not listed
  in ``DECISION_ENV`` or ``NON_DECISION_ENV``. Until someone classifies them
  they count as decision variables, and the check lists them.

Not covered, and the check says so: database state, and external models or
data providers. Hashes are taken over LF-normalized bytes, so a Windows CRLF
checkout does not look like a change. v1 manifests are checked against this
contract: files that fall outside it are ignored and listed as
``out_of_contract``.
"""

from __future__ import annotations

import ast
import hashlib
import json
import os
import platform
import re
import subprocess
from datetime import datetime, timezone
from importlib import metadata
from pathlib import Path
from typing import Mapping, Optional

ROOT = Path(__file__).resolve().parents[2]
ENTRY_POINTS = ("scripts/run_analysis.py",)
MANIFEST_PATH = ROOT / "config" / "decision_rules_freeze.json"
VERSION = "decision-rules-freeze-v2"

# Reachable from the entry point, but outside the decision path.
EXCLUDED_MODULES: dict[str, str] = {
    "src/agentic/": (
        "run_analysis solo lo importa para exportar evidencia (--agent-json) despues de "
        "construir el plan; no modifica scores, planner ni ordenes"
    ),
    "src/analysis/unified_audit.py": (
        "run_analysis solo lo usa para la linea de IC del reporte (paso 10), despues de "
        "construir y guardar el plan; arrastra viability_audit y holdout_contract"
    ),
}
# JSON files the decision code opens through a dynamically built path.
EXTRA_CONFIG: tuple[str, ...] = ()

DECISION_ENV = (
    "MULTIUSER_ENABLED",
    "SENTIMENT_ACTIVE_SCORER",
    "SENTIMENT_ACTIVE_TICKER_RETRIEVAL_POLICY",
    "SENTIMENT_FEED_URLS",
    "SENTIMENT_MARKETAUX_BATCH_SIZE",
    "SENTIMENT_MARKETAUX_LIMIT",
    "SENTIMENT_MARKETAUX_LOOKBACK_HOURS",
    "SENTIMENT_MARKETAUX_MIN_MATCH_SCORE",
    "SENTIMENT_YAHOO_MAX_TICKERS",
    "SENTIMENT_YAHOO_TICKERS",
)
NON_DECISION_ENV: dict[str, str] = {
    "HEADLESS": "navegador del scraper",
    "OLLAMA_URL": "direccion del servicio",
    "QEEF_CAPTURE_ENABLED": "captura shadow QEEF",
    "QEEF_CAPTURE_START_AT": "captura shadow QEEF",
    "QEEF_SPOOL_PATH": "captura shadow QEEF",
    "RETRY_ATTEMPTS": "reintentos de red",
    "RETRY_BACKOFF_S": "reintentos de red",
    "SCREENSHOT_DIR": "diagnostico del scraper",
    "SCREENSHOT_ON_FAILURE": "diagnostico del scraper",
    "SENTIMENT_FETCH_CONCURRENCY": "paralelismo de descarga, no cambia que se descarga",
    "TELEGRAM_MFA_TIMEOUT": "espera del codigo MFA",
    "TIMEOUT_MS": "timeouts del scraper",
}
# Credentials, identities and addresses: never hashed or stored.
SECRET_ENV_RE = re.compile(
    r"(KEY|TOKEN|SECRET|PASS|PASSWORD|EMAIL|USER|USERNAME|URL|CHAT_ID)$|^openrouter$"
)
RUNTIME_PACKAGES = (
    "numpy", "pandas", "scipy", "PyPortfolioOpt", "scikit-learn", "statsmodels", "ta", "yfinance",
)
NOT_COVERED = (
    "estado de la base (pesos, calibraciones guardadas)",
    "modelos externos (LLM, proveedores de datos)",
)
_UNSET = "<unset>"


# --------------------------------------------------------------------------- code

def _module_path(root: Path, module: str) -> Optional[Path]:
    base = root.joinpath(*module.split("."))
    for candidate in (base.with_suffix(".py"), base / "__init__.py"):
        if candidate.is_file():
            return candidate
    return None


def _imports(path: Path, root: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8-sig"), filename=str(path))
    package = ".".join(path.relative_to(root).with_suffix("").parts)
    if path.name == "__init__.py":
        package = package.rsplit(".", 1)[0]
    else:
        package = package.rsplit(".", 1)[0] if "." in package else ""
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            if node.level:
                parts = package.split(".") if package else []
                parts = parts[: len(parts) - (node.level - 1)] if node.level > 1 else parts
                base = ".".join(parts + ([node.module] if node.module else []))
            else:
                base = node.module or ""
            found.add(base)
            found.update(f"{base}.{alias.name}" for alias in node.names)
    return {name for name in found if name == "src" or name.startswith("src.")}


def is_excluded(rel: str) -> bool:
    return any(rel.startswith(prefix) for prefix in EXCLUDED_MODULES)


def decision_modules(root: Path = ROOT) -> list[str]:
    """Python files of the decision path (import closure minus exclusions)."""
    pending = [root / entry for entry in ENTRY_POINTS]
    seen: set[Path] = set()
    while pending:
        path = pending.pop()
        if path in seen or not path.is_file():
            continue
        seen.add(path)
        if is_excluded(path.relative_to(root).as_posix()):
            continue  # do not follow imports through an excluded module
        for module in _imports(path, root):
            parts = module.split(".")
            for i in range(1, len(parts) + 1):  # packages' __init__ run on import too
                target = _module_path(root, ".".join(parts[:i]))
                if target is not None and target not in seen:
                    pending.append(target)
    files = {p.relative_to(root).as_posix() for p in seen}
    return sorted(f for f in files if not is_excluded(f))


def _sources(root: Path, modules: list[str]) -> dict[str, str]:
    return {name: (root / name).read_text(encoding="utf-8-sig") for name in modules}


def referenced_config(root: Path, sources: Mapping[str, str]) -> set[str]:
    """config/*.json whose file name the decision code mentions (existing or not)."""
    text = "\n".join(sources.values())
    names = {p.name for p in (root / "config").glob("*.json")}
    names.update(re.findall(r"([A-Za-z0-9_.-]+\.json)", text))
    referenced = {f"config/{n}" for n in names if n in text and n != MANIFEST_PATH.name}
    referenced.update(EXTRA_CONFIG)
    return referenced


def decision_rule_files(root: Path = ROOT) -> list[str]:
    modules = decision_modules(root)
    configs = {c for c in referenced_config(root, _sources(root, modules)) if (root / c).is_file()}
    return sorted(set(modules) | configs)


def file_digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes().replace(b"\r\n", b"\n")).hexdigest()


def current_hashes(root: Path = ROOT) -> dict[str, str]:
    return {name: file_digest(root / name) for name in decision_rule_files(root)}


# ---------------------------------------------------------------- environment

_ENV_HELPER_RE = re.compile(r"(^|[._])env(_(bool|int|float|str|list))?$|_env$", re.I)
_ENV_NAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_]*$")


def env_names_read(sources: Mapping[str, str]) -> set[str]:
    """Names of the environment variables the given code reads by literal name."""
    names: set[str] = set()
    for source in sources.values():
        for node in ast.walk(ast.parse(source)):
            if isinstance(node, ast.Call) and node.args and isinstance(node.args[0], ast.Constant):
                value = node.args[0].value
                func = ast.unparse(node.func)
                if isinstance(value, str) and _ENV_NAME_RE.match(value) and (
                    func.endswith(("getenv", "environ.get")) or _ENV_HELPER_RE.search(func)
                ):
                    names.add(value)
            elif (
                isinstance(node, ast.Subscript)
                and ast.unparse(node.value).endswith("environ")
                and isinstance(node.slice, ast.Constant)
                and isinstance(node.slice.value, str)
            ):
                names.add(node.slice.value)
    return names


def classify_env(names: set[str]) -> dict[str, list[str]]:
    out: dict[str, list[str]] = {"decision": [], "non_decision": [], "secret": [], "unclassified": []}
    for name in sorted(names):
        if name in DECISION_ENV:
            out["decision"].append(name)
        elif name in NON_DECISION_ENV:
            out["non_decision"].append(name)
        elif SECRET_ENV_RE.search(name):
            out["secret"].append(name)
        else:
            out["unclassified"].append(name)
    return out


def contract_env(root: Path = ROOT) -> dict[str, list[str]]:
    return classify_env(env_names_read(_sources(root, decision_modules(root))))


def env_fingerprint(environ: Mapping[str, str], names) -> dict[str, str]:
    return {
        name: (hashlib.sha256(environ[name].encode()).hexdigest() if name in environ else _UNSET)
        for name in sorted(names)
    }


def in_container() -> bool:
    return Path("/.dockerenv").exists()


def runtime_fingerprint() -> dict[str, str]:
    versions = {"python": platform.python_version()}
    for package in RUNTIME_PACKAGES:
        try:
            versions[package] = metadata.version(package)
        except metadata.PackageNotFoundError:
            versions[package] = "<missing>"
    return versions


# ------------------------------------------------------------------- manifest

def _git_commit(root: Path) -> Optional[str]:
    try:
        out = subprocess.run(["git", "rev-parse", "HEAD"], cwd=root, check=True,
                             capture_output=True, text=True, timeout=10)
    except (OSError, subprocess.SubprocessError):
        return None
    return out.stdout.strip() or None


def build_manifest(
    root: Path = ROOT,
    *,
    frozen_at: Optional[datetime] = None,
    note: str = "",
    environ: Optional[Mapping[str, str]] = None,
) -> dict:
    files = current_hashes(root)
    env = contract_env(root)
    environ = os.environ if environ is None else environ
    frozen_at = frozen_at or datetime.now(tz=timezone.utc)
    return {
        "version": VERSION,
        "frozen_at": frozen_at.astimezone(timezone.utc).isoformat(),
        "git_commit": _git_commit(root),
        "entry_points": list(ENTRY_POINTS),
        "files": files,
        "tree_sha256": hashlib.sha256(json.dumps(files, sort_keys=True).encode()).hexdigest(),
        "excluded_modules": dict(EXCLUDED_MODULES),
        "env": env_fingerprint(environ, env["decision"] + env["unclassified"]),
        "env_captured_in": "container" if in_container() else "local",
        "env_unclassified": env["unclassified"],
        "runtime": runtime_fingerprint(),
        "not_covered": list(NOT_COVERED),
        "note": note,
    }


def load_manifest(path: Path = MANIFEST_PATH) -> Optional[dict]:
    if not path.is_file():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def _out_of_contract(name: str, root: Path, referenced: set[str], now: Mapping[str, str]) -> bool:
    """Frozen file that the v2 contract no longer covers (excluded, unread or unreachable).

    A file that still exists but is no longer reachable left the decision path; the
    importer that dropped it shows up as changed. Only a deleted file counts as removed.
    """
    if is_excluded(name):
        return True
    if name.startswith("config/") and name.endswith(".json") and name not in referenced:
        return True
    return name not in now and (root / name).is_file()


def check_manifest(
    manifest: dict,
    root: Path = ROOT,
    *,
    environ: Optional[Mapping[str, str]] = None,
    check_env: bool = True,
) -> dict:
    """Compare the manifest with the current tree (and environment, if production).

    ``environ=None`` means automatic: the process environment is used only inside a
    container. Outside one, or with ``check_env=False``, the environment is reported
    as NOT_CHECKED.
    """
    modules = decision_modules(root)
    sources = _sources(root, modules)
    referenced = referenced_config(root, sources)
    now = current_hashes(root)
    frozen_all = manifest.get("files") or {}
    out_of_contract = sorted(k for k in frozen_all if _out_of_contract(k, root, referenced, now))
    frozen = {k: v for k, v in frozen_all.items() if k not in out_of_contract}
    changed = sorted(k for k in frozen.keys() & now.keys() if frozen[k] != now[k])
    added = sorted(now.keys() - frozen.keys())
    removed = sorted(frozen.keys() - now.keys())

    env_now = classify_env(env_names_read(sources))
    if not check_env:
        environ = None
    elif environ is None and in_container():
        environ = os.environ
    frozen_env = manifest.get("env")
    env_changed: list[str] = []
    if frozen_env is None:
        env_status = "NOT_IN_MANIFEST"
    elif environ is None:
        env_status = "NOT_CHECKED"
    else:
        current_env = env_fingerprint(environ, frozen_env.keys())
        env_changed = sorted(k for k in frozen_env if frozen_env[k] != current_env[k])
        env_status = "CHANGED" if env_changed else "OK"

    runtime_drift: list[str] = []
    frozen_runtime = manifest.get("runtime")
    if frozen_runtime and environ is not None:
        current_runtime = runtime_fingerprint()
        runtime_drift = sorted(
            f"{k}: {frozen_runtime[k]} -> {current_runtime.get(k, '<missing>')}"
            for k in frozen_runtime
            if frozen_runtime[k] != current_runtime.get(k, "<missing>")
        )

    broken = changed or added or removed or env_changed
    return {
        "status": "FREEZE_BROKEN" if broken else "FROZEN_OK",
        "contract": VERSION,
        "manifest_version": manifest.get("version"),
        "frozen_at": manifest.get("frozen_at"),
        "changed": changed,
        "added": added,
        "removed": removed,
        "env_status": env_status,
        "env_changed": env_changed,
        "env_unclassified": env_now["unclassified"],
        "runtime_drift": runtime_drift,
        "out_of_contract": out_of_contract,
    }


def freeze_note(check: dict) -> str:
    if check["status"] == "FROZEN_OK":
        note = "reglas intactas desde el congelamiento"
        if check.get("runtime_drift"):
            note += f" (aviso: cambiaron versiones de librerias: {', '.join(check['runtime_drift'][:2])})"
        return note
    touched = (
        check["changed"] + check["added"] + check["removed"]
        + [f"env:{name}" for name in check.get("env_changed", [])]
    )
    return (
        f"REGLAS MODIFICADAS despues del congelamiento ({len(touched)} cambios: "
        + ", ".join(touched[:3])
        + ("..." if len(touched) > 3 else "")
        + "): la cohorte prospectiva deja de ser un holdout limpio"
    )
