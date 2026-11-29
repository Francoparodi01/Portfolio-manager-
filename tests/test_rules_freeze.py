import json

import pytest

from src.analysis import rules_freeze
from src.analysis.rules_freeze import (
    build_manifest,
    check_manifest,
    contract_env,
    decision_rule_files,
    freeze_note,
)


def _repo(tmp_path):
    (tmp_path / "scripts").mkdir()
    (tmp_path / "config").mkdir()
    (tmp_path / "src" / "analysis").mkdir(parents=True)
    (tmp_path / "src" / "agentic").mkdir()
    (tmp_path / "src" / "__init__.py").write_text("")
    (tmp_path / "src" / "analysis" / "__init__.py").write_text("")
    (tmp_path / "src" / "analysis" / "engine.py").write_text(
        "import os\n"
        "from .weights import W\n"
        "POLICY = 'config/policy.json'\n"
        "SCORER = os.getenv('SENTIMENT_ACTIVE_SCORER', 'rss')\n"
        "TOKEN = os.environ.get('TELEGRAM_BOT_TOKEN')\n"
        "TIMEOUT = os.getenv('TIMEOUT_MS')\n"
    )
    (tmp_path / "src" / "analysis" / "weights.py").write_text("W = 1\n")
    (tmp_path / "src" / "analysis" / "viability_audit.py").write_text("X = 1\n")
    (tmp_path / "src" / "analysis" / "agent_only.py").write_text("Y = 1\n")
    (tmp_path / "src" / "agentic" / "__init__.py").write_text("from src.analysis.agent_only import Y\n")
    (tmp_path / "src" / "agentic" / "export.py").write_text("Z = 1\n")
    (tmp_path / "scripts" / "run_analysis.py").write_text(
        "def main():\n"
        "    from src.analysis.engine import W\n"
        "    from src.agentic.export import Z\n"
    )
    (tmp_path / "config" / "policy.json").write_text(json.dumps({"min": 0.08}))
    (tmp_path / "config" / "fund_shadow.json").write_text(json.dumps({"risk": 0.01}))
    return tmp_path


PROD_ENV = {"SENTIMENT_ACTIVE_SCORER": "finbert", "TELEGRAM_BOT_TOKEN": "t1", "TIMEOUT_MS": "1000"}


def test_rules_are_the_import_closure_without_excluded_modules(tmp_path):
    root = _repo(tmp_path)
    files = decision_rule_files(root)
    assert "src/analysis/weights.py" in files  # relative import, inside a function
    assert "config/policy.json" in files  # opened by decision code
    assert "config/fund_shadow.json" not in files  # in config/, never read by decisions
    assert "src/analysis/viability_audit.py" not in files  # audits are not rules
    assert not any(f.startswith("src/agentic/") for f in files)  # evidence export only
    assert "src/analysis/agent_only.py" not in files  # reached only through the agent


def test_freeze_check_ignores_crlf_but_detects_rule_changes(tmp_path):
    root = _repo(tmp_path)
    manifest = build_manifest(root, environ=PROD_ENV)
    weights = root / "src" / "analysis" / "weights.py"
    weights.write_bytes(b"W = 1\r\n")  # Windows checkout of the same content
    assert check_manifest(manifest, root, environ=PROD_ENV)["status"] == "FROZEN_OK"
    weights.write_text("W = 2\n")
    result = check_manifest(manifest, root, environ=PROD_ENV)
    assert result["status"] == "FREEZE_BROKEN"
    assert result["changed"] == ["src/analysis/weights.py"]
    assert "REGLAS MODIFICADAS" in freeze_note(result)


def test_descriptive_changes_do_not_break_the_freeze(tmp_path):
    root = _repo(tmp_path)
    manifest = build_manifest(root, environ=PROD_ENV)
    (root / "config" / "sector_rotation.json").write_text("{}")  # new descriptive feature
    (root / "config" / "fund_shadow.json").write_text(json.dumps({"risk": 0.02}))
    (root / "src" / "agentic" / "export.py").write_text("Z = 2\n")  # agent security fix
    (root / "src" / "analysis" / "agent_only.py").write_text("Y = 2\n")
    assert check_manifest(manifest, root, environ=PROD_ENV)["status"] == "FROZEN_OK"


def test_v1_manifest_is_checked_against_the_v2_contract(tmp_path):
    root = _repo(tmp_path)
    v1_files = {
        name: rules_freeze.file_digest(root / name)
        for name in ("src/analysis/engine.py", "src/analysis/weights.py", "src/analysis/__init__.py",
                     "src/__init__.py", "scripts/run_analysis.py", "config/policy.json",
                     "config/fund_shadow.json", "src/agentic/__init__.py", "src/agentic/export.py",
                     "src/analysis/agent_only.py")
    }
    v1 = {"version": "decision-rules-freeze-v1", "frozen_at": "2026-11-27T12:00:00+00:00", "files": v1_files}
    result = check_manifest(v1, root, environ=PROD_ENV)
    assert result["status"] == "FROZEN_OK"
    assert result["env_status"] == "NOT_IN_MANIFEST"
    assert result["out_of_contract"] == [
        "config/fund_shadow.json", "src/agentic/__init__.py", "src/agentic/export.py",
        "src/analysis/agent_only.py",
    ]


def test_deleting_a_decision_file_breaks_the_freeze(tmp_path):
    root = _repo(tmp_path)
    manifest = build_manifest(root, environ=PROD_ENV)
    (root / "src" / "analysis" / "weights.py").unlink()
    result = check_manifest(manifest, root, environ=PROD_ENV)
    assert result["status"] == "FREEZE_BROKEN"
    assert result["removed"] == ["src/analysis/weights.py"]


def test_decision_env_is_hashed_secrets_and_operational_are_not_stored(tmp_path):
    root = _repo(tmp_path)
    env = contract_env(root)
    assert env["decision"] == ["SENTIMENT_ACTIVE_SCORER"]
    assert env["secret"] == ["TELEGRAM_BOT_TOKEN"]
    assert env["non_decision"] == ["TIMEOUT_MS"]
    manifest = build_manifest(root, environ=PROD_ENV)
    assert list(manifest["env"]) == ["SENTIMENT_ACTIVE_SCORER"]
    assert "finbert" not in json.dumps(manifest)  # only the hash is stored


def test_decision_env_change_breaks_but_secret_rotation_does_not(tmp_path):
    root = _repo(tmp_path)
    manifest = build_manifest(root, environ=PROD_ENV)
    rotated = {**PROD_ENV, "TELEGRAM_BOT_TOKEN": "t2", "TIMEOUT_MS": "5000"}
    assert check_manifest(manifest, root, environ=rotated)["status"] == "FROZEN_OK"
    result = check_manifest(manifest, root, environ={**PROD_ENV, "SENTIMENT_ACTIVE_SCORER": "rss"})
    assert result["status"] == "FREEZE_BROKEN"
    assert result["env_changed"] == ["SENTIMENT_ACTIVE_SCORER"]
    assert "env:SENTIMENT_ACTIVE_SCORER" in freeze_note(result)


def test_env_is_not_checked_outside_the_container(tmp_path, monkeypatch):
    root = _repo(tmp_path)
    manifest = build_manifest(root, environ=PROD_ENV)
    monkeypatch.setattr(rules_freeze, "in_container", lambda: False)
    monkeypatch.setenv("SENTIMENT_ACTIVE_SCORER", "otro")
    result = check_manifest(manifest, root)
    assert result["status"] == "FROZEN_OK"
    assert result["env_status"] == "NOT_CHECKED"
    assert check_manifest(manifest, root, check_env=False)["env_status"] == "NOT_CHECKED"


def test_unclassified_env_counts_as_decision_and_is_listed(tmp_path):
    root = _repo(tmp_path)
    engine = root / "src" / "analysis" / "engine.py"
    engine.write_text(engine.read_text() + "KNOB = os.getenv('NEW_KNOB')\n")
    manifest = build_manifest(root, environ={**PROD_ENV, "NEW_KNOB": "1"})
    assert manifest["env_unclassified"] == ["NEW_KNOB"]
    assert "NEW_KNOB" in manifest["env"]
    result = check_manifest(manifest, root, environ={**PROD_ENV, "NEW_KNOB": "2"})
    assert result["env_changed"] == ["NEW_KNOB"]
    assert result["env_unclassified"] == ["NEW_KNOB"]


def test_runtime_drift_is_reported_without_breaking(tmp_path):
    root = _repo(tmp_path)
    manifest = build_manifest(root, environ=PROD_ENV)
    manifest["runtime"] = {**manifest["runtime"], "numpy": "0.0.1"}
    result = check_manifest(manifest, root, environ=PROD_ENV)
    assert result["status"] == "FROZEN_OK"
    assert result["runtime_drift"] and result["runtime_drift"][0].startswith("numpy: 0.0.1 ->")
    assert "aviso" in freeze_note(result)


@pytest.mark.parametrize("name", ["COCOS_PASSWORD", "DATABASE_URL", "OPENROUTER_API_KEY", "openrouter"])
def test_secret_pattern(name):
    assert rules_freeze.classify_env({name})["secret"] == [name]
