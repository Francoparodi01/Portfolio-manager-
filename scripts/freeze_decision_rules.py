"""Freeze (or check) the decision rules for the prospective evaluation.

    python scripts/freeze_decision_rules.py --check            # en el contenedor: codigo + env
    python scripts/freeze_decision_rules.py --check --no-env   # local: solo codigo y config
    python scripts/freeze_decision_rules.py --freeze --note "v4 2026-12-11"

--freeze writes config/decision_rules_freeze.json and refuses to overwrite an
existing freeze unless --replace is given (a new freeze restarts the holdout).
It captures the decision environment, so it must run inside the scheduler
container; --allow-local-env overrides that (the env check will then fail in
production). Commit that file: /viability reads its date and reports the
decisions taken after it as the prospective cohort.
"""

from __future__ import annotations

import argparse
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.analysis.rules_freeze import (
    MANIFEST_PATH,
    build_manifest,
    check_manifest,
    in_container,
    load_manifest,
)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--freeze", action="store_true")
    mode.add_argument("--check", action="store_true")
    parser.add_argument("--replace", action="store_true", help="replace an existing freeze (restarts the holdout)")
    parser.add_argument("--note", default="")
    parser.add_argument("--no-env", action="store_true", help="--check: skip the environment comparison")
    parser.add_argument("--allow-local-env", action="store_true",
                        help="--freeze: allow capturing the environment outside the container")
    args = parser.parse_args()

    existing = load_manifest()
    if args.check:
        if existing is None:
            print(json.dumps({"status": "NOT_FROZEN", "manifest": str(MANIFEST_PATH)}))
            return 1
        result = check_manifest(existing, check_env=not args.no_env)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result["status"] == "FROZEN_OK" else 1

    if existing is not None and not args.replace:
        print(json.dumps({"status": "ALREADY_FROZEN", "frozen_at": existing.get("frozen_at"),
                          "hint": "use --replace to restart the holdout"}))
        return 1
    if not in_container() and not args.allow_local_env:
        print(json.dumps({"status": "REFUSED", "reason": "--freeze captura el entorno de decision: correrlo "
                          "dentro del contenedor del scheduler (o --allow-local-env)"}, ensure_ascii=False))
        return 1
    manifest = build_manifest(note=args.note)
    MANIFEST_PATH.write_text(json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
                             encoding="utf-8")
    print(json.dumps({"status": "FROZEN", "frozen_at": manifest["frozen_at"],
                      "git_commit": manifest["git_commit"], "files": len(manifest["files"]),
                      "env": len(manifest["env"]), "env_captured_in": manifest["env_captured_in"],
                      "env_unclassified": manifest["env_unclassified"],
                      "not_covered": manifest["not_covered"]}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
