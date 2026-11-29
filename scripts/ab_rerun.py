"""A/B del lote v4: vuelve a correr el replay sobre la captura exacta de una corrida control.

Uso, dentro de la imagen A/B (la imagen define el código que se mide):
  python scripts/ab_rerun.py <id_control> <etiqueta> [delta_band_mult=3 ...] [v4=cand1,cand2]

- Copia sin cambios la entrada de la corrida control (captura y macro): mismos datos,
  mismas ventanas, misma cartera de arranque.
- La spec es la del control, más los filtros del backtest y los candidatos v4 pedidos.
  Sin argumentos extra es una re-corrida del control: tiene que coincidir con él.
- Corre como el worker (sin DATABASE_URL, sin red) y deja la corrida en estado
  OFFLINE_RUNNING mientras tanto, así no bloquea /backtest ni la toma el worker.
"""
import json
import os
import shutil
import subprocess
import sys
import time
import uuid

from src.analysis import v4_candidates
from src.backtesting import store
from src.backtesting.spec import ROTATION_DEFAULTS, rotation_overrides


def parse_extra(tokens):
    overrides, candidates = {}, []
    for token in tokens:
        key, sep, value = token.partition("=")
        if not sep or not value:
            raise SystemExit(f"Argumento inválido: {token}")
        key = key.lower()
        if key == "v4":
            candidates = v4_candidates.validate(v for v in value.split(",") if v)
        elif key in ROTATION_DEFAULTS:
            overrides[key] = value.upper() if key == "radar_buy_tiers" else int(value)
        else:
            raise SystemExit(f"Parámetro desconocido: {key}")
    return overrides, candidates


def main(argv):
    if len(argv) < 2:
        raise SystemExit(__doc__)
    src_prefix, label = argv[0], argv[1]
    overrides, candidates = parse_extra(argv[2:])
    src = next((p for p in store.root().iterdir()
                if p.name.startswith(src_prefix) and (p / "job.json").exists()), None)
    if src is None:
        raise SystemExit(f"No encuentro la corrida {src_prefix}")
    src_job = json.loads((src / "job.json").read_text())
    if src_job.get("v4_candidates") or src_job["spec"].get("v4_candidates"):
        raise SystemExit("La corrida origen ya es un candidato: usá el control.")
    spec = dict(src_job["spec"])
    if spec.get("reanchor"):
        raise SystemExit("La corrida origen es un chequeo de paridad (anclar=corte): usá un control económico.")
    if overrides:
        spec["rotation_overrides"] = overrides
        rotation_overrides(spec)
    if candidates:
        spec["v4_candidates"] = candidates

    job_id = uuid.uuid4().hex
    path = store.root() / job_id
    shutil.copytree(src / "input", path / "input")
    store.write(path / "job.json", dict(
        id=job_id, owner=src_job.get("owner"), update_id="ab-" + label, status="OFFLINE_RUNNING",
        notify=False, spec=spec, ab_label=label, ab_source=src.name,
        created_at=store.stamp(), updated_at=store.stamp()))
    print(job_id, label, "origen", src.name[:8], "cortes", len(spec["cutoffs"]),
          "filtros", overrides or "-", "v4", candidates or "-", flush=True)

    env = {k: v for k, v in os.environ.items() if k in ("PATH", "HOME", "LANG", "TZ", "PYTHONPATH")}
    env.update(OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1", MKL_NUM_THREADS="1",
               PYTHONDONTWRITEBYTECODE="1")
    started = time.monotonic()
    with (path / "replay.log").open("wb") as log:
        code = subprocess.call([sys.executable, "-m", "src.backtesting.replay", str(path)],
                               env=env, stdout=log, stderr=log, cwd="/app")
    from src.backtesting.report import brief, export, summarize
    result = summarize(path, code)
    export(path, result)
    store.update(path, status=result["status"], result_summary=brief(result), replay_returncode=code,
                 completed_cuts=result["completed_cuts"], planned_cuts=result["planned_cuts"])
    print(f"{label}: {result['status']} en {(time.monotonic() - started) / 60:.1f} min", flush=True)
    print(brief(result), flush=True)
    return 0 if result["status"] == "COMPLETE" else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
