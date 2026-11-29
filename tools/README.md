# tools/ — operación local de Quantia (Windows, cmd)

Todo se corre desde la raíz del repo. Nada de esto entra a las imágenes de producción ni al freeze.

| Herramienta | Para qué |
|---|---|
| `deploy_service.cmd <servicio>` | Deploy de un servicio desde el worktree limpio `..\.worktrees\quantia-deploy` en `origin/main`: build, `freeze_decision_rules.py --check` (corta si no da `FROZEN_OK`) y `up -d --no-build` |
| `deploy.build.yml` | Override de compose que usa `deploy_service.cmd`: solo cambia el contexto del build al worktree |
| `run_tests_isolated.ps1 -Ref <rama>` | Suite en un contenedor descartable (`--network none`, código de `git archive`, sin `.env`). Log en `tmp\tests\` |
| `check_cut_data.py` | Por corte de /analisis_full (11, 13, 16): cotizaciones frescas, cartera y plan de producción. `docker exec -i cocos_scheduler python - [--desde DD/MM/AAAA --hasta DD/MM/AAAA] < tools\check_cut_data.py` |
| `ab_v4.cmd build` / `run` | Imagen A/B desde `feat/v4-candidates` y re-corridas sobre la captura de un control (ver `claude/v4-candidatos-preregistro-2026-11-29.md`) |
| `ab_compare.py <id_a> <id_b>` | Compara dos corridas de /backtest fila por fila. `docker exec -i cocos_telegram_bot python - <a> <b> < tools\ab_compare.py` |
| `trend_vs_outcomes.py` | Tendencia de SPY al decidir contra el exceso de la decisión (candidato 8). Solo lectura |
| `verify_agent_role.py` | Verifica el rol de base del agente (`AGENT_SQL_DATABASE_URL`) |
| `diag_agent_model.py` | Estado del proveedor del agente: key y cupo de OpenRouter, prueba de modelo y modelos de Ollama |

Reglas: un comando por vez; los `.cmd` y `.ps1` usan CRLF (`.gitattributes`). Los parámetros con `=` o coma en `ab_v4.cmd` van entre comillas.
