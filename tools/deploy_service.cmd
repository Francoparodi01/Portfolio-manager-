@echo off
rem Deploy de un servicio desde el worktree limpio en origin/main.
rem Uso (cmd, desde cualquier carpeta):  tools\deploy_service.cmd telegram_bot
setlocal
if "%~1"=="" (
  echo Uso: tools\deploy_service.cmd ^<scheduler^|telegram_bot^|backtest_worker^|monitor_api^>
  exit /b 2
)
set "SVC=%~1"
cd /d "%~dp0.."
set "WT=..\.worktrees\quantia-deploy"

echo == 1/5 Worktree de deploy en origin/main
git -C "%WT%" fetch -q origin || goto :fail
git -C "%WT%" rm -r -q --cached . || goto :fail
git -C "%WT%" reset -q --hard origin/main || goto :fail
git -C "%WT%" status --porcelain --untracked-files=no > "%TEMP%\quantia_deploy_status.txt"
for %%A in ("%TEMP%\quantia_deploy_status.txt") do if %%~zA gtr 0 (
  echo ERROR: el worktree de deploy no quedo limpio:
  type "%TEMP%\quantia_deploy_status.txt"
  goto :fail
)
git -C "%WT%" log --oneline -1

echo == 2/5 Build de %SVC% con el codigo del worktree
docker compose -f docker-compose.yml -f docker-compose.override.yml -f tools\deploy.build.yml build %SVC% || goto :fail

echo == 3/5 Freeze check con la imagen nueva (tiene que dar FROZEN_OK)
docker compose run --rm --no-deps %SVC% python scripts/freeze_decision_rules.py --check || goto :fail

echo == 4/5 Up de %SVC% sin rebuild
docker compose up -d --no-build %SVC% || goto :fail

echo == 5/5 Estado
docker compose ps %SVC%
echo == OK: %SVC% deployado
exit /b 0

:fail
echo == DEPLOY CORTADO: no se toco el contenedor que estaba corriendo si fallo antes del paso 4.
exit /b 1
