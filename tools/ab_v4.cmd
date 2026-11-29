@echo off
rem A/B del lote v4 con la imagen de feat/v4-candidates (nunca se deploya).
rem   tools\ab_v4.cmd build
rem   tools\ab_v4.cmd run <id_control> <etiqueta> ["delta_band_mult=3"] ["v4=cand1,cand2"]
rem Los parametros con = o coma van entre comillas: cmd los corta si no.
rem Cada corrida va en su propio contenedor, sin red y con 2,5 GB; Docker aguanta 2 a la vez.
setlocal
cd /d "%~dp0.."
set "WT=..\.worktrees\quantia-v4ab"
set "IMG=quantia-v4ab:latest"
if /i "%~1"=="build" goto :build
if /i "%~1"=="run" goto :run
echo Uso: tools\ab_v4.cmd build ^| run ^<id_control^> ^<etiqueta^> [args]
exit /b 2

:build
git fetch -q origin || exit /b 1
if not exist "%WT%\.git" (git worktree add --detach "%WT%" origin/feat/v4-candidates || exit /b 1)
git -C "%WT%" checkout -q --detach origin/feat/v4-candidates || exit /b 1
git -C "%WT%" rm -r -q --cached . || exit /b 1
git -C "%WT%" reset -q --hard origin/feat/v4-candidates || exit /b 1
git -C "%WT%" log --oneline -1
docker build -t %IMG% "%WT%" || exit /b 1
echo == OK: imagen %IMG% lista
exit /b 0

:run
if "%~3"=="" (echo Falta id_control o etiqueta & exit /b 2)
set "NAME=ab_%~3"
docker rm -f %NAME% >nul 2>&1
set "ARGS="
if not "%~4"=="" set ARGS=%ARGS% "%~4"
if not "%~5"=="" set ARGS=%ARGS% "%~5"
docker run -d --name %NAME% --network none --cpus 1.5 --memory 2500m ^
  -e TZ=America/Argentina/Buenos_Aires -e PYTHONPATH=/app ^
  -v "%cd%\outputs\backtests:/app/outputs/backtests" ^
  %IMG% python scripts/ab_rerun.py %2 %3 %ARGS% || exit /b 1
echo == %NAME% corriendo. Progreso: docker logs -f %NAME%
exit /b 0
