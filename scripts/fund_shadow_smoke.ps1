# Prueba con datos reales del Fondo Sombra USD (cartera FICTICIA).
# Corre en Docker con la imagen del scheduler y el código de este worktree montado.
# No toca la base real del fondo, ni producción, ni OneDrive: todo va a volúmenes de prueba.
#
#   powershell -ExecutionPolicy Bypass -File scripts\fund_shadow_smoke.ps1
#   powershell -ExecutionPolicy Bypass -File scripts\fund_shadow_smoke.ps1 -SecUserAgent "Franco mail@dominio.com" -XUrl "https://x.com/usuario/status/123"
param(
    [string]$Image = "cocos_copilot-scheduler",
    [string]$EnvFile = "$env:USERPROFILE\OneDrive\Escritorio\backend\cocos_copilot\.env",
    [string]$SecUserAgent = "",
    [string]$XUrl = "",
    [switch]$SkipBacktest,
    [switch]$Variants,
    # salidas del technical desk (sólo lectura); se montan si existen
    [string]$TechDir = "$env:USERPROFILE\OneDrive\Escritorio\backend\cocos_copilot\output\technical-desk-eval"
)
$ErrorActionPreference = "Continue"
# Python escribe UTF-8: sin esto la consola muestra "ÔÇö" en vez de "—"
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$OutputEncoding = [System.Text.Encoding]::UTF8
$wt = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$logDir = Join-Path $wt "tmp\fund-shadow-smoke"
New-Item -ItemType Directory -Force -Path $logDir | Out-Null
$log = Join-Path $logDir ("smoke_" + (Get-Date -Format "yyyyMMdd_HHmmss") + ".log")

function Log([string]$line) {
    # Write-Host, no Write-Output: así nunca se mezcla con lo que devuelve una función
    Write-Host $line
    Add-Content -Path $log -Value $line -Encoding UTF8
}

function Run([string]$title, [string[]]$cmd) {
    Log "`n===== $title ====="
    $dargs = @("run", "--rm", "--env-file", $script:tmpEnv,
              "-e", "FUND_SHADOW_ENABLED=true", "-e", "SEC_USER_AGENT=$SecUserAgent", "-e", "PYTHONPATH=/app",
              "-v", "${wt}:/app", "-w", "/app",
              "-v", "fund_shadow_smoke_db:/app/output/fund-shadow-smoke",
              "-v", "fund_shadow_smoke_cache:/app/output/fund-shadow")
    if ($TechDir -and (Test-Path $TechDir)) { $dargs += @("-v", "${TechDir}:/app/output/technical-desk-eval:ro") }
    $dargs = $dargs + @($Image) + $cmd
    # stderr de docker y python como texto: si no, PowerShell 5.1 lo muestra como error rojo
    & docker @dargs 2>&1 | ForEach-Object {
        $t = if ($_ -is [System.Management.Automation.ErrorRecord]) { $_.Exception.Message } else { "$_" }
        if ($t -and $t -ne "System.Management.Automation.RemoteException") { Log $t }
    }
    Log "exit=$LASTEXITCODE"
}

# docker run --env-file es estricto (rechaza espacios alrededor del '=', compose no). Además, la prueba sólo
# necesita la clave de OpenRouter: armamos un env temporal con eso, sin pasar el resto de los secretos.
function New-SmokeEnv([string]$source) {
    $need = @("openrouter", "OPENROUTER_API_KEY", "OLLAMA_URL")
    $out = @()
    foreach ($l in Get-Content -Path $source) {
        if ($l -match '^\s*#' -or $l -notmatch '=') { continue }
        $k, $v = $l -split '=', 2
        $k = $k.Trim()
        if ($need -notcontains $k) { continue }
        $v = $v.Trim()
        if ($v.Length -ge 2 -and (($v.StartsWith('"') -and $v.EndsWith('"')) -or ($v.StartsWith("'") -and $v.EndsWith("'")))) {
            $v = $v.Substring(1, $v.Length - 2)
        }
        $out += "$k=$v"
    }
    $path = Join-Path $env:TEMP ("fund_shadow_env_" + [guid]::NewGuid().ToString("N") + ".env")
    Set-Content -Path $path -Value $out -Encoding ascii
    Log ("Variables pasadas al contenedor: " + (($out | ForEach-Object { ($_ -split '=', 2)[0] }) -join ", "))
    return $path
}

if (-not (Test-Path $EnvFile)) { Write-Error "No encuentro $EnvFile"; exit 1 }
docker image inspect $Image *> $null
if ($LASTEXITCODE -ne 0) { Write-Error "No existe la imagen $Image (docker images)"; exit 1 }

$script:tmpEnv = New-SmokeEnv $EnvFile
# La imagen corre como 'scraper': un volumen nuevo nace con dueño root. Se lo pasamos a scraper una vez.
& docker run --rm -u root -v fund_shadow_smoke_db:/v1 -v fund_shadow_smoke_cache:/v2 $Image chown -R scraper:scraper /v1 /v2
try {
# base nueva en cada corrida: Gemas y el PM son idempotentes por semana
$db = @("--db", ("output/fund-shadow-smoke/fs_" + (Get-Date -Format "yyyyMMdd_HHmmss") + ".sqlite3"))
# pytest no está en la imagen: se instala al vuelo en el contenedor descartable
Run "tests" @("sh", "-c", ("python -m pip install --user -q pytest >/dev/null 2>&1 && python -m pytest -q -p no:cacheprovider " +
              "tests/test_fund_shadow.py tests/test_fund_shadow_providers.py tests/test_fund_shadow_pm.py " +
              "tests/test_fund_shadow_gems.py tests/test_fund_shadow_x.py tests/test_fund_shadow_backtest.py " +
              "tests/test_fund_shadow_technical.py"))
Run "precios (yfinance)" (@("python", "scripts/run_fund_shadow.py") + $db + @("run"))
Run "gemas (SEC)" (@("python", "scripts/run_fund_shadow.py") + $db + @("gems", "--print"))
Run "PM reglas" (@("python", "scripts/run_fund_shadow.py") + $db + @("pm", "--account", "RULES_100", "--account", "RULES_STOP3"))
Run "PM LLM (OpenRouter gratis)" (@("python", "scripts/run_fund_shadow.py") + $db + @("pm", "--account", "AGENTS_100"))
if ($XUrl) { Run "X (oEmbed)" (@("python", "scripts/run_fund_shadow.py") + $db + @("x", "add", $XUrl)) }
if ($TechDir -and (Test-Path $TechDir)) {
    Run "cruce con el technical desk" (@("python", "scripts/run_fund_shadow.py") + $db + @("technical"))
} else { Log "`n(technical desk: no encontre $TechDir, salteo el cruce)" }
Run "llamadas a agentes" (@("python", "scripts/run_fund_shadow.py") + $db + @("runs"))
Run "estado" (@("python", "scripts/run_fund_shadow.py") + $db + @("status"))
if ($Variants) {
    Run "variantes PM de reglas (ETFs, validacion fuera de muestra)" @("python", "scripts/backtest_fund_shadow_rules.py",
        "--universe", "etf", "--start", "2023-01-03", "--variants", "--workers", "4",
        "--out", ("output/fund-shadow-smoke/variants-etf-" + (Get-Date -Format "yyyyMMddHHmmss")))
} elseif (-not $SkipBacktest) {
    Run "backtest PM de reglas (ETFs)" @("python", "scripts/backtest_fund_shadow_rules.py", "--universe", "etf",
        "--start", "2023-01-03", "--out", ("output/fund-shadow-smoke/backtest-etf-" + (Get-Date -Format "yyyyMMddHHmmss")))
}
} finally {
    Remove-Item -Path $script:tmpEnv -Force -ErrorAction SilentlyContinue
}
Write-Host "`nLog completo: $log"
