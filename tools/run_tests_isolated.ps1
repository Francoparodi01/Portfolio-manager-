<#
Tests aislados de Quantia en Docker. No toca servicios productivos.
- Exporta el ref pedido con `git archive` (arbol exacto del commit, sin cambios locales).
- Crea la imagen descartable `quantia-tests` = cocos_copilot-scheduler + pytest.
- Corre pytest con --network none, el codigo montado en solo lectura y sin .env.
- Log en tmp\tests\tests_<ref>_<fecha>.log (fuera de git)

Uso (desde la raiz del repo):
  powershell -ExecutionPolicy Bypass -File tools\run_tests_isolated.ps1
  powershell -ExecutionPolicy Bypass -File tools\run_tests_isolated.ps1 -Ref main -Tests all
#>
param(
  [string]$Ref = "fix/cocos-portfolio-v2",
  [string]$Tests = "tests/test_cash_only_portfolio.py tests/test_opening_portfolio_report.py",
  [string]$BaseImage = "cocos_copilot-scheduler:latest"
)
# Continue: en Windows PowerShell 5.1, el stderr de docker/git (progreso) con 2>&1
# se vuelve error terminante bajo "Stop". Los fallos se chequean con $LASTEXITCODE.
$ErrorActionPreference = "Continue"
$repo = (git rev-parse --show-toplevel).Trim()
Set-Location $repo
$stamp = Get-Date -Format "yyyyMMdd_HHmmss"
$safeRef = ($Ref -replace '[^A-Za-z0-9._-]', '_')
$outDir = Join-Path $repo "tmp\tests"
$work = Join-Path $env:TEMP "quantia_tests_${safeRef}_$stamp"
$log = Join-Path $outDir "tests_${safeRef}_$stamp.log"
New-Item -ItemType Directory -Force -Path $outDir, $work | Out-Null

function Say($m) {
  # El stderr de docker llega como ErrorRecord: mostrar solo el texto, sin "RemoteException".
  if ($m -is [System.Management.Automation.ErrorRecord]) { $m = $m.Exception.Message }
  $m = "$m"
  if ($m -eq "System.Management.Automation.RemoteException" -or $m.Trim() -eq "") { return }
  Write-Host $m; Add-Content -Path $log -Value $m
}

$sha = (git rev-parse --short $Ref).Trim()
Say "== Ref $Ref ($sha) -> $work"
git archive --format=tar -o "$work.tar" $Ref
if ($LASTEXITCODE -ne 0) { Say "ERROR: fallo git archive de $Ref"; exit 1 }
tar -xf "$work.tar" -C $work
if ($LASTEXITCODE -ne 0) { Say "ERROR: fallo la extraccion"; exit 1 }
Remove-Item "$work.tar"

Say "== Imagen de tests desde $BaseImage"
$df = "FROM $BaseImage`nUSER root`nRUN pip install --no-cache-dir pytest`n"
$df | docker build -t quantia-tests - 2>&1 | ForEach-Object { Say $_ }
if ($LASTEXITCODE -ne 0) { Say "ERROR: fallo el build de quantia-tests"; exit 1 }

if ($Tests -eq "all") { $targets = @("tests") } else { $targets = $Tests -split '\s+' }
Say "== pytest $($targets -join ' ')"
$dockerArgs = @("run","--rm","--network","none",
  "-e","PYTHONDONTWRITEBYTECODE=1","-e","PYTHONPATH=/work",
  "-v","${work}:/work:ro","-w","/work","quantia-tests",
  "python","-m","pytest","-p","no:cacheprovider","-q","-rfE","--continue-on-collection-errors") + $targets
& docker @dockerArgs 2>&1 | ForEach-Object { Say $_ }
$rc = $LASTEXITCODE
Say "== exit code: $rc  (ref $Ref $sha)"
Say "== log: $log"
exit $rc
