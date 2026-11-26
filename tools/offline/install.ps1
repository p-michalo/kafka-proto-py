<#
.SYNOPSIS
  Installs kafkaproto from this offline bundle - no internet, no package index.

.DESCRIPTION
  1. Finds Python 3.14 (-Python, then the py launcher, then the default per-user and all-users folders).
     With -InstallPython and no Python found, installs it silently from python\python-3.14.*-amd64.exe
     (per user, no admin rights needed).
  2. Creates a virtual environment (-Venv, default .venv next to this script) and installs kafkaproto from
     wheelhouse\ with pip --no-index (pip ships with Python; it only reads the local files here).
  3. Checks the import and, unless -SkipCheck, runs the offline tests (pytest tests -m "not kafka").

  Works with Windows PowerShell 5.1 (Windows Server 2019) and PowerShell 7.

.EXAMPLE
  powershell -ExecutionPolicy Bypass -File .\install.ps1 -InstallPython
.EXAMPLE
  .\install.ps1 -Python C:\Python314\python.exe -Venv D:\tests\.venv
#>
param(
    [string]$Python = "",
    [string]$Venv = "",
    [switch]$InstallPython,
    [switch]$SkipCheck
)
$ErrorActionPreference = "Stop"
$here = Split-Path -Parent $MyInvocation.MyCommand.Path
if (-not $Venv) { $Venv = Join-Path $here ".venv" }

function Test-Python([string]$exe) {
    if (-not $exe -or -not (Test-Path $exe)) { return $false }
    $v = & $exe -c "import sys; print('%d.%d' % sys.version_info[:2])" 2>$null
    return ($LASTEXITCODE -eq 0 -and $v -eq "3.14")
}

function Find-Python {
    if (Test-Python $Python) { return $Python }
    $py = Get-Command py -ErrorAction SilentlyContinue
    if ($py) {
        $exe = & $py.Source -3.14 -c "import sys; print(sys.executable)" 2>$null
        if ($LASTEXITCODE -eq 0 -and (Test-Python $exe)) { return $exe }
    }
    $candidates = @(
        (Join-Path $env:LOCALAPPDATA "Programs\Python\Python314\python.exe"),
        (Join-Path $env:ProgramFiles "Python314\python.exe"),
        "C:\Python314\python.exe"
    )
    foreach ($c in $candidates) { if (Test-Python $c) { return $c } }
    return $null
}

$exe = Find-Python
if (-not $exe -and $InstallPython) {
    $installer = Get-ChildItem (Join-Path $here "python") -Filter "python-3.14*-amd64.exe" -ErrorAction SilentlyContinue |
        Select-Object -First 1
    if (-not $installer) { throw "No Python installer in $here\python" }
    Write-Host "Installing $($installer.Name) for the current user (silent)..."
    $p = Start-Process $installer.FullName -Wait -PassThru -ArgumentList @(
        "/quiet", "InstallAllUsers=0", "PrependPath=0", "Include_pip=1", "Include_test=0", "Include_launcher=0")
    if ($p.ExitCode -ne 0) { throw "Python installer failed with exit code $($p.ExitCode)" }
    $exe = Find-Python
}
if (-not $exe) {
    throw "Python 3.14 not found. Run with -InstallPython, or pass -Python <path to python.exe>."
}
Write-Host "Python: $exe"

if (-not (Test-Path (Join-Path $Venv "Scripts\python.exe"))) {
    & $exe -m venv $Venv
    if ($LASTEXITCODE -ne 0) { throw "Cannot create the virtual environment $Venv" }
}
$vpy = Join-Path $Venv "Scripts\python.exe"
$wheels = Join-Path $here "wheelhouse"
$packages = @("kafkaproto")
if (Get-ChildItem $wheels -Filter "pytest-*.whl" -ErrorAction SilentlyContinue) { $packages += "pytest" }

# --no-index: never contact a package index; everything comes from wheelhouse\
& $vpy -m pip install --no-index --find-links $wheels --disable-pip-version-check @packages
if ($LASTEXITCODE -ne 0) { throw "pip install from $wheels failed" }

& $vpy -c "import kafkaproto, confluent_kafka; print('kafkaproto', kafkaproto.__version__, '- librdkafka', confluent_kafka.libversion()[0])"
if ($LASTEXITCODE -ne 0) { throw "kafkaproto cannot be imported" }

if (-not $SkipCheck -and $packages -contains "pytest") {
    Push-Location $here
    try {
        & $vpy -m pytest tests -q -m "not kafka"
        if ($LASTEXITCODE -ne 0) { throw "offline tests failed" }
    } finally { Pop-Location }
}
Write-Host ""
Write-Host "Done. Use: $vpy   (or activate: $Venv\Scripts\Activate.ps1)"
