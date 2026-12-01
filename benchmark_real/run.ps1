# Windows launcher.  Ví dụ:
#   .\run.ps1 init
#   .\run.ps1 relay-a
#   .\run.ps1 receiver --slot r2
# Nếu PowerShell chặn script:  powershell -ExecutionPolicy Bypass -File .\run.ps1 sender
$ErrorActionPreference = "Stop"
Set-Location -Path $PSScriptRoot
$py = Get-Command python -ErrorAction SilentlyContinue
if (-not $py) { $py = Get-Command py -ErrorAction SilentlyContinue }
if (-not $py) { Write-Error "Chưa cài Python 3 (https://www.python.org/downloads/)"; exit 1 }
& $py.Source -c "import psutil" 2>$null
if ($LASTEXITCODE -ne 0) { & $py.Source -m pip install --user psutil }
& $py.Source -u bench_real.py @args
