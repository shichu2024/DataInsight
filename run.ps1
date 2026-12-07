param(
  [int]$Port = 8765,
  [string]$Python = "",
  [switch]$Layers
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $root

if (-not $Python) {
  $bundled = "D:\Program Files\DeepSeek\resources\runtime\primary-runtime\dependencies\python\python.exe"
  if ($env:DATAINSIGHT_PYTHON) {
    $Python = $env:DATAINSIGHT_PYTHON
  } elseif (Test-Path $bundled) {
    $Python = $bundled
  } else {
    $Python = "python"
  }
}

Write-Host "DataInsight → http://127.0.0.1:$Port"
if ($Layers) {
  & $Python "scripts/start_layers.py" --with-app --app-port $Port
} else {
  & $Python "app.py" --port $Port
}
