param(
    [int]$Port = 8080
)

$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $PSScriptRoot
$OutDir = Join-Path $ProjectRoot "out"

if (-not (Test-Path $OutDir)) {
    & (Join-Path $PSScriptRoot "build.ps1")
}

Write-Host "[RUN] Iniciando LSDFS Cloud Engine en puerto $Port ..."
& java -cp $OutDir lsdfs.Main $Port $ProjectRoot
