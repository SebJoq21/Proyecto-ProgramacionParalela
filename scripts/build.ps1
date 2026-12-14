$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $PSScriptRoot
$OutDir = Join-Path $ProjectRoot "out"

if (Test-Path $OutDir) {
    Remove-Item -Recurse -Force $OutDir
}
New-Item -ItemType Directory -Path $OutDir -Force | Out-Null

$Sources = Get-ChildItem -Path (Join-Path $ProjectRoot "src\main\java") -Recurse -Filter "*.java" |
    ForEach-Object { $_.FullName }

Write-Host "[BUILD] Compilando $($Sources.Count) archivos Java en $OutDir ..."
& javac -encoding UTF-8 -d $OutDir @Sources
if ($LASTEXITCODE -ne 0) {
    throw "Error de compilacion (exit code $LASTEXITCODE)"
}
Write-Host "[BUILD] Compilacion completada correctamente."
