param(
    [string]$ImageTag = "2026.07.01",
    [string]$BundleDir = ".transfer_bundle",
    [string]$RestoreRoot = "."
)

$ErrorActionPreference = "Stop"

$repoRoot = Split-Path -Parent $PSScriptRoot
Set-Location $repoRoot

$bundlePath = Join-Path $repoRoot $BundleDir
$imageTar = Join-Path $bundlePath ("etf_analysis_{0}.tar" -f $ImageTag)
$dataZip = Join-Path $bundlePath ("etf_analysis_data_{0}.zip" -f $ImageTag)
$restorePath = Resolve-Path $RestoreRoot

if (-not (Test-Path $imageTar)) {
    throw "Image tar not found: $imageTar"
}

Write-Host "Loading image tar: $imageTar"
docker image load -i $imageTar

if (Test-Path $dataZip) {
    Write-Host "Extracting runtime data zip to: $restorePath"
    Expand-Archive -Path $dataZip -DestinationPath $restorePath -Force
} else {
    Write-Warning "Data zip not found (optional): $dataZip"
}

Write-Host ""
Write-Host "Restore complete. Next steps:"
Write-Host "1) Place config.json (and optional ml.json) in the project root."
Write-Host "2) Copy .env.portable.example to .env and adjust paths if required."
Write-Host "3) Run: docker compose up -d"
