param(
    [string]$ImageName = "vkdocker/etf_analysis",
    [string]$ImageTag = "2026.07.01",
    [string]$BundleDir = ".transfer_bundle",
    [string]$OutputDir = "output",
    [string]$LogsDir = "logs",
    [switch]$SkipBuild,
    [switch]$SkipDown
)

$ErrorActionPreference = "Stop"

$repoRoot = Split-Path -Parent $PSScriptRoot
Set-Location $repoRoot

if (-not $SkipDown) {
    Write-Host "Stopping containers for consistent file snapshot..."
    docker compose down
}

if (-not $SkipBuild) {
    Write-Host "Building latest image from local source..."
    docker compose build
}

$imageRef = "$ImageName`:$ImageTag"
$bundlePath = Join-Path $repoRoot $BundleDir
$imageTar = Join-Path $bundlePath ("etf_analysis_{0}.tar" -f $ImageTag)
$dataZip = Join-Path $bundlePath ("etf_analysis_data_{0}.zip" -f $ImageTag)

New-Item -ItemType Directory -Path $bundlePath -Force | Out-Null

Write-Host "Saving image: $imageRef"
docker image save $imageRef -o $imageTar

if (Test-Path $dataZip) {
    Remove-Item $dataZip -Force
}

$zipSources = @()
if (Test-Path $OutputDir) { $zipSources += $OutputDir }
if (Test-Path $LogsDir) { $zipSources += $LogsDir }

if ($zipSources.Count -eq 0) {
    Write-Warning "No data folders found to zip (output/logs)."
} else {
    Write-Host "Zipping runtime data folders: $($zipSources -join ', ')"
    Compress-Archive -Path $zipSources -DestinationPath $dataZip -Force
}

Write-Host ""
Write-Host "Transfer bundle created:"
Write-Host "- $imageTar"
if (Test-Path $dataZip) { Write-Host "- $dataZip" }
Write-Host ""
Write-Host "Credentials are NOT included. Copy config.json and ml.json separately and securely."
