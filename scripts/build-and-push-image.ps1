param(
    [string]$ImageName = "vkdocker/etf_analysis",
    [string]$ImageTag = "2026.07.01",
    [switch]$NoCache
)

$ErrorActionPreference = "Stop"

$repoRoot = Split-Path -Parent $PSScriptRoot
Set-Location $repoRoot

$imageRef = "$ImageName`:$ImageTag"

Write-Host "Building latest image from current workspace state..."
if ($NoCache) {
    docker compose build --no-cache
} else {
    docker compose build
}

Write-Host "Tagging image for Docker Hub: $imageRef"
docker tag $imageRef $imageRef

Write-Host "Pushing image to Docker Hub..."
docker push $imageRef

Write-Host "Push completed: $imageRef"
