param(
  [string]$Root = "$(Resolve-Path (Join-Path $PSScriptRoot ".."))",
  [string]$VcpkgDir = "external/vcpkg"
)

$ErrorActionPreference = "Stop"

$fullVcpkg = Join-Path $Root $VcpkgDir

if (-not (Test-Path $fullVcpkg)) {
  Write-Host "Cloning vcpkg into $fullVcpkg" 
  New-Item -ItemType Directory -Force -Path (Split-Path $fullVcpkg) | Out-Null
  git clone https://github.com/microsoft/vcpkg.git $fullVcpkg
}

Write-Host "Bootstrapping vcpkg" 
& (Join-Path $fullVcpkg "bootstrap-vcpkg.bat")

Write-Host "Installing dependencies (manifest mode)" 
Push-Location $Root
& (Join-Path $fullVcpkg "vcpkg.exe") install
Pop-Location

Write-Host "Done. Now run: cmake --preset windows-msvc ; cmake --build --preset windows-msvc-release" 
