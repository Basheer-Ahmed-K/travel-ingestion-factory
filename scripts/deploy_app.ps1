# Vendors the engine package, metadata and SQL into app/ so the Databricks App is self-contained, then deploys it.
# Usage:  .\scripts\deploy_app.ps1 [-Profile hackathon] [-AppName tif-ops-console] [-SkipDeploy]
param(
    [string]$Profile = "hackathon",
    [string]$AppName = "tif-ops-console",
    [switch]$SkipDeploy
)
$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
$app = Join-Path $root "app"
foreach ($d in "factory", "config", "sql") {
    $target = Join-Path $app $d
    if (Test-Path $target) { Remove-Item -Recurse -Force $target }
}
Copy-Item -Recurse (Join-Path $root "src\factory") (Join-Path $app "factory")
Copy-Item -Recurse (Join-Path $root "config") (Join-Path $app "config")
Copy-Item -Recurse (Join-Path $root "sql") (Join-Path $app "sql")
Get-ChildItem -Recurse -Directory -Filter "__pycache__" $app | Remove-Item -Recurse -Force
Write-Host "Vendored factory/, config/, sql/ into app/"
if ($SkipDeploy) { return }

$user = (& databricks current-user me -p $Profile -o json | ConvertFrom-Json).userName
$wsPath = "/Workspace/Users/$user/apps/$AppName"
# import-dir (not sync): sync honours .gitignore, which excludes the vendored folders
& databricks workspace import-dir $app $wsPath --overwrite -p $Profile
& databricks apps deploy $AppName --source-code-path $wsPath -p $Profile
& databricks apps get $AppName -p $Profile -o json | ConvertFrom-Json | Select-Object name, url, @{n = "state"; e = { $_.app_status.state } }
