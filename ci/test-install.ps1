# Feed the Windows installer only the staged archive, without contacting GitHub.
$ErrorActionPreference = 'Stop'
$assetName = "nomctl-v$env:VERSION-$env:TARGET.zip"
function Invoke-RestMethod([string] $Uri) {
    if ($Uri -notlike '*/releases/latest') { throw "Unexpected request: $Uri" }
    @{ tag_name = "nominal-v$env:VERSION"; assets = @(@{ name = $assetName; browser_download_url = "https://example.invalid/$assetName" }) }
}
function Invoke-WebRequest([string] $Uri, [switch] $UseBasicParsing, [string] $OutFile) {
    if ($Uri -ne "https://example.invalid/$assetName") { throw "Unexpected asset: $Uri" }
    Copy-Item -LiteralPath "dist/$assetName" -Destination $OutFile
}
$env:NOMCTL_INSTALL_DIR = Join-Path $env:RUNNER_TEMP 'nomctl-install'
$original = [Environment]::GetEnvironmentVariable('Path', 'User')
try {
    & ./rust/client/scripts/install.ps1
    $actual = & (Join-Path $env:NOMCTL_INSTALL_DIR 'nomctl.exe') --version
    if ($LASTEXITCODE -ne 0 -or $actual -ne "nomctl $env:VERSION") { throw "Unexpected version: $actual" }
} finally {
    [Environment]::SetEnvironmentVariable('Path', $original, 'User')
}
