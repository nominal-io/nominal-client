# Exercise the release installer with the archive staged by the Windows build job.
$ErrorActionPreference = 'Stop'
$assetName = Split-Path $env:ASSET -Leaf
$assetUrl = "https://example.invalid/$assetName"

function Invoke-RestMethod([string] $Uri) {
    if ($Uri -ne 'https://api.github.com/repos/nominal-io/nominal-client/releases?per_page=100&page=1') {
        throw "Unexpected release request: $Uri"
    }
    @{ tag_name = 'v1.0.0'; assets = @() }
    @{ tag_name = $env:TAG; assets = @(@{ name = $assetName; browser_download_url = $assetUrl }) }
}

function Invoke-WebRequest([string] $Uri, [switch] $UseBasicParsing, [string] $OutFile) {
    if ($Uri -ne $assetUrl) { throw "Unexpected asset request: $Uri" }
    Copy-Item -LiteralPath $env:ASSET -Destination $OutFile
}

$env:NOMCTL_INSTALL_DIR = Join-Path $env:RUNNER_TEMP 'nomctl-install'
$originalPath = [Environment]::GetEnvironmentVariable('Path', 'User')
try {
    & ./rust/client/scripts/install.ps1
    $actual = & (Join-Path $env:NOMCTL_INSTALL_DIR 'nomctl.exe') --version
    $expected = 'nomctl ' + ($env:TAG -replace '^nominal-v', '')
    if ($LASTEXITCODE -ne 0 -or $actual -ne $expected) { throw "Expected '$expected', got '$actual'" }
} finally {
    [Environment]::SetEnvironmentVariable('Path', $originalPath, 'User')
}
