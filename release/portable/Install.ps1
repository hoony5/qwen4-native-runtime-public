param(
    [string]$Models = (Join-Path $PSScriptRoot '..\Qwen4-models'),
    [string]$ArchiveDirectory,
    [switch]$ExistingModels
)
$ErrorActionPreference = 'Stop'
$kit = $PSScriptRoot
$state = Join-Path $kit '..\Qwen4-Native-Win64-128K.state'
$bootstrap = Get-Content -Raw -LiteralPath (Join-Path $kit 'bootstrap-manifest.json') | ConvertFrom-Json
$deps = Get-Content -Raw -LiteralPath (Join-Path $kit 'bootstrap-dependencies.json') | ConvertFrom-Json
function Assert-File([string]$file, $entry) {
    $item = Get-Item -LiteralPath $file
    if ($item.PSIsContainer -or $item.Length -ne $entry.size -or
        (Get-FileHash -Algorithm SHA256 -LiteralPath $file).Hash.ToLowerInvariant() -ne $entry.sha256) {
        throw "Integrity failure: $($entry.path)"
    }
}
foreach ($entry in $bootstrap.files) { Assert-File (Join-Path $kit $entry.path) $entry }
$manifestPath = Join-Path $kit 'runtime-manifest.json'
if (!(Test-Path -LiteralPath $manifestPath)) {
    $bin = Join-Path $kit 'bin'
    New-Item -ItemType Directory -Force -Path $bin | Out-Null
    $cache = Join-Path $kit '..\Qwen4-downloads'
    New-Item -ItemType Directory -Force -Path $cache | Out-Null
    foreach ($archive in $deps.archives) {
        $path = if ($ArchiveDirectory) { Join-Path $ArchiveDirectory $archive.name } else { Join-Path $cache $archive.name }
        if (!(Test-Path -LiteralPath $path)) {
            if ($ArchiveDirectory) { throw "Missing archive: $($archive.name)" }
            & curl.exe --fail --location --retry 2 --continue-at - --output "$path.part" $archive.url
            if ($LASTEXITCODE -ne 0) { throw "Download failed: $($archive.name)" }
            Assert-File "$path.part" $archive
            Move-Item -LiteralPath "$path.part" -Destination $path
        }
        Assert-File $path $archive
        $temp = Join-Path $cache ([guid]::NewGuid().ToString('N'))
        New-Item -ItemType Directory -Path $temp | Out-Null
        try {
            & tar.exe -xf $path -C $temp
            if ($LASTEXITCODE -ne 0) { throw "Extraction failed: $($archive.name)" }
            foreach ($entry in $archive.members) {
                $name = Split-Path -Leaf $entry.path
                $from = Join-Path $temp $name
                Assert-File $from $entry
                Copy-Item -LiteralPath $from -Destination (Join-Path $bin $name) -Force
            }
        } finally {
            Remove-Item -LiteralPath $temp -Recurse -Force
        }
    }
    $ui = Join-Path $kit 'llama-ui'
    if (!(Test-Path -LiteralPath $ui)) {
        $uiParams = @{Destination=$ui}
        if ($ArchiveDirectory) { $uiParams.Archive = Join-Path $ArchiveDirectory 'llama-b13070-ui.tar.gz' }
        & (Join-Path $kit 'scripts\Get-WebAssets.ps1') @uiParams
    }
    # Verify every expected upstream file, then construct a distinct manifest.
    $entries = @($bootstrap.files)
    foreach ($archive in $deps.archives) {
        foreach ($entry in $archive.members) { Assert-File (Join-Path $kit $entry.path) $entry; $entries += $entry }
    }
    $routes = Get-Content -Raw -LiteralPath (Join-Path $kit 'web\snapshot\snapshot-manifest.json') | ConvertFrom-Json
    foreach ($route in $routes.files.PSObject.Properties) {
        $rel = if ($route.Name -eq '/') {'index.html'} else {$route.Name.TrimStart('/')}
        $entry = [pscustomobject]@{path="llama-ui/$rel";size=$route.Value.bytes;sha256=$route.Value.sha256}
        Assert-File (Join-Path $kit $entry.path) $entry
        $entries += $entry
    }
    $sourceManifest = Join-Path $kit 'web\snapshot\snapshot-manifest.json'
    $entry = [pscustomobject]@{path='llama-ui/snapshot-manifest.json';size=(Get-Item $sourceManifest).Length;sha256=(Get-FileHash -Algorithm SHA256 $sourceManifest).Hash.ToLowerInvariant()}
    Assert-File (Join-Path $kit $entry.path) $entry
    $entries += $entry
    $json = @{schema=1;variant='fallback-public-preview';files=$entries} | ConvertTo-Json -Depth 8
    [IO.File]::WriteAllText("$manifestPath.tmp",$json,(New-Object Text.UTF8Encoding($false)))
    Move-Item -LiteralPath "$manifestPath.tmp" -Destination $manifestPath
}
& (Join-Path $kit 'qwen-runtime.exe') check $kit $manifestPath
if ($LASTEXITCODE -ne 0) { throw 'Runtime check failed' }
$setupArgs = @('setup',$kit,$Models,$state)
if (!$ExistingModels) { $setupArgs += '--download' }
& (Join-Path $kit 'qwen-runtime.exe') @setupArgs
if ($LASTEXITCODE -ne 0) { throw 'Model setup failed' }
Write-Output 'Setup complete. Run Run.cmd in this directory. MCP clients use qwen-mcp.exe.'
