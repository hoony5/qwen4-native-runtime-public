param(
    [Parameter(Mandatory=$true)][string]$Destination,
    [string]$Archive
)
$ErrorActionPreference = 'Stop'
$expected = 'f18a2d5b8a49f6932b3bcea799790633cf4bdb072074af0da40637eb6696854d'
$url = 'https://github.com/ggml-org/llama.cpp/releases/download/b13070/llama-b13070-ui.tar.gz'
$manifestPath = Join-Path $PSScriptRoot '..\web\snapshot\snapshot-manifest.json'
$dest = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($Destination)
$parent = Split-Path -Parent $dest
if ((Test-Path -LiteralPath $dest) -or !(Test-Path -LiteralPath $parent -PathType Container)) {
    throw 'Destination must be new, with an existing parent directory.'
}
$tmp = Join-Path $parent ('.qwen-ui-' + [guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $tmp | Out-Null
try {
    if ($Archive) {
        $archivePath = (Resolve-Path -LiteralPath $Archive).Path
    } else {
        $archivePath = Join-Path $tmp 'ui.tar.gz'
        Invoke-WebRequest -UseBasicParsing -Uri $url -OutFile $archivePath
    }
    if ((Get-FileHash -LiteralPath $archivePath -Algorithm SHA256).Hash.ToLowerInvariant() -ne $expected) {
        throw 'Upstream UI archive SHA-256 mismatch.'
    }
    & tar.exe -xzf $archivePath -C $tmp
    if ($LASTEXITCODE -ne 0) { throw 'Extraction failed.' }
    $src = Join-Path $tmp 'llama-b13070'
    $result = Join-Path $tmp 'result'
    New-Item -ItemType Directory -Path $result | Out-Null
    $manifest = Get-Content -Raw -LiteralPath $manifestPath | ConvertFrom-Json
    $count = 0
    foreach ($entry in $manifest.files.PSObject.Properties) {
        $rel = if ($entry.Name -eq '/') { 'index.html' } else { $entry.Name.TrimStart('/') }
        if ($rel -notmatch '^[A-Za-z0-9_./-]+$' -or ($rel.Split('/') -contains '..') -or ($rel.Split('/') -contains '.')) {
            throw "Invalid UI route: $($entry.Name)"
        }
        $source = Join-Path $src $rel
        $target = Join-Path $result $rel
        $item = Get-Item -LiteralPath $source
        if ($item.PSIsContainer -or $item.Length -ne $entry.Value.bytes -or
             (Get-FileHash -LiteralPath $source -Algorithm SHA256).Hash.ToLowerInvariant() -ne $entry.Value.sha256) {
            throw "UI asset integrity failure: $rel"
        }
        New-Item -ItemType Directory -Force -Path (Split-Path -Parent $target) | Out-Null
        Copy-Item -LiteralPath $source -Destination $target
        $count++
    }
    if ($count -ne 287) { throw "Unexpected UI asset count: $count" }
    Copy-Item -LiteralPath $manifestPath -Destination (Join-Path $result 'snapshot-manifest.json')
    if (Test-Path -LiteralPath $dest) { throw 'Destination appeared during extraction.' }
    [IO.Directory]::Move($result, $dest)
    Write-Output "Verified $count upstream UI assets at $dest"
} finally {
    # Only remove the unique temporary directory created above.
    if (Test-Path -LiteralPath $tmp) { Remove-Item -LiteralPath $tmp -Recurse -Force }
}
