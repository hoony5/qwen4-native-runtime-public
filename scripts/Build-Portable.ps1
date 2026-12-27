param(
    [Parameter(Mandatory=$true)][string]$BinaryDirectory,
    [Parameter(Mandatory=$true)][string]$DependencyNotices,
    [Parameter(Mandatory=$true)][string]$OutputDirectory
)
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$out = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($OutputDirectory)
if (Test-Path -LiteralPath $out) { throw 'Output directory must be new' }
New-Item -ItemType Directory -Path $out | Out-Null
$kit = Join-Path $out 'kit'
New-Item -ItemType Directory -Path $kit | Out-Null
foreach ($name in @('qwen-runtime.exe','qwen-mcp.exe')) {
    Copy-Item -LiteralPath (Join-Path $BinaryDirectory $name) -Destination $kit
}
foreach ($name in @('Install.cmd','Install.ps1','Run.cmd','Verify.cmd','VerifyLong.cmd','Setup.cmd','config.template.json','model-manifest.json','bootstrap-dependencies.json')) {
    Copy-Item -LiteralPath (Join-Path "$root/release/portable" $name) -Destination $kit
}
foreach ($name in @('README.md','LICENSE','NOTICE.md')) {
    Copy-Item -LiteralPath (Join-Path $root $name) -Destination $kit
}
foreach ($name in @('tokenizer','licenses','examples')) {
    Copy-Item -LiteralPath (Join-Path $root $name) -Destination $kit -Recurse
}
Copy-Item -LiteralPath $DependencyNotices -Destination (Join-Path $kit 'licenses/rust-dependencies') -Recurse
New-Item -ItemType Directory -Path "$kit/scripts","$kit/web/snapshot" | Out-Null
Copy-Item -LiteralPath "$root/scripts/Get-WebAssets.ps1" -Destination "$kit/scripts"
Copy-Item -LiteralPath "$root/web/snapshot/snapshot-manifest.json" -Destination "$kit/web/snapshot"
$entries = @(Get-ChildItem -LiteralPath $kit -Recurse -File | Sort-Object FullName | ForEach-Object {
    [pscustomobject]@{path=$_.FullName.Substring($kit.Length+1).Replace('\','/');size=$_.Length;sha256=(Get-FileHash -Algorithm SHA256 -LiteralPath $_.FullName).Hash.ToLowerInvariant()}
})
[IO.File]::WriteAllText("$kit/bootstrap-manifest.json",(@{schema=1;files=$entries} | ConvertTo-Json -Depth 5),(New-Object Text.UTF8Encoding($false)))
$zip = Join-Path $out 'qwen4-native-runtime-windows-x64-bootstrap.zip'
Compress-Archive -Path "$kit/*" -DestinationPath $zip
$hash = (Get-FileHash -Algorithm SHA256 -LiteralPath $zip).Hash.ToLowerInvariant()
[IO.File]::WriteAllText("$zip.sha256","$hash  qwen4-native-runtime-windows-x64-bootstrap.zip`n",(New-Object Text.UTF8Encoding($false)))
Write-Output "$zip SHA256=$hash"
