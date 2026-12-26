param([Parameter(Mandatory=$true)][string]$Cargo,[Parameter(Mandatory=$true)][string]$DllTool)
$ErrorActionPreference='Stop'
$env:RUSTFLAGS='-C dlltool='+$DllTool
$env:Path=(Split-Path $Cargo -Parent)+';'+(Split-Path $DllTool -Parent)+';'+$env:Path
Push-Location -LiteralPath $PSScriptRoot
try {
 & $Cargo test --locked --jobs 3
 if($LASTEXITCODE -ne 0){throw 'Rust test failed'}
 & $Cargo build --release --locked --jobs 3
 if($LASTEXITCODE -ne 0){throw 'Rust build failed'}
}finally{Pop-Location}
