# Install oxid on Windows (x86_64):
#   irm https://raw.githubusercontent.com/ops0-ai/oxid/main/install.ps1 | iex
# OXID_VERSION picks a release (such as v0.11.1); INSTALL_DIR where (default
# %LOCALAPPDATA%\oxid\bin, added to the user PATH).
$ErrorActionPreference = 'Stop'
$Repo = 'ops0-ai/oxid'
$Artifact = 'oxid-windows-amd64'

if ($env:PROCESSOR_ARCHITECTURE -ne 'AMD64' -and $env:PROCESSOR_ARCHITEW6432 -ne 'AMD64' `
    -and $env:PROCESSOR_ARCHITECTURE -ne 'ARM64') {
  throw "Unsupported architecture: $env:PROCESSOR_ARCHITECTURE"
}

if ($env:OXID_VERSION) {
  $Version = 'v' + $env:OXID_VERSION.TrimStart('v')
  if ($Version -notmatch '^v\d+\.\d+\.\d+(-[0-9A-Za-z.]+)?$') {
    throw "OXID_VERSION must look like v0.11.1 or v0.11.1-rc.1, got: $env:OXID_VERSION"
  }
} else {
  Write-Host 'Fetching latest oxid release...'
  $Version = (Invoke-RestMethod "https://api.github.com/repos/$Repo/releases/latest").tag_name
}
if (-not $Version) { throw 'Could not determine the latest version' }

$InstallDir = if ($env:INSTALL_DIR) { $env:INSTALL_DIR } else { Join-Path $env:LOCALAPPDATA 'oxid\bin' }
Write-Host "Installing oxid $Version (windows/amd64)..."

$Url = "https://github.com/$Repo/releases/download/$Version/$Artifact.zip"
$Tmp = Join-Path ([IO.Path]::GetTempPath()) ([Guid]::NewGuid())
New-Item -ItemType Directory -Path $Tmp | Out-Null
try {
  $Zip = Join-Path $Tmp "$Artifact.zip"
  Invoke-WebRequest -UseBasicParsing $Url -OutFile $Zip
  $Sum = (Invoke-WebRequest -UseBasicParsing "$Url.sha256").Content
  if ($Sum -is [byte[]]) { $Sum = [Text.Encoding]::ASCII.GetString($Sum) }
  # The checksum file must cover exactly our archive (an empty file must not "pass").
  if ($Sum.Trim() -notmatch "^([0-9a-fA-F]{64}) [ *]$Artifact\.zip$") {
    throw "Malformed checksum file for $Artifact.zip; aborting install"
  }
  $Want = $Matches[1].ToLower()
  $Got = (Get-FileHash -Algorithm SHA256 $Zip).Hash.ToLower()
  if ($Got -ne $Want) { throw "Checksum verification FAILED for $Artifact.zip; aborting install" }
  Write-Host 'Checksum verified.'

  Expand-Archive -Path $Zip -DestinationPath $Tmp -Force
  New-Item -ItemType Directory -Force -Path $InstallDir | Out-Null
  Move-Item -Force (Join-Path $Tmp 'oxid.exe') (Join-Path $InstallDir 'oxid.exe')
} finally {
  Remove-Item -Recurse -Force $Tmp -ErrorAction SilentlyContinue
}

Write-Host ''
Write-Host "oxid $Version installed to $InstallDir\oxid.exe"
$UserPath = [Environment]::GetEnvironmentVariable('Path', 'User')
if (-not (($UserPath -split ';') -contains $InstallDir)) {
  [Environment]::SetEnvironmentVariable('Path', "$InstallDir;$UserPath", 'User')
  Write-Host "Added $InstallDir to your user PATH: open a new terminal, then run 'oxid --version'."
} else {
  Write-Host "Run 'oxid --version' to verify."
}
