# Install oxid on Windows (x86_64; Windows 11 on ARM runs it under emulation):
#   irm https://raw.githubusercontent.com/ops0-ai/oxid/main/install.ps1 | iex
# OXID_VERSION picks a release (such as v0.11.1); INSTALL_DIR where (default
# %LOCALAPPDATA%\oxid\bin, added to the user PATH). With gh signed in, the zip's signature is
# verified too; OXID_REQUIRE_SIGNATURE=1 fails the install when it cannot be.
# In a script block, so `irm | iex` leaves no variables or preferences in the caller's session.
& {
  $ErrorActionPreference = 'Stop'
  $ProgressPreference = 'SilentlyContinue'
  $Repo = 'ops0-ai/oxid'
  $Artifact = 'oxid-windows-amd64'

  $Arch = if ($env:PROCESSOR_ARCHITEW6432) { $env:PROCESSOR_ARCHITEW6432 } else { $env:PROCESSOR_ARCHITECTURE }
  if ($Arch -eq 'ARM64') {
    # Windows 10 on ARM emulates 32-bit x86 only; x64 emulation came with Windows 11 (build 22000).
    if ([Environment]::OSVersion.Version.Build -lt 22000) {
      throw 'oxid needs x64 emulation on ARM64, which needs Windows 11; use WSL on Windows 10'
    }
  } elseif ($Arch -ne 'AMD64') {
    throw "Unsupported architecture: $Arch"
  }

  $VersionRe = '^v\d+\.\d+\.\d+(-[0-9A-Za-z.]+)?\z'
  # Native commands: their stderr must not become a terminating error on Windows PowerShell 5.1.
  function Invoke-Native([scriptblock]$Command) {
    $ErrorActionPreference = 'Continue'
    & $Command
    $LASTEXITCODE
  }
  # Retried like install.sh's curl --retry 3.
  function Get-Url([string]$Uri, [string]$OutFile) {
    for ($i = 1; ; $i++) {
      try { Invoke-WebRequest -UseBasicParsing $Uri -OutFile $OutFile; return }
      catch { if ($i -ge 4) { throw } Start-Sleep -Seconds $i }
    }
  }
  if ($env:OXID_VERSION) {
    $Version = 'v' + $env:OXID_VERSION.TrimStart('v')
    if ($Version -notmatch $VersionRe) {
      throw "OXID_VERSION must look like v0.11.1 or v0.11.1-rc.1, got: $env:OXID_VERSION"
    }
  } else {
    Write-Host 'Fetching latest oxid release...'
    # The releases/latest page redirects to .../releases/tag/<tag>, without the API's rate limit.
    $Version = ''
    try {
      $Head = Invoke-WebRequest -UseBasicParsing -Method Head "https://github.com/$Repo/releases/latest"
      # The final URL: ResponseUri on Windows PowerShell 5.1, RequestMessage.RequestUri on pwsh 7.
      $Final = if ($Head.BaseResponse.ResponseUri) { $Head.BaseResponse.ResponseUri } else { $Head.BaseResponse.RequestMessage.RequestUri }
      $Version = ([string]$Final).Split('/')[-1]
    } catch { }
    if ($Version -notmatch $VersionRe -and $env:GITHUB_TOKEN) {
      $Version = (Invoke-RestMethod -Headers @{ Authorization = "Bearer $env:GITHUB_TOKEN" } "https://api.github.com/repos/$Repo/releases/latest").tag_name
    }
    if ($Version -notmatch $VersionRe) {
      throw "Could not determine the latest version (got: $Version); set OXID_VERSION, or GITHUB_TOKEN to ask the API"
    }
  }

  $InstallDir = if ($env:INSTALL_DIR) { $env:INSTALL_DIR } else { Join-Path $env:LOCALAPPDATA 'oxid\bin' }
  Write-Host "Installing oxid $Version (windows/amd64)..."

  $Url = "https://github.com/$Repo/releases/download/$Version/$Artifact.zip"
  $Tmp = Join-Path ([IO.Path]::GetTempPath()) ([Guid]::NewGuid())
  New-Item -ItemType Directory -Path $Tmp | Out-Null
  try {
    $Zip = Join-Path $Tmp "$Artifact.zip"
    $Size = try { [int64]("$((Invoke-WebRequest -UseBasicParsing -Method Head $Url).Headers['Content-Length'])") } catch { 0 }
    Write-Host ("Downloading $Artifact.zip" + $(if ($Size -gt 0) { ' ({0:N1} MB)' -f ($Size / 1e6) } else { '' }) + '...')
    Get-Url $Url $Zip
    Get-Url "$Url.sha256" "$Zip.sha256"
    $Sum = (Get-Content -Raw "$Zip.sha256").Trim()
    # The checksum file must cover exactly our archive (an empty file must not "pass").
    if ($Sum -notmatch "^([0-9a-fA-F]{64}) [ *]$Artifact\.zip$") {
      throw "Malformed checksum file for $Artifact.zip; aborting install"
    }
    $Want = $Matches[1].ToLower()
    $Got = (Get-FileHash -Algorithm SHA256 $Zip).Hash.ToLower()
    if ($Got -ne $Want) { throw "Checksum verification FAILED for $Artifact.zip; aborting install" }
    Write-Host 'Checksum verified.'

    # The keyless signature that release.yml made at this tag (every Windows zip has one).
    $Doc = "https://github.com/$Repo/blob/main/docs/verifying-a-release.md"
    if ((Get-Command gh -ErrorAction SilentlyContinue) -and (Invoke-Native { gh auth status *> $null }) -eq 0) {
      $Code = Invoke-Native { gh attestation verify $Zip --repo $Repo --signer-workflow "$Repo/.github/workflows/release.yml" --source-ref "refs/tags/$Version" > $null }
      if ($Code -ne 0) { throw "Signature verification FAILED for $Artifact.zip (gh attestation verify); aborting install" }
      Write-Host "Signature verified (GitHub attestation by release.yml at $Version)."
    } elseif ($env:OXID_REQUIRE_SIGNATURE -eq '1') {
      throw "gh (signed in) is not on PATH, and OXID_REQUIRE_SIGNATURE=1 is set; aborting install"
    } else {
      Write-Host "Notice: gh (signed in) is not on PATH; only the checksum was checked. To verify the signature by hand: $Doc"
    }

    Expand-Archive -Path $Zip -DestinationPath $Tmp -Force
    New-Item -ItemType Directory -Force -Path $InstallDir | Out-Null
    Move-Item -Force (Join-Path $Tmp 'oxid.exe') (Join-Path $InstallDir 'oxid.exe')
  } finally {
    Remove-Item -Recurse -Force $Tmp -ErrorAction SilentlyContinue
  }

  Write-Host ''
  Write-Host "oxid $Version installed to $InstallDir\oxid.exe"
  # The user PATH as stored (unexpanded, keeping its REG_EXPAND_SZ type and %VAR% entries).
  $Key = [Microsoft.Win32.Registry]::CurrentUser.OpenSubKey('Environment', $true)
  $Old = [string]$Key.GetValue('Path', '', [Microsoft.Win32.RegistryValueOptions]::DoNotExpandEnvironmentNames)
  if (($Old -split ';') -notcontains $InstallDir) {
    $Kind = if ($Old) { $Key.GetValueKind('Path') } else { [Microsoft.Win32.RegistryValueKind]::ExpandString }
    $New = if ($Old) { "$InstallDir;$Old" } else { $InstallDir }
    $Key.SetValue('Path', $New, $Kind)
    $env:Path = "$InstallDir;$env:Path"
    Write-Host "Added $InstallDir to your user PATH: new terminals find oxid (sign out and in if one does not)."
  }
  $Key.Close()
  Write-Host "Run 'oxid --version' to verify."
}
