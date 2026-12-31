# Windows

From 0.11.1 oxid runs natively on Windows x86_64 (Windows 10 and later, and Windows Server
2016 and later). On Windows on ARM the x86_64 build runs under emulation. WSL works as on Linux.

## Install

In PowerShell:

```powershell
irm https://raw.githubusercontent.com/ops0-ai/oxid/main/install.ps1 | iex
```

The script downloads `oxid-windows-amd64.zip` from the latest release, checks it against its
`.sha256`, puts `oxid.exe` in `%LOCALAPPDATA%\oxid\bin` and adds that directory to your user
`PATH` (open a new terminal afterwards). `OXID_VERSION` picks a release (`$env:OXID_VERSION =
"v0.11.1"`) and `INSTALL_DIR` another directory.

By hand: download `oxid-windows-amd64.zip` from the
[releases page](https://github.com/ops0-ai/oxid/releases), check it
(`Get-FileHash -Algorithm SHA256 oxid-windows-amd64.zip` against the `.sha256` file, or with
cosign as in [verifying a release](verifying-a-release.md)), unzip `oxid.exe` into a directory
of your choice and add that directory to `PATH` (Settings, System, About, Advanced system
settings, Environment Variables).

```powershell
oxid --version
```

`oxid.exe` has no Authenticode signature (releases are signed with Sigstore instead, see
[verifying a release](verifying-a-release.md)), so Windows SmartScreen may warn the first time
you run a copy downloaded with a browser ("More info", then "Run anyway"), and some antivirus
products may hold it for a scan. `install.ps1` downloads with PowerShell, which does not mark
the file as downloaded from the internet.

## What differs from Linux and macOS

| Area | On Windows |
|---|---|
| Providers | oxid downloads the `windows_amd64` build of each provider and reaches it over go-plugin's automatic mutual TLS on a loopback port, as Terraform and OpenTofu do. A provider too old to offer TLS is refused. |
| `local-exec` | Without `interpreter`, commands run with `cmd /C`, OpenTofu's default on Windows. Set `interpreter = ["PowerShell", "-Command"]` for PowerShell. |
| Ctrl-C | Ctrl-C and Ctrl-Break stop a run the same way: providers are asked to stop, what they report is saved, state locks are released. Closing the console window stops it at once, as a second Ctrl-C does, since Windows ends the process a few seconds later. Providers and `local-exec` commands run in Job Objects: an interrupt kills them with what they started, and providers also die with oxid however it ends. |
| Killed runs | The locks of a run that was killed (Task Manager, a crash) are taken over when their lease expires; on Linux and macOS oxid takes them over at once when the process is gone. |
| File permissions | The state database (with its `-wal` and `-shm` files), plan files, logs and the working directory (`.oxid`) are created with an access list for their owner and SYSTEM only, in place of the permissions inherited from the parent directory. oxid does not warn about an existing file that others can read, as it does on Unix. |
| CLI configuration | `%APPDATA%\tofu.rc` (or `terraform.rc`) and the `*.tfrc` files of `%APPDATA%\terraform.d` (`credentials.tfrc.json` among them), unless `TF_CLI_CONFIG_FILE` names one. |
| Provider directories | `%APPDATA%\terraform.d\plugins` and `%APPDATA%\HashiCorp\Terraform\plugins`, besides the ones you configure. |
| Module downloads | Credentials from `%USERPROFILE%\_netrc` (or `NETRC`). A symlink in a module archive is extracted as a copy of the file it names (inside the package). |
| Path functions | `pathexpand` uses `HOME`, then `USERPROFILE`. `abspath` and `path.cwd` return `/`-separated paths, `dirname` and `pathexpand` `\`-separated ones, and `basename` and `dirname` take both separators, as OpenTofu on Windows does. |

## Migration and saved plans (0.11.4)

`oxid migration assess`, `verify` and the saved-plan key file work on Windows, with these limits:

- `oxid migration verify -reference-version` downloads the pinned OpenTofu for windows amd64.
  Its temporary directory and the plan key file next to the database
  (`.oxid\oxid.db.plan-keys\`) are created with an owner-only access list; oxid cannot check
  the permissions of an existing one on Windows, as it does on Unix.
- `verify` copies the configuration tree into the temporary directory: a deep module tree can
  pass the 260-character path limit, and the copy then fails, unless long paths are enabled.
- The end-to-end scripts (`tests/e2e/*.sh`, `verify_fixtures.sh` among them) do not run on
  Windows.

## Tests

CI runs `cargo clippy` and `cargo test --all-features` on `windows-latest` with PostgreSQL and
OpenTofu. The bash scripts under `tests/e2e/`, and the tests that drive unix shells, signals
(the `kill -9` crash tests) or file modes, are unix only and marked `#[cfg(unix)]`.
