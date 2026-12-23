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

## What differs from Linux and macOS

| Area | On Windows |
|---|---|
| Providers | oxid downloads the `windows_amd64` build of each provider and reaches it over go-plugin's automatic mutual TLS on a loopback port, as Terraform and OpenTofu do. A provider too old to offer TLS is refused. |
| `local-exec` | Without `interpreter`, commands run with `cmd /C`, OpenTofu's default on Windows. Set `interpreter = ["PowerShell", "-Command"]` for PowerShell. |
| Ctrl-C | Ctrl-C, Ctrl-Break and closing the console window stop a run the same way: providers are asked to stop, state locks are released. Providers and `local-exec` commands run in Job Objects, so what they started is killed with them. |
| File permissions | The state database, plan files, logs and the working directory (`.oxid`) are created with an access list for their owner and SYSTEM only, in place of the permissions inherited from the parent directory. oxid does not warn about an existing file that others can read, as it does on Unix. |
| CLI configuration | `%APPDATA%\tofu.rc` (or `terraform.rc`) and the `*.tfrc` files of `%APPDATA%\terraform.d` (`credentials.tfrc.json` among them), unless `TF_CLI_CONFIG_FILE` names one. |
| Provider directories | `%APPDATA%\terraform.d\plugins` and `%APPDATA%\HashiCorp\Terraform\plugins`, besides the ones you configure. |
| Module downloads | Credentials from `%USERPROFILE%\_netrc` (or `NETRC`). A symlink in a module archive is extracted as a copy of the file it names (inside the package). |
| Path functions | `pathexpand` uses `HOME`, then `USERPROFILE`. `abspath` and `path.cwd` return `/`-separated paths, `dirname` and `pathexpand` `\`-separated ones, and `basename` and `dirname` take both separators, as OpenTofu on Windows does. |

## Tests

CI runs `cargo clippy` and `cargo test --all-features` on `windows-latest` with PostgreSQL and
OpenTofu. The bash scripts under `tests/e2e/`, and the tests that drive unix shells, signals
(the `kill -9` crash tests) or file modes, are unix only and marked `#[cfg(unix)]`.
