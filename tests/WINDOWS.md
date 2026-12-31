# Tests that do not run on Windows

What is compiled only on Unix (`#![cfg(unix)]` files, `#[cfg(unix)]` tests), why, and what a
port needs. `#[cfg(unix)]` blocks inside a test that runs everywhere (a file mode check, for
example) are not listed: the test itself runs on Windows.

## Ported in 0.11.2 (#85)

Windows CI must confirm each passes there.

| Test | Change | Windows CI must confirm |
|---|---|---|
| `provider_env_test` (3 tests) | The stub provider is a `.cmd` batch file on Windows (`set > env.txt`), which Rust starts through `cmd.exe`; the system variables (`common::system_env`) are kept. | `dev_overrides` finds and starts `terraform-provider-stub.cmd`; the dump has the variables as `NAME=value` lines. |
| `ephemeral_canary_test` (2 tests, plus PostgreSQL twins) | The `local-exec` commands have `cmd /C` forms with no quotes; the system variables are kept. | The commands succeed and fail as on Unix (`f` exits 3); no canary anywhere. The PostgreSQL case of an unwritable errored file stays Unix-only (a read-only directory is an ACL on Windows). |
| `ephemeral_test` (whole file) | `cmd /C` forms of the two checking commands (`findstr` reads `want`); `true` is `exit 0`. | `allowed` shows exactly two suppressed lines; `findstr /x` matches the value. |
| `check_block_test`, `import_block_test`, `plan_modes_test`, `refresh_only_test` | Gate removed: nothing in them needs Unix (built-in `terraform_data`, hashicorp/local). | They pass as they are. |
| `cli_regressions_test`: `values_of_sensitive_attributes_are_masked_in_other_resources`, `removed_resources_keep_their_values_masked` | Gate removed: nothing in them needs Unix. | They pass as they are. |
| `hardening_sec_test`: `local_exec_gets_no_backend_or_key_credentials` | `set > env.txt` on Windows instead of `env > env.txt`. | `OXID_CANARY=kept` is in the dump and no stripped credential is. |

## Still Unix-only

Signals and process groups (a port needs a child started with `CREATE_NEW_PROCESS_GROUP` and
`GenerateConsoleCtrlEvent(CTRL_BREAK_EVENT)`, or `TerminateProcess` for a kill; about half a day
for a shared helper, then each test):

| Test | Reason |
|---|---|
| `signals_test` (whole file) | SIGINT, SIGTERM, SIGHUP, SIGKILL through `libc::kill`, process groups, `openpty`; most cases (SIGHUP, a closed pty) have no Windows equivalent. |
| `ephemeral_resource_test` (whole file) | `interrupt_at_the_prompt*` send SIGINT; the other tests write secrets with `printf`, and `random_password` values hold characters `cmd` interprets, so they need a PowerShell `interpreter`. Also blocked by code: `close_on_interrupt` (`src/executor/ephemeral.rs`) does nothing on Windows, so the interrupt-at-the-prompt test would fail there until it uses `tokio::signal::windows`. |
| `cli_regressions_test`: `ctrl_c_stops_in_flight_work_releases_locks_and_exits_130`, `sigpipe_does_not_kill_a_run` | SIGINT to the process group; SIGPIPE does not exist on Windows. |
| `lifecycle_test`: `providers_die_when_oxid_is_killed`, `first_interrupt_sends_stop_to_providers` (and helpers `children_of`, `alive`) | SIGKILL and SIGINT, `pgrep -P`. A kill port needs a Windows child listing (Toolhelp snapshot). |
| `provenance_cli_test`: `test_cli_interrupted_apply_exports_the_root_span` | SIGINT. |
| `safety_test`: `kill_9_after_an_update_is_reported`, `kill_9_after_create_is_journaled_and_its_locks_reclaimed`, `an_interrupted_run_still_names_the_errored_file` (and helpers `kill_group`, `apply_killed_after`) | The `kill-after-apply` fault ends oxid with SIGKILL and the test checks that signal; SIGINT to the process group. |

Shell-script stubs and `/bin/sh` commands (a port writes a `.cmd` stub or `cmd /C` commands, as
the ported tests above do; small each, but each needs a Windows run to check):

| Test | Reason |
|---|---|
| `provisioner_test` (whole file) | About 30 tests of `local-exec` written for `/bin/sh` (quoting, `$VAR`, `interpreter = ["/bin/sh", "-c"]`), and expected texts that name `/bin/sh`. |
| `live_run_test` (whole file) | Runs `tests/e2e/live/run.sh` with `aws` and `oxid` stubbed by shell scripts. |
| `hardening_sec_test`: `providers_survive_bad_stderr_and_late_stdout`, `provider_debug_output_is_masked_in_every_log` (helper `wrapped_null`) | hashicorp/null wrapped in a shell script that writes raw bytes, then `exec`s the real provider; `cmd` has no `exec` and cannot write arbitrary bytes. Needs a small Rust wrapper binary. |
| `hardening_sec_test`: `azure_cli_gets_no_oxid_secrets`, `azure_cli_calls_are_bounded` (helper `plan_with_az`) | `az` stubbed by a shell script (`exec sleep`, `exec yes`); on Windows oxid runs `az.cmd`, so an `az.cmd` stub would do for the first, a hang and an endless writer for the second. |
| `hardening_sec2_test`: `local_exec_output_is_bounded` | `head -c 8000000 /dev/zero \| tr`; needs a PowerShell `interpreter`. |
| `telemetry_test`: `test_tf_log_keeps_provider_stderr_quiet_without_tf_log_provider` | Shell-script stub provider (`echo >&2`, `sleep 2`); a `.cmd` stub as in `provider_env_test` with `ping -n 3 127.0.0.1` for the sleep. |
| `migration_cutover_test`: `a_write_during_verify_is_not_recorded`, `a_stray_sync_is_never_taken_over` | verify's reference is a `/bin/sh` wrapper that runs `oxid sync` before `exec`ing tofu; a port needs a `.cmd` wrapper. |
| `cli_regressions_test`: `gitignore_hint_does_not_run_the_repositorys_fsmonitor`; `module_install_test`: `test_git_fetch_runs_no_fsmonitor` | The `core.fsmonitor` hook is a shell script; git for Windows runs hooks through its own `sh`, so a port may work as it is but needs checking. |

Same-host reaping of a killed run (Windows does not tell a dead holder's process apart; its
locks and runs wait out the lease there):

| Test | Reason |
|---|---|
| `backup_restore_test`: `integrity_check_after_a_reaped_crash` | The killed apply is reaped (`crashed`) by the next one. |
| `plan_v2_test`: the killed-rekey half of `encrypted_plans_follow_the_data_key_*` | The plan after the killed rekey needs its locks reaped; the first half runs on Windows. |

File modes, symbolic links and devices:

| Test | Reason |
|---|---|
| `cli_regressions_test`: `saved_plans_are_private_and_show_no_secrets`, `state_and_log_files_are_owner_only` | Check 0600 and 0700 modes; Windows has DACLs (`platform_test` checks those with `icacls` for state files and `state export`). |
| `cli_regressions_test`: `destroy_refresh_failure_deletes_nothing` | A mode-000 file the provider cannot read; needs an ACL that denies the user. |
| `hardening_sec2_test`: `workspace_selection_file_is_private` | Mode check. |
| `telemetry_test`: `test_tf_log_path_is_owner_only_appends_and_leaves_stderr_alone` | Mode check. |
| `provider_install_test`: `test_shared_cache_runs_a_private_link_and_reports_open_caches` | Modes 0757/0777 and inode numbers. |
| `provider_install_test`: `test_stale_staging_directories_are_swept` | Sets a directory's mtime through `File::open`, which fails on a directory on Windows. |
| `hardening_sec_test`: `log_files_are_private_and_never_followed`; `hardening_sec2_test`: `pre_011_copy_does_not_follow_a_symlink`; `module_install_test`: `test_git_escaping_symlink_refused`, `test_terraform_get_subdir_through_escaping_symlink_refused`, `test_modules_dir_symlink_refused`; `functions_test`: the dangling link and symlinked `$PWD` parts | Symbolic links (need Developer Mode or an elevated runner on Windows) and `/dev/null`, `/dev/stderr`. |

Not for Windows CI at all: `provisioner_remote_test` (`#![cfg(all(unix, feature = "postgres"))]`)
needs Docker with Linux containers and `ssh-keygen`; Windows runners have no Linux containers.
| `crash_points_test` (whole file) | A killed run's locks are reclaimed at once only by same-host reaping, which is Unix-only; on Windows they wait out the lease, so "run the command again" cannot succeed right after the kill | Same-host holder reaping on Windows (process handle check), or a short test lease plus a wait |
| `ephemeral_test` `test_ephemeral_allowed_sinks_{sqlite,postgres}` | Its `cmd /C` local-exec form fails on Windows CI ("Error running" the command); kept Unix-only until it is debugged on a Windows host | The command form for an ephemeral value in `cmd /C` |
