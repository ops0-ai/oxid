# Contributing to Oxid

Thanks for helping. The most useful thing you can do is run `oxid plan` against a real
configuration and [open an issue](https://github.com/ops0-ai/oxid/issues/new/choose) with what
worked and what didn't. Pull requests are welcome too.

By taking part you agree to follow the [Code of Conduct](CODE_OF_CONDUCT.md). Report security
problems privately, as [SECURITY.md](SECURITY.md) describes, never in a public issue.

## Development setup

Oxid pins its tools with [mise](https://mise.jdx.dev) in [`mise.toml`](mise.toml): Rust 1.93.1
and protoc (protobuf) 29.3.

```bash
mise install      # installs the pinned Rust and protoc
```

Without mise you need:

- **Rust 1.93 or newer**, through [rustup](https://rustup.rs). CI builds with the latest stable.
- **protoc**, the protobuf compiler. `build.rs` uses it to generate the gRPC client from
  `proto/tfplugin5.proto` and `proto/tfplugin6.proto`. On macOS `brew install protobuf`; on
  Debian or Ubuntu `sudo apt-get install -y protobuf-compiler` (what CI does).

Releases are built for Linux and macOS; there is no Windows build.

## Build, test and lint

CI ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) runs the checks below, plus
`cargo check --all-targets`, `cargo build --release` and `cargo audit`. A pull request must pass
all of them.

```bash
cargo build                                    # debug build, target/debug/oxid
cargo fmt --all -- --check                     # formatting
cargo clippy --all-targets -- -D warnings      # lints; warnings fail the build
cargo test --all-features                      # every test (CI also sets OXID_TEST_PG_URL)
```

[AGENTS.md](AGENTS.md) lists the same gates with `--all-features` on clippy too, plus the
provider matrix and benchmark scripts for larger changes.

The full test suite is large. While you work, run the file you are changing:

```bash
cargo test --test dag_test                     # one test file
cargo test --test safety_test journaled        # tests in one file whose name contains "journaled"
```

Use the debug build for tests: the crash-safety tests inject faults through `OXID_TEST_FAULT`,
which release builds compile out.

Some tests run OpenTofu: the `state export` tests plan the exported state with `tofu` or
`terraform` and fail under CI without one. CI installs OpenTofu 1.11.5.

### Where tests live

- `tests/*.rs`: integration tests, one file per area (`dag_test.rs`, `safety_test.rs`,
  `state_backend_test.rs`, `provider_compat_test.rs`, and so on). Most new tests go here.
- `tests/common/mod.rs`: shared helpers, including `pg_url()`.
- `tests/fixtures/`: configurations the tests read (modules, `.tf.json`, functions corpus).
- `tests/e2e/`: end-to-end fixtures and scripts that download real providers. See
  [tests/e2e/README.md](tests/e2e/README.md).
- A few modules in `src/` also have `#[cfg(test)]` unit tests.

### PostgreSQL tests

The PostgreSQL backend tests run only when `OXID_TEST_PG_URL` points at a server
(`OXID_TEST_PG_URL=postgres://... cargo test --all-features`); without it they print a skip
message and pass, except under CI. [AGENTS.md](AGENTS.md#quality-gates) has the `docker run`
line for a throwaway server and what the database user needs.

## Adding a provider compatibility case

There are three places, from cheapest to most realistic:

1. **Offline, in `tests/provider_compat_test.rs`.** For schema conversion, proposed new state,
   block normalization and source resolution. These need no network. Add a `#[test]` next to
   the closest existing one.
2. **A real provider, in `tests/e2e/provider_matrix.sh`.** Each case runs init, plan, apply, a
   no-change plan and destroy. To add one:
   - write a `cfg_<name>()` function that prints a minimal `main.tf`, with the provider's
     `source` and an exact `version` in `required_providers`;
   - add `<name>` to the default `CASES` list and to the usage comment at the top;
   - if the case creates anything outside the work directory (cloud or Docker resources), gate
     it on an environment variable in `run_case` and add a `cleanup_<name>()` that removes
     everything even when the run fails. Also add `<name>` to the two `case $c in aws|gcp|docker...`
     lines in `run_case`, which register and call the cleanup functions.

   Run it with `tests/e2e/provider_matrix.sh <name>`. It uses `target/release/oxid` unless you
   set `OXID_BIN` to an absolute path, for example `OXID_BIN=$PWD/target/debug/oxid`.
3. **A registry module compared with OpenTofu, in `tests/fixtures/modules/compat/<case>/`.**
   `tests/e2e/modules_compat.sh` plans each case with both tools and compares `modules.json`,
   `validate`, the human plan and the plan JSON. It calls no cloud API and creates nothing. CI
   runs the `null-label` and `dir-template` cases. Run one with
   `OXID_BIN=target/debug/oxid tests/e2e/modules_compat.sh <case>` (needs `tofu` on `PATH`).

If you found a difference from OpenTofu that you can't fix, a failing case in an issue is still
very useful.

## Design docs

Small fixes need no design doc. A change that adds a feature, changes behavior users rely on,
or touches state, locking or the provider protocol starts with one:

1. Open an issue first so we can agree the problem is worth solving.
2. Write `docs/design/NNNN-<slug>.md`, numbered after the latest one in
   [docs/design/](docs/design/). It covers what changes, which files, the interfaces between
   parts, the tests that prove it and what is out of scope.
3. Get it reviewed and commit it before building.

The process is described in [AGENTS.md](AGENTS.md). The design principles are in
[docs/standards/constitution.md](docs/standards/constitution.md): smallest useful slice,
short-lived branches, correctness before speed, and compatibility with Terraform and OpenTofu.

## Commits

Conventional prefixes, imperative mood, a subject under 72 characters:

```
feat: record run provenance from the CLI
fix: tag only TF_APPEND_USER_AGENT for providers
docs: note mixed oxid versions on one PostgreSQL state
test: allow for socket buffers in the unread OTLP body check
```

Mention proto changes, state schema migrations or new binaries in the body.

**CHANGELOG.** A change users can notice gets an entry in [CHANGELOG.md](CHANGELOG.md) in the
same commit, under Added, Changed, Fixed, Security or Known limits of the newest version section (a
maintainer moves it if the release needs a new section). If upgrading needs action from users,
add it under "Upgrading from ...". Write what the user sees, not how the code changed.

## Pull requests and review

- Keep a pull request to one logical change, small enough to review in one sitting.
- Every behavior change comes with a test that fails without it.
- All CI checks pass: fmt, clippy with `-D warnings`, tests, the release build and
  `cargo audit`.
- Reviewers go through [docs/standards/rust-code-quality-checklist.md](docs/standards/rust-code-quality-checklist.md):
  no `unwrap()` on I/O or user input, errors with `.context()`, no new `#[allow(...)]` without
  a reason, and so on.
- Anything that writes state must fail with a clear error rather than guess. Partial failures
  must be reported, never hidden.
- Compatibility matters: when Oxid and OpenTofu behave differently, say so in the pull request
  and, if it stays, under Known limits in the CHANGELOG.
- Never commit secrets, state databases (`.oxid/`), plan files or provider binaries.

Larger changes get several review passes before merge, as [AGENTS.md](AGENTS.md) describes.

## Where to start in the code

[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) maps the pipeline (config, DAG, providers,
planning, the walker, state) and the files behind each step.

## License

Oxid is Apache-2.0. Contributions are accepted under the same license
([LICENSE](LICENSE), section 5).
