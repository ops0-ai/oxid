## What and why

<!-- What does this change, and what problem does it solve? Link the issue: "Fixes #123". -->

## How it was tested

<!-- The commands you ran and what they showed. -->

- [ ] `cargo fmt --all -- --check`
- [ ] `cargo clippy --all-targets -- -D warnings`
- [ ] `cargo test --all-features` (or the test files this touches: `cargo test --test <name>`)
- [ ] PostgreSQL tests with `OXID_TEST_PG_URL`, if this touches state or locking
- [ ] A new or changed test fails without this change

## Checklist

- [ ] CHANGELOG.md has a line for anything a user can notice (newest version section: Added, Changed, Fixed, Security or Known limits)
- [ ] Design doc in `docs/design/` for a feature or a behavior change (link it), or not needed
- [ ] Docs updated (`README.md`, `docs/`) if commands, flags or output changed
- [ ] Any difference from Terraform or OpenTofu behavior is described above
- [ ] No secrets, state files, plan files or provider binaries are committed

See [CONTRIBUTING.md](https://github.com/ops0-ai/oxid/blob/main/CONTRIBUTING.md) for details.
