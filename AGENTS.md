# Repository Guidelines

## Workflow: PRD → Design Doc → Build & Test

1. **PRD** — what and why: the problem, users, requirements with acceptance criteria, phases and gates. PRDs live as shared docs; link them from the design doc.
2. **Design Doc** — how: one file per change set in `docs/design/NNNN-<slug>.md` covering tracks, files each track owns, interface contracts between tracks, quality gates and what is out of scope. Commit it before building.
3. **Build & Test with subagents** — split the design into tracks that own disjoint files and run them in parallel, each in its own git worktree. A track is done only when its gates pass. Tracks that touch the same files run in sequence. The main session merges tracks, wires them together and runs end-to-end tests.

## Review

Every substantial PRD, design doc or code change gets four passes, run strictly in order: two self-reviews, then two cold subagent reviews that get the artifact and the repo but none of the author's reasoning. Fix each pass's findings before starting the next.

## Quality gates

```bash
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features
OXID_TEST_PG_URL=postgres://... cargo test --all-features   # Postgres backend tests
tests/e2e/provider_matrix.sh                                 # real providers, end to end
bench/run.sh 1000 oxid terraform tofu                        # speed against Terraform and OpenTofu
```

Postgres tests locally: start a throwaway server, e.g.
`docker run -d --name oxid-pg -e POSTGRES_USER=oxid -e POSTGRES_PASSWORD=oxid -p 5433:5432 postgres:16`,
then `OXID_TEST_PG_URL=postgres://oxid:oxid@127.0.0.1:5433/oxid cargo test --all-features`. The user
must be able to create schemas and roles (a superuser is simplest), and oxid creates `pgcrypto` itself.
Each test uses its own schema. Without the variable they print `skipped: OXID_TEST_PG_URL unset`
and pass, except under CI (`CI` set), where they fail.

## Standards

- Architecture principles: `docs/standards/constitution.md`
- Rust review checklist: `docs/standards/rust-code-quality-checklist.md`
