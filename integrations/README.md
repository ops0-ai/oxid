# Integrations

Ways to run oxid from coding agents and CI with a human in charge of every change.
Steps marked 0.9 need oxid 0.9.0 or later; the rest work with 0.8.0.

## Claude Code skill: `claude-code/oxid/`

Copy the directory into a project as `.claude/skills/oxid/` (or `~/.claude/skills/oxid/`
for all your projects). Claude Code loads it when a task involves oxid; `/oxid` loads it by
hand. It sets no `allowed-tools`: it grants no permissions, and your permission mode decides
whether an oxid command asks first. In the default mode it asks; in `auto` mode a classifier
decides, `bypassPermissions` does not ask, and answering "Yes, and don't ask again" saves a rule
that stops the question. A broad `Bash(oxid *)` allow rule also covers `oxid apply`. For hard
blocks that hold in every mode, add deny rules such as `Bash(oxid apply *)`,
`Bash(oxid destroy *)` and `Bash(oxid state unlock *)` to `permissions.deny`. To record the
agent without a prefix on every command, set `OXID_AGENT_ID` in the project's
`.claude/settings.json` under `env`; teammates get it once they trust the folder, and
`.claude/settings.local.json` overrides it.

It makes the agent plan to a file, show the plan, apply only that file after an explicit
yes, set `OXID_AGENT_ID` and (0.9) `--reason` on every command, wait or report on a held
lock instead of unlocking it, plan again after a stale-plan refusal, answer state
questions with read-only `oxid query`, and stay away from the outputs that hold secrets.

## Codex: `codex/AGENTS.md`

The same rules as plain Markdown. Append it to the `AGENTS.md` at the root of the
project (Codex reads `AGENTS.md` files from the project root down to the working
directory).

## GitHub Actions: `github-actions/`

A composite action that installs a pinned oxid release, checks its SHA-256 against the
release's `.sha256` file (and, if you give one, your own pinned hash) and, from 0.10.0, its
signature (`gh attestation verify` against `release.yml` at that tag; a job with a
`permissions:` block needs `attestations: read`), sets
`OXID_AGENT_ID` and `OXID_REASON`, and runs `oxid plan -out` with the plan in the job
summary. Add `.oxid/`, `tfplan` and `*.tfplan` to the repository's `.gitignore`, or every `oxid init`
warns that git does not ignore them. Examples:

- `examples/oxid-plan.yml`: plan on pull requests, `contents: read` only.
- `examples/oxid-apply.yml`: plan on push to main, then apply after a reviewer approves
  the `production` environment. The apply job plans again and applies only if its plan
  is the same as the reviewed one (compared by SHA-256 of the full plan, `oxid show -json`
  without its timestamp, sensitive values included).

Things to know:

- State must outlive the runner, so use PostgreSQL (`OXID_DATABASE_URL` as a secret).
  Store the apply job's database URL and cloud write credentials as secrets of the
  `production` environment, not of the repository: only then does the approval gate
  protect them. The plan secret is readable by anyone who can push a branch.
- The reviewed-plan check hashes the full plan, so a change to a sensitive value alone
  between review and apply is detected. Only the hash leaves the runner, but anyone who can
  see the run and guess a weak secret can test the guess against it.
- The plan text in the summary masks sensitive values, but resource names and other
  values are visible to everyone who can see the workflow run (everyone, on a public
  repository).
- The saved plan file holds secrets and is never uploaded as an artifact.
- No `pull_request_target`, and no PR comment (that would need `pull-requests: write`).
- Variables go in `TF_VAR_*`. Put `-var`, `-var-file`, `-c` or `-w` in `TF_CLI_ARGS`
  (every command), not `TF_CLI_ARGS_plan`: the apply must get the same values as the
  plan, or it is refused as stale.

## Atlantis: `atlantis/`

From 0.10.0. A server-side `repos.yaml` with an `oxid` workflow (`init`, `plan -out`,
`show --json`, `apply` of the saved plan), a Dockerfile that adds the oxid release binary,
checksum and signature verified, to the Atlantis image, and the script that replays Atlantis's steps
against PostgreSQL as a release check. PostgreSQL is required. Plan runs code from the pull
request with the server's credentials: read the README before you enable it. See
[`atlantis/README.md`](atlantis/README.md).

## Terragrunt

Not supported yet. Terragrunt reads `oxid -version` as a Terraform version and stops ("older
than the minimum version Terragrunt supports").
