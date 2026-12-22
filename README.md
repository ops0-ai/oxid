# oxid

**Infrastructure as code for AI agents.** Run your Terraform and OpenTofu configurations with a
lock per resource, so agents can change infrastructure side by side, and every change is on record
in SQL.

[![CI](https://github.com/ops0-ai/oxid/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/ops0-ai/oxid/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/ops0-ai/oxid?style=flat-square&color=blue)](https://github.com/ops0-ai/oxid/releases)
[![License](https://img.shields.io/badge/license-Apache--2.0-green?style=flat-square)](LICENSE)

![An AI agent and a person share one oxid workspace; oxid query shows who did what](examples/agents/demo.gif)

## Why oxid

- **Agents don't block each other.** An apply locks only the resources it changes. Two agents on
  different resources run at the same time; on the same resource, the second is refused and told
  who holds it.
- **No stale plans.** If anything a saved plan changes or reads has moved since it was made, the
  apply is refused.
- **Every change is on record.** State and run history live in SQLite or PostgreSQL, and
  `oxid query` answers who changed what, and why.

It runs your existing configurations and the same providers, from one binary, with no `terraform`
or `tofu` underneath.

## Quick start

No cloud account needed: this uses the `random` provider.

```bash
curl -fsSL https://raw.githubusercontent.com/ops0-ai/oxid/main/install.sh | bash

mkdir oxid-quickstart && cd oxid-quickstart
cat > main.tf <<'EOF'
resource "random_pet" "server" {}
EOF

oxid init
OXID_AGENT_ID=my-agent oxid apply -auto-approve
oxid query "SELECT agent_id, operation, status FROM runs"
```

```text
AGENT_ID | OPERATION | STATUS
---------+-----------+----------
my-agent | apply     | succeeded
```

On an existing project, `oxid init` imports your Terraform state; then `oxid plan` and
`oxid apply` as usual. Also: `brew install ops0-ai/tap/oxid`, the container image
`ghcr.io/ops0-ai/oxid`, or binaries on the [releases page](https://github.com/ops0-ai/oxid/releases)
(signed: see [verifying a release](docs/verifying-a-release.md)).

## Status

Pre-1.0. The stable release is 0.10.0. It runs `local-exec` provisioners, ephemeral variables,
`check` and `import` blocks, as OpenTofu 1.11 does, and adds `-replace`, `-refresh-only`,
`-exclude`, private registries, network mirrors and `--json` with stable error codes. Every run
records who started it (the agent, person or CI job, the reason, the machine), tags its calls so
you can find them in CloudTrail and GCP audit logs, and can export traces and run audit events
over OpenTelemetry. Agent names are attribution, not authentication.

Provisioners run the commands your configuration names, for agents too: apply only
configurations you trust ([state and safety](docs/state-and-safety.md#provisioners-run-what-the-configuration-names)).

Not supported yet: `remote-exec` and `file` provisioners, ephemeral resources, override files and
the `cloud` block, among others. Run `oxid plan` on your configuration first; see
[compatibility](docs/compatibility.md). macOS and Linux.

## Learn more

- [Docs](https://oxid.sh/docs)
- [Using oxid from an agent](docs/agents.md), and the [two-agent demo](examples/agents)
- [How it works](docs/how-it-works.md)
- [State, guardrails and crash safety](docs/state-and-safety.md), [PostgreSQL for teams](docs/postgresql.md)
- [Claude Code skill, GitHub Action and Atlantis](integrations)
- [CHANGELOG](CHANGELOG.md)

[Contributing](CONTRIBUTING.md) · [Security](SECURITY.md) · Apache-2.0
