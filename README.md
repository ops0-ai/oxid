<!-- markdownlint-disable -->
<a href="https://oxid.sh"><img src=".github/banner.svg" alt="oxid: infrastructure as code for AI agents" width="100%"/></a>

<p align="center">
<a href="https://github.com/ops0-ai/oxid/releases/latest"><img src="https://img.shields.io/github/v/release/ops0-ai/oxid?style=for-the-badge&color=F07A3E" alt="Latest release"/></a>
<a href="https://github.com/ops0-ai/oxid/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/ops0-ai/oxid/ci.yml?branch=main&style=for-the-badge&label=tests" alt="Tests"/></a>
<a href="https://github.com/ops0-ai/oxid/commits/main/"><img src="https://img.shields.io/github/last-commit/ops0-ai/oxid/main?style=for-the-badge" alt="Last commit"/></a>
<a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue?style=for-the-badge" alt="License: Apache-2.0"/></a>
</p>

<p align="center">
<a href="https://oxid.sh/docs"><b>Docs</b></a> ·
<a href="#quick-start"><b>Quick start</b></a> ·
<a href="docs/migrating.md"><b>Migrate from Terraform or OpenTofu</b></a> ·
<a href="docs/agents.md"><b>Use with AI agents</b></a> ·
<a href="#faq"><b>FAQ</b></a> ·
<a href="CHANGELOG.md"><b>Changelog</b></a>
</p>
<!-- markdownlint-restore -->

**Infrastructure as code for AI agents.** Run your Terraform and OpenTofu configurations with a
lock per resource, so agents can change infrastructure side by side, and every change is on record
in SQL.

> **One binary. Your `.tf` files and providers. State in SQLite or PostgreSQL.**

oxid is an open-source infrastructure as code (IaC) engine. It reads your Terraform and OpenTofu
HCL, talks to the same providers directly, and keeps state as one row per resource in a real
database, so people, CI and AI agents can plan and apply against one state at the same time.

![An AI agent and a person share one oxid workspace; oxid query shows who did what](examples/agents/demo.gif)

## Why oxid

- **Agents don't block each other.** An apply locks only the resources it changes. Two agents on
  different resources run at the same time; on the same resource, the second is refused and told
  who holds it.
- **No stale plans.** If anything a saved plan changes or reads has moved since it was made, the
  apply is refused.
- **Branches can't undo each other.** Each resource records the git commit that wrote it. A plan
  from a branch that lacks a coworker's commit cannot delete or revert their resource; the refusal
  says who wrote it and how to move forward ([safe concurrency](docs/concurrency.md)).
- **Secrets encrypted at rest.** With a passphrase or a KMS key, the secrets in state are
  encrypted on the client, on SQLite and PostgreSQL ([encryption](docs/encryption.md)).
- **Every change is on record.** State and run history live in SQLite or PostgreSQL, and
  `oxid query` answers who changed what, and why.
- **Move with evidence.** `oxid migration verify` plans your workspace with OpenTofu and with oxid
  on a copy of the state and lists every difference, before you switch
  ([migrating](docs/migrating.md#6-the-guided-migration-oxid-migration)).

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

On an existing project, `oxid init` imports your Terraform state (local, S3, GCS, Azure Blob
Storage, HTTP, pg, or HCP Terraform; it only reads them); `oxid plan` works at once, and state from a
remote backend stays a read-only mirror until a person cuts it over. To move step by step:

```bash
oxid migration assess                             # ready, degraded or blocked
oxid migration verify -reference-version 1.11.5   # OpenTofu's plan and oxid's, compared
oxid migration freeze -paused "Terraform CI disabled"
oxid migration cutover -reference-version 1.11.5
```

See [migrating](docs/migrating.md).

<details>
<summary><b>Other ways to install</b></summary>
<br/>

- **Homebrew:** `brew tap ops0-ai/tap && brew trust ops0-ai/tap && brew install oxid` (`brew trust`
  only on Homebrew versions that ask for it).
- **Windows**, in PowerShell: `irm https://raw.githubusercontent.com/ops0-ai/oxid/main/install.ps1 | iex`
  (see [Windows](docs/windows.md)).
- **Binaries** on the [releases page](https://github.com/ops0-ai/oxid/releases), signed: see
  [verifying a release](docs/verifying-a-release.md).

The script needs `bash` and `curl` (minimal images such as Alpine or `debian:slim` lack them); on
Linux with a glibc older than 2.28 it installs the static musl build.

</details>

## Status

Pre-1.0; see the [latest release](https://github.com/ops0-ai/oxid/releases/latest). Every run records who started it (the agent, person or CI
job, the reason, the machine) and the git commit it applied. Agent names are attribution, not
authentication, except on PostgreSQL with [enforced writes](docs/postgresql.md#enforced-writes-setup-roles-and-writer-logins),
where the database checks each login's scope.

Provisioners run the commands your configuration names, for agents too: apply only
configurations you trust ([state and safety](docs/state-and-safety.md#provisioners-run-what-the-configuration-names)).

Not supported yet: WinRM provisioner connections and variables in module sources,
among others. Run `oxid init` and `oxid plan` on a copy of your project first; see
[compatibility](docs/compatibility.md). macOS, Linux and [Windows](docs/windows.md). Upgrading from 0.11.3:
[read this first](docs/migrating.md#upgrading-from-oxid-0113) (saved plans must be made again, and
on PostgreSQL run `oxid state migrate` first); from 0.10:
[this](docs/migrating.md#upgrading-from-oxid-010).

## Learn more

- [Docs](https://oxid.sh/docs)
- [Using oxid from an agent](docs/agents.md), and the [two-agent demo](examples/agents)
- [How it works](docs/how-it-works.md)
- [State, guardrails and crash safety](docs/state-and-safety.md), [safe concurrency](docs/concurrency.md), [encryption at rest](docs/encryption.md), [PostgreSQL for teams](docs/postgresql.md), [security](docs/security.md)
- [Migrating from Terraform or OpenTofu, and upgrading](docs/migrating.md)
- [Claude Code skill, GitHub Action and Atlantis](integrations)
- [CHANGELOG](CHANGELOG.md)

## FAQ

### What is oxid?

An open-source (Apache-2.0) infrastructure as code engine for people and AI agents that runs
Terraform and OpenTofu configurations. It parses your `.tf` files itself, talks to the same
providers over the provider protocol, and stores state in SQLite or PostgreSQL, one row and one
lock per resource, instead of a state file.

### Is oxid a Terraform or OpenTofu alternative?

Yes. oxid is an open-source Terraform and OpenTofu alternative that keeps state in a database
(SQLite or PostgreSQL), one row per resource, instead of a state file. It runs your existing
configurations and the same providers from one binary, with no `terraform` or `tofu` underneath. A few features are not supported yet: check the
[compatibility list](docs/compatibility.md) and run `oxid init` and `oxid plan` on a copy first.

### Can I bring my existing Terraform state?

Yes. `oxid init` imports it from local, S3, GCS, Azure Blob Storage, HTTP, pg or HCP Terraform,
reading only. Remote state stays a read-only mirror until a person cuts it over (`oxid migration
cutover`, or `oxid apply -take-over`), and you can hand it back to Terraform with `oxid migration
handback` or `oxid state export` ([migrating](docs/migrating.md)).

### How do AI agents use oxid safely?

Each apply locks only the resources it changes, so agents work side by side; a plan that is out of
date is refused instead of applied; and in agent mode oxid refuses commands that need a person or
would print secrets. Every run records who started it ([agents](docs/agents.md)). Agent mode is a
convenience, not a security boundary: encrypt the state and keep the key from the agent
([encryption](docs/encryption.md)).

### Where does the state live, and can I query it?

In SQLite by default, or PostgreSQL for teams. `oxid query` runs SQL over resources, outputs and
run history, for example to see who changed what (on PostgreSQL, run `oxid state setup-query-role`
once first; see [PostgreSQL for teams](docs/postgresql.md)).

### Is oxid free?

Yes. oxid is open source under Apache-2.0, built and maintained by [ops0](https://ops0.com).

## Built by ops0

<a href="https://ops0.com"><img src="https://avatars.githubusercontent.com/u/195469402?s=120&v=4" alt="ops0" width="60" align="left"/></a>

oxid is built and maintained by [ops0](https://ops0.com), and released as open source under
Apache-2.0: the engine, the PostgreSQL backend and everything in this repository.
<br clear="left"/>

## Contributing

Issues and pull requests are welcome: start with [CONTRIBUTING.md](CONTRIBUTING.md), and report
security issues as [SECURITY.md](SECURITY.md) says. Thanks to everyone who has contributed:

<a href="https://github.com/ops0-ai/oxid/graphs/contributors">
  <img src="https://contrib.rocks/image?repo=ops0-ai/oxid&max=24" alt="Contributors"/>
</a>

## License

[Apache-2.0](LICENSE). Terraform and OpenTofu are trademarks of their respective owners.
