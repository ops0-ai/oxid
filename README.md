<p align="center">
  <h1 align="center">Oxid</h1>
  <p align="center">
    <strong>Infrastructure as code, built for AI agents.</strong>
  </p>
  <p align="center">
    An open-source engine in Rust that runs your Terraform-language configurations from one binary, with state in SQLite or PostgreSQL, one versioned row per resource.
  </p>
  <p align="center">
    <a href="https://oxid.sh/docs/quickstart">Quick start</a> |
    <a href="https://oxid.sh/for-agents">For agents</a> |
    <a href="https://oxid.sh/terraform-state-database">State as a database</a> |
    <a href="https://oxid.sh/security">Security</a> |
    <a href="https://oxid.sh/docs">Docs</a>
  </p>
  <p align="center">
    <a href="https://github.com/ops0-ai/oxid/releases"><img src="https://img.shields.io/github/v/release/ops0-ai/oxid?style=flat-square&color=blue" alt="Release"></a>
    <a href="https://github.com/ops0-ai/oxid/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-green?style=flat-square" alt="License"></a>
    <a href="https://github.com/ops0-ai/oxid/stargazers"><img src="https://img.shields.io/github/stars/ops0-ai/oxid?style=flat-square" alt="Stars"></a>
  </p>
</p>

---

Oxid is an open-source infrastructure-as-code engine for the agentic era: it runs Terraform and OpenTofu configurations with the same providers, from one binary, and keeps state in SQLite or PostgreSQL with a versioned row and a lock per resource, so AI agents and people can change infrastructure safely. It reads `.tf` files itself and talks to providers directly over gRPC, with no `terraform` or `tofu` binary underneath.

- **Agent-ready CLI.** `--auto-approve`, JSON on standard output, exit codes to branch on, and `OXID_AGENT_ID` on every lock and run.
- **State as a database.** SQLite locally or PostgreSQL for teams. One versioned row per resource, a lock per resource, a history of every change, and read-only SQL over all of it.
- **Fails closed.** Anything Oxid can't evaluate stops the run with an error naming it. Secrets stay masked, provider downloads are signature-checked, and stale plans are refused.

## Try it in 60 seconds

No cloud account needed: this uses the `random` provider.

```bash
curl -fsSL https://raw.githubusercontent.com/ops0-ai/oxid/main/install.sh | bash

mkdir oxid-demo && cd oxid-demo
cat > main.tf <<'EOF'
resource "random_pet" "server" {
  prefix = "web"
}

resource "random_password" "db" {
  length = 20
}
EOF

oxid init                     # download and verify the provider
oxid apply --auto-approve     # create both resources
oxid query "SELECT address, attributes_json->>'result' AS result FROM resources WHERE resource_type = 'random_password'"
oxid plan --detailed-exitcode # exit 0: nothing left to change
```

The query shows the password as `(sensitive value)`.

## Use it on your project

```bash
cd your-terraform-project/
oxid init      # download and verify providers, import existing Terraform state
oxid plan      # preview changes (writes no resource state)
oxid apply     # apply them
```

For a team, point Oxid at PostgreSQL: `export OXID_DATABASE_URL=postgres://...` ([details](docs/postgresql.md)).

## Give it to your agent

```bash
export OXID_AGENT_ID=my-agent
oxid plan --detailed-exitcode        # 0 no changes, 1 error, 2 changes
oxid plan --json                     # Terraform's JSON plan format
oxid apply -json -auto-approve       # streaming JSON lines, as tofu apply -json
oxid apply --auto-approve -input=false -lock-timeout=5m
oxid output --json
oxid query --format json "SELECT address, resource_type FROM resources"
oxid query --schema                  # the tables and columns a query can read
oxid drift                           # exit 2 when real infrastructure drifted
```

- Standard output holds only the JSON; progress and errors go to standard error.
- Each apply locks only the resources it changes, so agents on different resources run at the same time. A blocked run names the agent that holds the lock (`OXID_AGENT_ID` is self-reported, not authenticated).
- An apply whose plan went stale is refused instead of writing over newer work, and the error gives the exact command to plan again.
- `runs.agent_id` records which agent ran what, refused applies included, and `runs.error_code` why a run failed or was refused (`lock_held`, `plan_stale`, ...). The next command reports a run that crashed and what it left unsaved.
- For a human checkpoint: `oxid plan -out=tfplan`, review with `oxid show tfplan`, then `oxid apply tfplan` applies exactly that plan, or refuses if anything changed since.
- `plan --json`, `show --json` and saved plan files contain secret values, as Terraform's do: keep them out of chat transcripts and commits.

Exit codes, flags and an AGENTS.md snippet: [oxid.sh/for-agents](https://oxid.sh/for-agents).

## State you can query

```bash
oxid query "SELECT resource_type, COUNT(*) FROM resources GROUP BY resource_type"
oxid history aws_instance.api        # every change to one resource
oxid blast-radius aws_vpc.main       # what depends on it
```

Every create, update and delete is journaled before the provider call, so after a crash the next run lists what may exist but is not in state and won't create it twice. [State, guardrails and crash safety](docs/state-and-safety.md).

## Compatibility and limits

Oxid reads `.tf`, `.tf.json`, `.tofu` and `.tofu.json` files, `.tfvars`, `-var`, `-var-file` and `TF_VAR_*`, and uses any provider from `registry.terraform.io` or `registry.opentofu.org` over plugin protocols 5 and 6. The built-in functions are checked against `tofu console` on 1,914 cases. `oxid init` imports existing Terraform state (the `default` workspace; others with `oxid import tfstate`); `oxid state export -out=terraform.tfstate` writes Oxid's state back out as a Terraform state file.

Modules work as in OpenTofu: local paths, registry modules (registry.opentofu.org by default, or any registry host), `git::` and `https://` archives, with `count`, `for_each`, `depends_on`, `providers` and nested modules. `oxid init` installs them into `.terraform/modules` and pins each by hash. `dynamic` blocks, template directives, `moved` and `removed` blocks, preconditions and postconditions, `replace_triggered_by`, `lifecycle { destroy = false }`, `terraform_data` and `terraform_remote_state` (local and s3 backends) all run.

Provider-defined functions (`provider::<name>::<function>`, also with an alias) call the provider that `required_providers` names in the calling module, as OpenTofu does: `oxid init` installs and locks a provider used only for its functions.

Not supported yet, and Oxid stops with an error naming them: `check`, `import` and `ephemeral` blocks, provisioners, override files, the built-in `terraform` provider's functions, modules in YAML configurations, module sources other than local, registry, git and https (`s3::`, `gcs::`, `hg::`), and variables in a module's `source` or `version`. Full list: [Language support](https://oxid.sh/docs/language-support). Run `oxid plan` on a configuration before relying on it.

## Install

```bash
curl -fsSL https://raw.githubusercontent.com/ops0-ai/oxid/main/install.sh | bash
```

Or with Homebrew:

```bash
brew install ops0-ai/tap/oxid
```

macOS and Linux (x86-64 and ARM64). The script checks the release's SHA-256. Binaries and checksums are on the [releases page](https://github.com/ops0-ai/oxid/releases). To build from source: Rust 1.93+ and `protoc`, then `cargo build --release`.

## Documentation

- [oxid.sh/docs](https://oxid.sh/docs)
- [Using Oxid from an agent](https://oxid.sh/for-agents)
- [Commands and features](docs/commands.md)
- [State, guardrails and crash safety](docs/state-and-safety.md)
- [PostgreSQL for teams](docs/postgresql.md)
- [FAQ](docs/faq.md) and [CHANGELOG](CHANGELOG.md)

## Contributing

Run `oxid plan` against your projects and [open an issue](https://github.com/ops0-ai/oxid/issues) with what works and what doesn't. Pull requests are welcome; see [AGENTS.md](AGENTS.md).

## License

Apache-2.0. See [LICENSE](LICENSE).

---

<p align="center">
  <a href="https://oxid.sh">oxid.sh</a> | Built by <a href="https://ops0.com">ops0.com</a>
</p>
