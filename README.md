<p align="center">
  <h1 align="center">Oxid</h1>
  <p align="center">
    <strong>Infrastructure as a Database (IaaD): run your existing Terraform configs with state kept safely in a real database. The fastest Terraform-compatible engine we've measured.</strong>
  </p>
  <p align="center">
    <a href="https://oxid.sh/docs">Documentation</a> |
    <a href="https://oxid.sh/docs/quickstart">Quick Start</a> |
    <a href="https://oxid.sh/docs/blast-radius">Blast Radius</a> |
    <a href="https://oxid.sh/docs/history">Resource History</a> |
    <a href="https://oxid.sh/docs/logging">Observability</a>
  </p>
  <p align="center">
    <a href="https://github.com/ops0-ai/oxid/releases"><img src="https://img.shields.io/github/v/release/ops0-ai/oxid?style=flat-square&color=blue" alt="Release"></a>
    <a href="https://github.com/ops0-ai/oxid/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-green?style=flat-square" alt="License"></a>
    <a href="https://github.com/ops0-ai/oxid/stargazers"><img src="https://img.shields.io/github/stars/ops0-ai/oxid?style=flat-square" alt="Stars"></a>
  </p>
</p>

---

Oxid runs your existing Terraform and OpenTofu configurations with the same providers, without a Terraform or OpenTofu binary. Its state lives in SQLite or PostgreSQL as one versioned row per resource.

- **State as a database.** Runs lock only the resources they change, stale plans are refused, every create and delete is journaled first so after a crash the next run lists what may exist but isn't in state, and you can query state with SQL.
- **Fast.** Faster than Terraform 1.17.3 and OpenTofu 1.13.11 on every step of our engine benchmark except init at 1,000 resources (OpenTofu 0.01s ahead). See [Speed](#speed).
- **Fails closed.** Provider downloads are signature-checked, secrets are masked, and anything Oxid can't evaluate stops the run with an error instead of a guess.

## Install

```bash
curl -fsSL https://raw.githubusercontent.com/ops0-ai/oxid/main/install.sh | bash
```

macOS and Linux. Binaries and checksums are on the [releases page](https://github.com/ops0-ai/oxid/releases); to build from source you need Rust 1.93+ and `protoc`, then `cargo build --release`.

## Quick start

```bash
cd your-terraform-project/
oxid init       # download and verify providers, import existing Terraform state
oxid plan       # preview changes
oxid apply      # apply them
oxid query "SELECT address, resource_type FROM resources"   # state is a database
```

For teams, point Oxid at PostgreSQL with `OXID_DATABASE_URL=postgres://...` ([details](docs/postgresql.md)). PostgreSQL users with sensitive outputs must set `OXID_STATE_ENCRYPTION_KEY` before their first 0.5 apply.

## Speed

1,000 resources, median of 5 runs, providers that make no network calls (so this measures the engine):

| step | Oxid 0.5.0 | Terraform 1.17.3 | OpenTofu 1.13.11 |
|---|---:|---:|---:|
| first apply | 1.05s | 10.92s | 1.38s |
| no-op plan | 0.36s | 0.93s | 0.89s |
| destroy | 0.21s | 14.00s | 1.32s |

Against real AWS (50 SSM parameters in eu-central-1, three runs), AWS's own API time dominates apply and destroy, so the three engines overlap there; Oxid's no-op plans stayed ahead (4.67–4.83s against 5.44–5.85s). Full tables, the 5,000-resource and dense runs, and how to reproduce: [docs/benchmarks.md](docs/benchmarks.md).

## Compatibility

Oxid reads `.tf`, `.tf.json` and `.tofu` files, `.tfvars` and `TF_VAR_*`, and uses any provider from `registry.terraform.io` or `registry.opentofu.org` over plugin protocols 5 and 6.

Not supported yet, and Oxid stops with an error naming them: modules, `dynamic` blocks, provisioners, `moved`/`import`/`removed`/`check` blocks, `replace_triggered_by`, template directives, splat expressions outside references and many built-in functions. Also missing: `-var`/`-var-file`, registry service discovery and private registry auth; integers past 64 bits are approximated. Run `oxid plan` on a configuration before relying on it.

`oxid init` imports only Terraform's `default` workspace. For each other one, run `terraform workspace select <ws> && terraform state pull > <ws>.tfstate`, then `oxid workspace new <ws> && oxid import tfstate <ws>.tfstate`.

## Using Oxid from an agent

Oxid is built for runs nobody is watching. An agent can:

- install it with `curl -fsSL https://raw.githubusercontent.com/ops0-ai/oxid/main/install.sh | bash`
- apply without a prompt: `oxid apply --auto-approve`
- read machine output: `oxid plan --json`, `oxid output --json`, `oxid query --format json "SELECT ..."` (stdout holds only the JSON; progress goes to stderr)
- branch on exit codes: `oxid plan --detailed-exitcode` and `oxid drift` exit 0 for no changes or drift, 1 for an error, 2 when there are changes or drift; a declined apply prompt exits 1
- name itself in lock messages: set `OXID_AGENT_ID=<name>`, and a blocked run reports which agent holds the lock
- work alongside other agents on one state: runs lock only the resources they change, and an apply whose plan went stale is refused instead of overwriting newer work

## Documentation

- [oxid.sh/docs](https://oxid.sh/docs): full documentation
- [State, guardrails and crash safety](docs/state-and-safety.md)
- [Commands and features](docs/commands.md), including locks, crash recovery and the errored-state file format
- [PostgreSQL for teams](docs/postgresql.md)
- [Benchmarks](docs/benchmarks.md) and [FAQ](docs/faq.md)
- [CHANGELOG](CHANGELOG.md)

## Contributing

Run `oxid plan` against your projects and [open an issue](https://github.com/ops0-ai/oxid/issues) with what works and what doesn't. Pull requests are welcome; see [AGENTS.md](AGENTS.md) for the workflow and quality gates.

## License

Apache-2.0. See [LICENSE](LICENSE).

---

<p align="center">
  <a href="https://oxid.sh">oxid.sh</a> | Built by <a href="https://ops0.com">ops0.com</a>
</p>
