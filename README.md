<p align="center">
  <h1 align="center">Oxid</h1>
  <p align="center">
    <strong>Open-source infrastructure-as-code engine for your existing Terraform configs, with your infrastructure state in a real database.</strong>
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

Oxid reads your existing `.tf` files, talks directly to any Terraform provider via gRPC, and stores state in SQLite or PostgreSQL. No Terraform or OpenTofu binary required.

```bash
curl -fsSL https://raw.githubusercontent.com/ops0-ai/oxid/main/install.sh | bash
```

## Your Terraform configs, with state in a real database

Oxid runs the same `.tf` files and the same providers as Terraform and OpenTofu. What changes is underneath: every resource is a versioned row, every run locks only what it touches, every download is verified, and anything Oxid can't evaluate stops the run instead of becoming a guess.

```console
$ oxid apply -t aws_instance.api        # agent A
$ oxid apply -t aws_s3_bucket.logs      # agent B, same state, same time
✓ both run: they lock different rows

$ oxid apply                             # agent C, plan made 10 minutes ago
Error: aws_instance.api changed in state after this plan was made (another run?). Re-run apply.

$ oxid query "SELECT address, version FROM resources WHERE resource_type = 'aws_instance'"
```

## Speed

Measured against current releases: Oxid 0.5.0, Terraform 1.17.3 and OpenTofu 1.13.11 on an Apple M3 Max (16 cores). Wall-clock seconds on the same generated configuration, providers already cached. 1,000 resources is the median of 5 runs; 5,000 is one run. Raw results are in [`bench/results/`](bench/results/).

**1,000 resources**

| step | Oxid | Terraform | OpenTofu | Oxid vs Terraform | Oxid vs OpenTofu |
|---|---:|---:|---:|---:|---:|
| init | 0.06s | 0.54s | 0.06s | 9.0× | same |
| first apply | 1.03s | 10.98s | 1.37s | 11× | 1.3× |
| no-op plan | 0.36s | 0.92s | 0.88s | 2.6× | 2.4× |
| no-op plan, refresh off | 0.26s | 0.80s | 0.75s | 3.1× | 2.9× |

**5,000 resources**

| step | Oxid | Terraform | OpenTofu | Oxid vs Terraform | Oxid vs OpenTofu |
|---|---:|---:|---:|---:|---:|
| init | 0.08s | 0.75s | 0.10s | 9.4× | 1.3× |
| first apply | 3.22s | 145s | 5.62s | 45× | 1.7× |
| no-op plan | 1.50s | 3.55s | 3.38s | 2.4× | 2.3× |
| no-op plan, refresh off | 1.01s | 2.61s | 2.72s | 2.6× | 2.7× |

The provider here (`null_resource` chains from `bench/gen.py`) makes no network calls, so these numbers measure the engine: parsing, graph walking, provider calls and state writes. Against a real cloud the API calls take most of the time, and the gap narrows. Reproduce with `bench/run.sh 1000 oxid terraform tofu`. Destroy is not measured in these runs.

## State as a database

One row per resource instead of one JSON file. Terraform and OpenTofu keep a workspace's state as one document behind one lock. Oxid keeps it in SQLite locally or PostgreSQL for teams, with a version on every row.

- **Terraform / OpenTofu:** run A locks the whole state. Run B waits, even if it changes something else.
- **Oxid:** A and B lock only their own rows and run together. Run C wants a row A holds, so C is refused with the holder's name.

| | Terraform / OpenTofu | Oxid |
|---|---|---|
| Stale plans | One lock covers the whole run, so other runs wait while you review the plan. A saved plan is refused if the state changed since. | Other runs keep working while you review. At lock time, apply refuses if any resource it will change has a newer version than the plan saw, including after another run replaced it. |
| Crashed runs | A stuck lock blocks the whole workspace until someone force-unlocks it. | Locks are renewed while a run is alive and expire after 2 hours. `oxid state unlock <address>` frees one resource. Ctrl-C finishes in-flight work, saves it and releases the locks. |
| Asking questions | `terraform show` and `jq`. | `oxid query` runs SQL in a read-only transaction. On PostgreSQL it can run as its own reader role. |
| Upgrades | State format versions inside the file. | Versioned, additive migrations. 0.4 databases upgrade in place; an older Oxid refuses a newer schema instead of damaging it. |
| History | Only what your backend keeps. | Every change is a row with the attribute diff, plus a workspace lineage and serial. |

## Guardrails

Built for runs nobody is watching. When agents and pipelines apply changes, a wrong guess costs more than a stopped run. Each of these was checked against OpenTofu's behaviour.

- **Verified providers.** Every download is checked against the registry's SHA-256, the GPG-signed `SHA256SUMS` and `.terraform.lock.hcl`. Cached providers are hashed again on every run, so a swapped binary is caught. Zip entries can't escape the cache, and a version string can't become a path.
- **No open provider port.** Oxid connects to each provider over its own Unix socket, as OpenTofu does. Earlier versions relayed through a localhost TCP port that any user on the machine could reach.
- **Fails closed.** Unknown functions, undeclared variables, unsupported blocks, unknown arguments, failed validation rules and wrong variable types stop the plan. `try()` and `can()` don't hide typos.
  ```
  Error: null_resource.a: Unsupported argument "trigers"
  ```
- **Secrets tracked by reference.** A value is sensitive when it comes from a sensitive variable or attribute, through any function, local or loop. It's masked in plans, saved plan files, `state show` and logs, and an output that exposes one must say `sensitive = true`.
- **Removed means destroyed.** Resources dropped from config, or a lowered `count`, are planned as deletes and destroyed before anything they depend on is replaced. Adding or removing `count` moves the resource instead of recreating it.
- **A crash is an error, not a hang.** If a provider dies mid-apply, the run fails within seconds and keeps what finished. Large integers like `1e20` reach providers exactly.

## What stays the same

Nothing to rewrite. Oxid reads your `.tf` and `.tf.json` files, `.tfvars` and `TF_VAR_*` variables, and talks to the same providers over tfplugin5 and tfplugin6: any namespace, `registry.terraform.io` or `registry.opentofu.org`, with aliases. `oxid init` imports existing Terraform state. There's no Terraform binary involved, and the license is Apache-2.0.

## Not yet

Where Oxid stops with an error today:

- Modules, `dynamic` blocks and provisioners
- `moved`, `import`, `removed` and `check` blocks
- Implied moves for `for_each` changes (only `count` today)
- Some outputs OpenTofu accepts, where Oxid can't tell exactly which part holds a secret
- Registry service discovery and private registry auth
- Integers past 64 bits are approximated

PostgreSQL users with sensitive outputs must set `OXID_STATE_ENCRYPTION_KEY` before their first 0.5 apply.

## Using Oxid from a coding agent

Oxid is built for runs nobody is watching. An agent can:

- install it with `curl -fsSL https://raw.githubusercontent.com/ops0-ai/oxid/main/install.sh | bash`
- apply without a prompt: `oxid apply --auto-approve`
- read machine output: `oxid plan --json`, `oxid output --json`, `oxid query --format json "SELECT ..."` (stdout holds only the JSON; progress goes to stderr)
- branch on exit codes: `oxid plan --detailed-exitcode` and `oxid drift` exit 0 for no changes or drift, 1 for an error, 2 when there are changes or drift; a declined apply prompt exits 1
- name itself in lock messages: set `OXID_AGENT_ID=<name>`, and a blocked run reports which agent holds the lock
- work alongside other agents on one state: runs lock only the resources they change, and an apply whose plan went stale is refused instead of overwriting newer work

## FAQ

**Is Oxid a drop-in replacement for Terraform?** For configurations that use what Oxid supports, yes: it reads the same `.tf` files and runs the same providers, and `oxid init` imports existing Terraform state. Modules, `dynamic` blocks, `moved`/`import`/`removed`/`check` blocks and provisioners are not supported yet; Oxid stops with an error naming them.

**Does it work with OpenTofu providers and registries?** Yes. Providers from `registry.terraform.io` and `registry.opentofu.org`, in any namespace, over plugin protocols 5 and 6.

**How is this different from the `pg` backend in Terraform or OpenTofu?** That backend stores the whole state as one document in one row behind one lock. Oxid stores one row per resource with a version, so runs that touch different resources proceed in parallel and stale plans are refused.

**Is it faster than OpenTofu?** Somewhat. At 1,000 resources, first apply is 1.3× and a no-op plan 2.4× faster; init is the same. Against Terraform 1.17.3 the gap is larger (11× on first apply). See [Speed](#speed).

**Is it open source?** Yes, Apache-2.0.

## Get Started

```bash
cd your-terraform-project/
oxid init       # download providers, import existing state
oxid plan       # preview changes
oxid apply      # apply infrastructure
```

Oxid reads your existing `.tf` files, `.tfvars` and `TF_VAR_*` environment variables as they are. Not everything Terraform supports is implemented yet: modules, `dynamic` blocks, `moved`/`import`/`removed`/`check` blocks, provisioners, template directives, splat expressions outside references and many built-in functions. Oxid stops with an error naming what it cannot handle rather than planning something wrong, so try `oxid plan` on a configuration before relying on it.

**[Full documentation at oxid.sh/docs](https://oxid.sh/docs)**

## Key Features

### Blast Radius Analysis

See exactly what breaks before you touch anything:

```bash
$ oxid blast-radius aws_vpc.main

  Severity: HIGH  (32 resources, 3 levels deep)

  Types: 4 aws_subnet, 3 aws_route_table, 1 aws_eks_cluster, 1 aws_eks_node_group...

  Depth 1 - direct dependent (10 resources):
    ~ aws_internet_gateway.main
    ~ aws_subnet.private[0]
    ~ aws_security_group.eks_cluster
    ...

  Depth 2 - transitive dependent (12 resources):
    ~ aws_eks_cluster.main
    ~ aws_nat_gateway.main[0]
    ...
```

Reverse mode shows upstream dependencies:

```bash
$ oxid blast-radius aws_eks_node_group.main --why

  Dependencies of aws_eks_node_group.main
  14 upstream dependencies, 2 levels deep
```

Works with resource types too: `oxid blast-radius aws_subnet`



### Resource Change History

Full audit trail for every resource. Track tag changes, instance type changes, scaling events:

```bash
$ oxid history aws_vpc.main

  2026-05-07T10:30:02+00:00 ~  update  (2h ago)
    id: vpc-0626c706762a661e9
    cidr_block: 10.0.0.0/16
    tags: {"env":"prod","iac":"oxid"}
    changes:
      ~ tag "iac" = "terraform" -> "oxid"

  2026-05-07T08:15:00+00:00 +  create  (4h ago)
    id: vpc-0626c706762a661e9
    cidr_block: 10.0.0.0/16
    tags: {"env":"prod","iac":"terraform"}
```

Query history with SQL:

```sql
oxid query "SELECT address, action, captured_at FROM resource_history ORDER BY captured_at DESC"
```



### Structured JSON Logging

Write structured logs for Datadog, Splunk, ELK, or OpenTelemetry:

```bash
oxid apply --log-file ./oxid.log
```

Every event includes resource address, resource ID, action, provider, and timing:

```json
{"timestamp":"...","level":"INFO","fields":{"event":"resource.apply.complete","address":"aws_vpc.main","resource_id":"vpc-0626c706762a661e9","action":"update","provider":"hashicorp/aws","elapsed_secs":1.2}}
```

### Terraform/OpenTofu Log Bridge

Already using Terraform or OpenTofu? Pipe their JSON output through `oxid watch` to get structured logs without changing your workflow:

```bash
terraform apply -auto-approve -json | oxid watch --log-file ./tf.log
tofu apply -auto-approve -json | oxid watch --log-file ./tf.log
```



### SQL-Queryable State

```sql
-- Find all t3.micro instances
oxid query "SELECT address FROM resources WHERE attributes_json->>'instance_type' = 't3.micro'"

-- Resources missing tags
oxid query "SELECT address FROM resources WHERE attributes_json->'tags' = '{}'"

-- Count by resource type
oxid query "SELECT resource_type, COUNT(*) FROM resources GROUP BY resource_type"
```

Columns keep their `SELECT` order, and `WITH ... SELECT` works. Results are JSON values: numbers (PostgreSQL `numeric` as the nearest floating-point number
unless it is an integer), binary columns (`bytea`, SQLite blobs) as lowercase hex, timestamps as
text. A PostgreSQL column of a type oxid cannot show is an error; cast it (`col::text`).

### Smart Apply

Oxid only sends changed resources to providers. Unchanged resources are skipped entirely - no provider API calls, no noise in the output:

```
Plan: 0 to add, 1 to change, 0 to destroy.

aws_vpc.main: Updating...
aws_vpc.main: Update complete after 0s [id=vpc-0626c706762a661e9]

Apply complete! Resources: 0 added, 1 changed, 0 destroyed. Total time: 0s.
```

## All Commands

```bash
oxid init                              # initialize providers and state
oxid init -upgrade                     # allow provider versions other than the locked ones
oxid plan                              # preview changes
oxid plan --detailed-exitcode          # exit 2 when there are changes, 0 when none
oxid apply                             # apply changes
oxid destroy                           # tear down infrastructure
oxid state list                        # list managed resources
oxid state list --filter aws_vpc       # by type (or type=, status=, module=)
oxid state show <address>              # show resource details
oxid state unlock <address>            # release a lock left by a crashed run
oxid state setup-query-role            # PostgreSQL: read-only role for `oxid query`
oxid query "SQL"                       # query state with SQL
oxid blast-radius <resource>           # downstream impact analysis
oxid blast-radius <resource> --why     # upstream dependency chain
oxid blast-radius --plan               # blast radius for planned changes
oxid history <resource>                # resource change audit trail
oxid drift                             # detect drift (exit 2 when found)
oxid sync                              # sync from Terraform remote backend
oxid output --json                     # show outputs (Terraform-compatible)
oxid watch                             # watch Terraform/OpenTofu JSON output
oxid graph                             # dependency graph (DOT format)
oxid providers                         # required providers, source and locked version
oxid workspace new|select|list|delete  # workspaces; the selected one applies to every command
oxid validate                          # validate configuration
```

## PostgreSQL for Teams

```bash
export OXID_DATABASE_URL="postgres://user:pass@host:5432/dbname"
oxid init   # tables created automatically
```

Sensitive outputs are stored encrypted with pgcrypto (`pgp_sym_encrypt`, AES-256) under the
passphrase in `OXID_STATE_ENCRYPTION_KEY`. Set it to a long random secret (e.g.
`openssl rand -hex 32`), the same for everyone who applies to this state, and keep it out of the
database URL. Without it, an apply that has a sensitive output fails at the end (its resources
are saved) and the output is not stored; oxid never stores one in clear text on PostgreSQL. The
key is sent to the database server with each statement that encrypts or decrypts, so whoever can
read the server's statement logs can see it. pgcrypto is installed once per database in the
`public` schema (`CREATE EXTENSION pgcrypto WITH SCHEMA public` if oxid's user may not).
Outputs that earlier versions encrypted with a key derived from `OXID_DATABASE_URL` still read, and are
re-encrypted with the new key when next written.

Only outputs are encrypted. Resource attributes (`attributes_json`, including values the provider
marks sensitive such as passwords) are stored as plain JSON on both backends, as in Terraform
state: protect the database (or `.oxid/oxid.db`) accordingly. On SQLite, sensitive outputs are
plain text too.

`oxid query` runs inside a read-only transaction. On PostgreSQL, also give it its own role that
can read oxid's tables and nothing else, once per schema. The strong setup gives the role a
login, so a query runs with no way back to oxid's own database user:

```bash
OXID_QUERY_ROLE_PASSWORD='...' oxid state setup-query-role
export OXID_QUERY_DATABASE_URL='postgres://oxid_query_<database>_<schema>:...@host:5432/dbname'
```

`setup-query-role` creates `oxid_query_<database>_<schema>` (lowercase, e.g.
`oxid_query_infra_public`) with `USAGE` on the schema and `SELECT` on oxid's tables in it (not
on other tables in the schema), and lets oxid's user switch to it. With
`OXID_QUERY_DATABASE_URL` set, `oxid query` logs in as that role. The password is sent in an
`ALTER ROLE` statement: if your server logs DDL (`log_statement`), set it with your own tools
instead.

Without a password the role is `NOLOGIN` and `oxid query` switches to it with `SET ROLE`. That
is weaker: a query can switch back to oxid's user through functions that run SQL text, and
although oxid refuses the results when that happens, the query has already run. Without the
role at all, queries run as oxid's own user and only a name-based denylist of server functions
(`pg_terminate_backend`, `pg_read_file`, `set_config`, `ts_stat`, ...) stands in the way, which
is easy to get around: `oxid query` is then not reliably read-only. For any database other
people can query through oxid, use the login
setup. The SQL, if you prefer to run it yourself:

```sql
CREATE ROLE oxid_query_<database>_<schema> LOGIN PASSWORD '...';   -- or NOLOGIN
GRANT oxid_query_<database>_<schema> TO <oxid user>;
GRANT USAGE ON SCHEMA <schema> TO oxid_query_<database>_<schema>;
GRANT SELECT ON <schema>.resources, <schema>.workspaces, ... TO oxid_query_<database>_<schema>;
```

Re-run it after upgrading oxid, so tables added by new versions are readable.

## Contributing

We welcome contributions! Here's how:

- **Try it** - Run `oxid plan` against your Terraform projects and report what works
- **Report bugs** - [Open an issue](https://github.com/ops0-ai/oxid/issues)
- **Test providers** - Try AWS, GCP, Azure, Kubernetes, Cloudflare
- **Submit PRs** - Code contributions welcome

### Build from Source

```bash
# Prerequisites: Rust 1.93+, protoc
git clone https://github.com/ops0-ai/oxid.git
cd oxid
cargo build --release
```

## License

Apache-2.0. See [LICENSE](LICENSE).

---

<p align="center">
  <a href="https://oxid.sh">oxid.sh</a> | Built by <a href="https://ops0.com">ops0.com</a>
</p>
