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

## Why Oxid?

| | Terraform / OpenTofu | Oxid |
|---|---|---|
| State | One JSON document per workspace | Rows in SQLite (local) or PostgreSQL (teams), one per resource, with a version number |
| Concurrent applies | One lock for the whole state | Locks only the resources a run changes; applies on different resources run in parallel |
| Stale writes | Last writer wins inside a lock | Apply refuses if a resource changed between plan and lock |
| Provider Protocol | Terraform core plus providers | Direct gRPC to the same providers (tfplugin5/6), no Terraform binary |
| Provider supply chain | SHA-256, GPG, `.terraform.lock.hcl` | Same checks, compatible lock file |
| Unsupported config | Error | Error (Oxid never guesses a value it cannot evaluate) |
| Queryable State | `terraform show` | SQL queries in a read-only transaction |
| Resource History | No built-in audit trail | Full change history with attribute diffs |
| Blast Radius | No native support | Forward + reverse dependency analysis with depth levels |
| Drift Detection | Manual plan comparison | Built-in `oxid drift` command |
| Sensitive Outputs | Stored as plain text in state | PostgreSQL: encrypted with pgcrypto (AES-256) under your `OXID_STATE_ENCRYPTION_KEY`; SQLite: plain text, like Terraform. Resource attributes are not encrypted on either |
| Structured Logging | `TF_LOG` env var, unstructured text | JSON log file with resource IDs, actions, timing (Datadog/Splunk/OTel ready) |
| License | BSL / MPL | Apache-2.0 |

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

Results are JSON values: numbers (PostgreSQL `numeric` as the nearest floating-point number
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
oxid apply                             # apply changes
oxid destroy                           # tear down infrastructure
oxid state list                        # list managed resources
oxid state show <address>              # show resource details
oxid state unlock <address>            # release a lock left by a crashed run
oxid state setup-query-role            # PostgreSQL: read-only role for `oxid query`
oxid query "SQL"                       # query state with SQL
oxid blast-radius <resource>           # downstream impact analysis
oxid blast-radius <resource> --why     # upstream dependency chain
oxid blast-radius --plan               # blast radius for planned changes
oxid history <resource>                # resource change audit trail
oxid drift                             # detect configuration drift
oxid sync                              # sync from Terraform remote backend
oxid output --json                     # show outputs (Terraform-compatible)
oxid watch                             # watch Terraform/OpenTofu JSON output
oxid graph                             # dependency graph (DOT format)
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
