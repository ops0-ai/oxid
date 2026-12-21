# Security policy

## Reporting a vulnerability

Please report security problems privately, not in a public issue, pull request or discussion.

Use GitHub's private advisory flow: on the repository's **Security** tab, choose
**Report a vulnerability**
([direct link](https://github.com/ops0-ai/oxid/security/advisories/new)). Only the maintainers
can read the report.

> Maintainers: the button appears only once private vulnerability reporting is enabled in the
> repository's security settings.

Include what you can of:

- the Oxid version (`oxid version`), OS and state backend (SQLite or PostgreSQL);
- the steps or a minimal configuration that shows the problem;
- what an attacker needs (local access, write access to the state database, a malicious
  provider or module, and so on) and what they gain.

Leave real secrets, credentials and state files out of the report. If a secret leaked, rotate
it first.

We will acknowledge the report, keep you informed while we work on a fix, and credit you in the
advisory unless you ask us not to.

## Supported versions

| Version | Supported |
|---|---|
| 0.9 release candidates | Yes, fixes land in the next release candidate |
| 0.8.x (current stable) | Yes |
| 0.7.x and older | No, please upgrade |

## Scope

Oxid runs infrastructure changes with your cloud credentials, so these areas matter most. Reports
about any of them are welcome.

**State holds secrets.** As in Terraform, resource attributes in state (passwords, keys, tokens)
are stored as plain JSON, on SQLite in `.oxid/oxid.db` and on PostgreSQL in oxid's tables.
Sensitive outputs are encrypted on PostgreSQL with `OXID_STATE_ENCRYPTION_KEY`. Saved plan files
and `plan --json` or `show --json` output contain secret values too. A secret shown where Oxid
says it is masked (plan output, `oxid show`, `state show`, logs, `oxid query`) is a
vulnerability, apart from the cases the docs already list: for example error messages stored as
the provider wrote them, and history rows written before an attribute became sensitive (see the
`oxid query` masking notes in [docs/commands.md](docs/commands.md)). Someone who can already read
the state database reading secrets from it is not a vulnerability either.
See [docs/state-and-safety.md](docs/state-and-safety.md) and
[docs/postgresql.md](docs/postgresql.md).

**Provider execution.** Providers are separate programs that Oxid downloads, checks and runs
with your user's rights, talking to them over gRPC. Downloads from a registry are checked
against the registry's signature and the hashes in the lock file. A way to make Oxid run a
provider that fails those checks, or one other than the configuration asked for, is in scope. A
provider you chose doing harm with the rights you gave it is not, nor is a provider loaded from
a local directory you configured, which Oxid trusts as OpenTofu does (see
[docs/commands.md](docs/commands.md#installing-providers-from-local-directories)).

**The `oxid query` sandbox.** `oxid query` should only read, and only redacted data. On SQLite it
runs against an in-memory copy with secrets redacted and only reads allowed. On PostgreSQL it runs
read-only, as the role `oxid state setup-query-role` creates, against redacted views. A query that
writes, reads a secret, or reaches the real state database is a vulnerability. Without the role's
password the PostgreSQL role is switched to with `SET ROLE`, which
[docs/postgresql.md](docs/postgresql.md) already says is not a security boundary.

**PostgreSQL TLS.** For a server that is not local, Oxid verifies TLS (`sslmode=verify-full`)
unless the URL or `PGSSLMODE` asks for something weaker, and warns when it does. A connection
that skips verification without being asked to is a vulnerability. See
[docs/postgresql.md](docs/postgresql.md).

### Run provenance is attribution, not authentication

Run records (`runs.agent_id`, `actor`, `agent`, `reason`, `ci_*`, `cloud_identities` and the
rest) come from environment variables and flags that anyone who can start Oxid can set. Anyone
who can write to `.oxid/oxid.db`, or log in as oxid's PostgreSQL user, can also change rows. A
forged or missing provenance field is therefore expected behavior, not a vulnerability. What
holds up is the PostgreSQL login that wrote the row (`db_user`) and your cloud provider's own
audit log. See
[Run provenance](docs/commands.md#run-provenance-who-and-what-ran-it) in docs/commands.md.

## Out of scope

- Problems in Terraform providers or modules themselves. Report those to their maintainers.
- Denial of service from a configuration you wrote yourself (a huge `count`, say).
- Reports that need an attacker to already have your cloud credentials or shell access as your
  user.
