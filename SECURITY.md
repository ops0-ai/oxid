# Security policy

## Reporting a vulnerability

Please report security problems privately, not in a public issue, pull request or discussion.

Use GitHub's private advisory flow: on the repository's **Security** tab, choose
**Report a vulnerability**
([direct link](https://github.com/ops0-ai/oxid/security/advisories/new)). Only the maintainers
can read the report.


Include what you can of:

- the Oxid version (`oxid version`), OS and state backend (SQLite or PostgreSQL);
- the steps or a minimal configuration that shows the problem;
- what an attacker needs (local access, write access to the state database, a malicious
  provider or module, and so on) and what they gain.

Leave real secrets, credentials and state files out of the report. If a secret leaked, rotate
it first.

We aim to acknowledge a report within 3 working days, keep you informed while we work on a fix,
and credit you in the advisory unless you ask us not to.

## Supported versions

| Version | Supported |
|---|---|
| 0.11.x (current stable) | Yes |
| 0.10.x | Security fixes until 0.12.0 |
| 0.9.x and older | No, please upgrade |

Fixes ship in a patch release of the current minor line. The previous minor line gets security
fixes until the next minor release; older lines get none.

## Scope

Oxid runs infrastructure changes with your cloud credentials, so these areas matter most. Reports
about any of them are welcome.

**State holds secrets.** Without a key, state is stored as Terraform stores it: resource
attributes (passwords, keys, tokens) are plain JSON, on SQLite in `.oxid/oxid.db` and on
PostgreSQL in oxid's tables. From 0.11, with a key configured (a passphrase, AWS KMS, GCP KMS or
OpenTofu's `encryption` block), secrets are encrypted before they reach the database: sensitive
attributes, values that hold a run's secret, provider private data, the crash journal, sensitive
outputs, saved plan files and errored-objects files. Ids and other attributes stay readable so
`oxid query` works, and backups taken before encryption was turned on keep their plain text. See
[docs/security.md](docs/security.md) and [docs/encryption.md](docs/encryption.md). A secret
written in plain text where a key is configured is a vulnerability. `plan --json` and
`show --json` output contain secret values, as in Terraform. A secret shown where Oxid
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
[docs/commands.md](docs/commands.md#local-directories)).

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

**Releases and installers.** Every release from 0.10.0 is signed keyless by the release
workflow, with build provenance and an SBOM ([docs/verifying-a-release.md](docs/verifying-a-release.md)).
`install.sh`, `install.ps1`, the GitHub Action and the Atlantis image check the published
SHA-256 and, when a verifier is available (`gh` or `cosign`; the Action and the image always, for 0.10.0 and later),
the signature or provenance against that workflow at the release's tag. A way to make one of
them install an archive that the release workflow did not build and sign is in scope.

**CI integrations run code from the pull request.** The GitHub Action and the Atlantis workflow
run `oxid plan` on the pull request's configuration. Plan runs the providers, modules and
`data "external"` programs that configuration names, with the runner's environment: its
database login and cloud credentials. That is expected, as with Terraform; give plan jobs a
plan-only database login (`oxid state grant-writer -plan-only`) and read-only cloud credentials,
and let only trusted users trigger plans. A way for a plan to write state, or for a plan-only
login to apply, take locks or change resources, is in scope. A provider or program the pull
request names doing harm with the rights the plan job was given is not.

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
