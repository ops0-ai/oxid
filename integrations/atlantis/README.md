# Atlantis

Run oxid from [Atlantis](https://www.runatlantis.io) pull request workflows.

| File | What it is |
|---|---|
| `repos.yaml` | Server-side repo config with an `oxid` workflow: `init`, `plan -out $PLANFILE`, `show --json $PLANFILE > $SHOWFILE`, then `apply $PLANFILE`. |
| `Dockerfile` | The Atlantis image with the checksum-verified oxid release binary added, and `repos.yaml` as its repo config. |
| `replay.sh` | The release check: replays Atlantis's plan and apply steps against PostgreSQL. |

## Set up

```bash
docker build -t atlantis-oxid --build-arg OXID_VERSION=v0.11.0 integrations/atlantis
```

Run it as you run Atlantis today, and give the server `OXID_DATABASE_URL` (and
`OXID_DATABASE_SCHEMA` if you share the database), for example from a secret.

**PostgreSQL is required.** Atlantis deletes the checkout after a merge, and plan and apply can
run in different pods, so a SQLite database in the checkout's `.oxid/` is lost. With
PostgreSQL, every pull request plans against the same state, and each resource has its own lock.

The image sets `ATLANTIS_DEFAULT_TF_DISTRIBUTION=opentofu` and `ATLANTIS_DEFAULT_TF_VERSION`:
Atlantis refuses to start without a Terraform or OpenTofu binary, even though the `oxid`
workflow never runs one, so it downloads OpenTofu once at startup.

**Provisioners run on apply.** From 0.10.0, `oxid apply` runs a configuration's `local-exec`
provisioners on the Atlantis server, with its environment (`OXID_DATABASE_URL` and cloud
credentials included). `oxid plan` runs none. Require approval before `atlantis apply`, as for
any pull request whose configuration you have not reviewed.

## Saved plans are checked more strictly than Terraform's

`oxid apply $PLANFILE` refuses the plan if any resource it changes was changed in state after
the plan was made (by another pull request's apply, say), and also if the configuration, a
variable value, the lock file or the workspace changed. In Atlantis, comment `atlantis plan`
again, then `atlantis apply`. With `--checkout-strategy=merge`, a new commit on the base
branch can change the configuration between plan and apply, which makes the plan stale too.

## The replay

```bash
OXID_TEST_PG_URL=postgres://user:pass@127.0.0.1:5432/db integrations/atlantis/replay.sh
```

It reads the steps from `repos.yaml` and runs them with `sh -c` and the variables Atlantis sets
(`WORKSPACE`, `PLANFILE`, `SHOWFILE`, `PULL_NUM` and others), one checkout per pull request
that is deleted after merge, as Atlantis does. It checks that state survives a merged pull
request's deleted checkout; that a plan made stale by another pull request's apply is refused
and a new plan applies; and that the final plan has no changes. It uses its own schema and drops
it if `psql` is on `PATH`. It does not run Atlantis itself, and it does not cover plan and apply
in different pods.

## Terragrunt

Terragrunt is not supported yet: it reads `oxid -version` as a Terraform version and stops. Run
the `oxid` workflow on plain configurations.

## Branches and git history

From 0.11, oxid records the git commit that wrote each resource and refuses a plan that would
undo a commit this checkout does not contain (`stale_config`). Atlantis's merge checkout is
recognized on the main line by its tree. A shallow clone can only prove its parent commit: if
your Atlantis clones are shallow, deepen them in the workflow before `oxid plan`, or deletes of
older resources are refused. See [safe concurrency](../../docs/concurrency.md#atlantis).
