# Atlantis

Run oxid from [Atlantis](https://www.runatlantis.io) pull request workflows.

| File | What it is |
|---|---|
| `repos.yaml` | Server-side repo config with an `oxid` workflow: deepen a shallow clone, `init`, `plan -out $PLANFILE` (with the comment's `-allow-stale-for` flags only), `show --json $PLANFILE > $SHOWFILE`, then `apply $PLANFILE`. |
| `Dockerfile` | The Atlantis image with the checksum-verified oxid release binary added, and `repos.yaml` as its repo config. |
| `replay.sh` | The release check: replays Atlantis's plan and apply steps against PostgreSQL. |

## Set up

```bash
docker build -t atlantis-oxid --build-arg OXID_VERSION=v0.11.0 integrations/atlantis
```

Run it as you run Atlantis today, and give the server `OXID_DATABASE_URL` (and
`OXID_DATABASE_SCHEMA` if you share the database), for example from a secret. For a local trial
against a PostgreSQL without TLS, add `?sslmode=disable` to the URL (oxid verifies TLS for any
server that is not local).

Keep oxid's local files out of the repository, or `init` warns in every pull request comment:

```gitignore
.oxid/
*.tfplan
default.json
```

**Atlantis locks before oxid does.** Atlantis's repo lock lets one pull request at a time plan a
directory and workspace, so oxid's per-resource locks only matter once that is off. For
concurrent pull requests on one directory, run Atlantis with `--disable-repo-locking` (or set
the repo's `repo_locks` mode): oxid then locks only the resources each apply changes.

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
undo a commit this checkout does not contain (`stale_config`). A squash merge of a pull
request is recognized on the main line. Atlantis's merge checkout (`--checkout-strategy=merge`,
a local merge commit never pushed) followed by the forge's merge commit is not yet: the next
change to a resource that pull request wrote is refused once. Comment
`atlantis plan -- -allow-stale-for=<address>`, then `atlantis apply`; later changes need no
flag. Recognising it is future work.
Atlantis's default `--checkout-strategy=branch` clones at depth 1 (it ignores
`--checkout-depth`), and a shallow clone can only prove its parent commit, so the workflow's
first plan step fetches the full history (`git fetch --unshallow`) when the clone is shallow.
Keep that step if you write your own workflow. See
[safe concurrency](../../docs/concurrency.md#atlantis).

### Letting a refused resource through

When a branch must take over a resource another branch wrote (`stale_config`), a human
comments `atlantis plan -- -allow-stale-for=ADDRESS` (one flag per address, in the `=` form; an
address whose key holds a space, a comma or a backslash cannot be passed this way).
The workflow passes only those flags to `oxid plan`, and any other flag fails the step. The
saved plan records them, so `atlantis apply` needs no flags. Pair this with Atlantis's
`apply_requirements: [approved]`, and note that Atlantis checks that the pull request is
approved, not that a later comment's override was: anyone who may comment `atlantis plan` can
add the flag after approval, so review the plan comment before applying (or let only trusted
users plan, with Atlantis's command allowlist). In agent mode oxid refuses to apply such a plan:
the override is for a human.