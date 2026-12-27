# Atlantis

Run oxid from [Atlantis](https://www.runatlantis.io) pull request workflows.

| File | What it is |
|---|---|
| `repos.yaml` | Server-side repo config for the repositories you list, with `apply_requirements: [approved, mergeable]` and an `oxid` workflow: deepen a shallow clone, `init -lockfile=readonly`, `plan -out $PLANFILE` (with the comment's `-allow-stale-for` flags only), `show --json $PLANFILE > $SHOWFILE`, then `apply $PLANFILE`. |
| `Dockerfile` | The Atlantis image (pinned by digest) with the oxid release binary added after its checksum and Sigstore signature are verified, and `repos.yaml` as its repo config. |
| `replay.sh` | The release check: replays Atlantis's plan and apply steps against PostgreSQL. |

## Set up

```bash
docker build -t atlantis-oxid --build-arg OXID_VERSION=v0.11.3 integrations/atlantis
```

A build stage checks the release archive against its `.sha256` and its keyless signature
(`cosign verify-blob`, made by `ops0-ai/oxid`'s `release.yml` at that tag), so `OXID_VERSION`
must be v0.10.0 or later. The Atlantis and cosign images are pinned by digest; change a tag and
its digest together.

Replace `github.com/your-org/infra` in `repos.yaml` with your repositories (one entry each), and
commit `.terraform.lock.hcl`: the plan runs `oxid init -lockfile=readonly`, which installs only
the providers the lock file records and fails if the configuration needs any other.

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

## Moving a project's Terraform state

`oxid init` in the plan step imports the project's Terraform state into PostgreSQL the first
time. From 0.11.3, state read from a remote backend (s3, gcs, azurerm, http, pg, HCP Terraform)
is a read-only mirror: plans work, and `atlantis apply` is refused (`mirror_workspace`) until a
person takes the workspace over once. Do that from a checkout of the same repository, with the
server's `OXID_DATABASE_URL` and the project's `OXID_WORKSPACE`, after stopping Terraform's
writers: `oxid sync`, `oxid plan -detailed-exitcode` (exit 0), `oxid apply -take-over`. oxid
detects Atlantis as CI, so a take-over into a SQLite file there is refused.

A `run` step gets none of the project's `extra_args`: write `-backend-config` flags into the
`oxid init` step itself.

`repos.yaml` sets `OXID_WORKSPACE=$WORKSPACE`, which is enough for one project per repository.
With several projects in one repository on one database, give each its own oxid workspace, and
read the project's Terraform workspace with `TF_WORKSPACE`; two projects sharing one would be
refused by oxid's cross-root guard (`state_mismatch`). Here the project at the repository's top
level (`.`) gets `root@default`, `net/prod` gets `net+prod@default` and `net-prod` gets
`net-prod@default`: names stay apart unless a directory name holds `+` or `@` (set
`OXID_WORKSPACE` by hand for such a project):

```yaml
        - env:
            name: OXID_WORKSPACE
            command: 'echo "$(printf %s "$REPO_REL_DIR" | sed "s|^\.$|root|; s|/|+|g")@$WORKSPACE"'
        - env:
            name: TF_WORKSPACE
            command: 'echo "$WORKSPACE"'
```

Use the same two steps in the plan and apply workflows.

## Plan runs code from the pull request

`atlantis plan` (and autoplan) runs code that the pull request supplies, on the Atlantis server,
with the server's environment: `OXID_DATABASE_URL`, `OXID_DATABASE_SCHEMA` and any cloud
credentials. That code is the providers and modules the configuration names, and programs such
as `data "external"`, all before anyone reviews the change. From 0.10.0, `oxid apply` also runs
a configuration's `local-exec` provisioners (plan runs no provisioners). So:

- Let only trusted people plan: list your repositories explicitly in `repos.yaml` (not `/.*/`),
  and use Atlantis's command allowlist (or team allowlist) for who may comment `atlantis plan`.
  `-lockfile=readonly` turns a provider change into a lock file change in the pull request, but
  a pull request that edits both still plans with it.
- Give plans their own database login that cannot apply: after `oxid state setup-roles`, an
  administrator runs `oxid state grant-writer <login> -login -plan-only -workspace <name>` (from
  0.11.2). PostgreSQL then refuses that login's apply, import, `state rm` and lock calls. A plan
  login can still read every value in the state of an unencrypted workspace.
- Give plans read-only cloud credentials, and keep write credentials for apply.
- Keep `apply_requirements: [approved, mergeable]` (set in `repos.yaml`), so a reviewer approves
  before `atlantis apply`.

Atlantis runs plan and apply in one server process, so splitting the database login and cloud
credentials between them needs two Atlantis deployments (or a workflow that switches the
variables in its plan and apply steps).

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
and a new plan applies; that a pull request needing a provider the repository's lock file lacks
fails at `init`; and that the final plan has no changes. It uses its own schema and drops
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
saved plan records them, so `atlantis apply` needs no flags. `repos.yaml` sets Atlantis's
`apply_requirements: [approved, mergeable]`; note that Atlantis checks that the pull request is
approved, not that a later comment's override was: anyone who may comment `atlantis plan` can
add the flag after approval, so review the plan comment before applying (or let only trusted
users plan, with Atlantis's command allowlist). In agent mode oxid refuses to apply such a plan:
the override is for a human.