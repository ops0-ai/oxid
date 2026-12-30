# Safe concurrency: branches, CI and agents

New in 0.11. How several people, pipelines and agents apply to one state at the same time, what
oxid refuses, and how to move forward when it does.

## Two kinds of protection

**Locks protect rows.** An apply locks only the resources it changes. Two applies that change
different resources run at the same time. An apply that wants a resource another run holds is
refused (`lock_held`) and told who holds it. A saved plan that state has moved past is refused
(`plan_stale`). See [state and safety](state-and-safety.md).

**The stale-config guard protects other people's commits.** Locks cannot stop this one: A adds a
resource from branch `a` and applies. Later B applies from branch `b`, which never had A's
commit. B's configuration has no block for A's resource, so B's plan deletes it. No lock is
held at that point, so nothing stops B. From 0.11, oxid does: it records on each resource the git
commit that last wrote it, and refuses a plan that would undo a commit the current configuration
does not contain.

## What oxid records

Every resource row, and every run, records the configuration revision that wrote it:

| Column | What it is |
|---|---|
| `config_commit` | the git commit of the configuration directory (`HEAD`) |
| `config_tree` | that commit's tree, so squash merges and rebases can be recognized |
| `config_dirty` | whether the checkout had uncommitted changes in the configuration |
| `config_worktree` | which checkout it was |
| `config_hash` | a hash of the configuration files |
| `config_run_id` | the run that wrote it (on `resources` only) |

Read them with `oxid query`, on SQLite and PostgreSQL (there after `oxid state setup-query-role`):

```bash
oxid query "SELECT address, config_commit, config_dirty, config_run_id FROM resources"
```

Rows written before 0.11, imported from Terraform state, or written from outside a git
repository have no commit.

## What is refused

At plan, and again at apply under the resource locks, oxid refuses (`stale_config`) to:

- **update** a resource whose last writer's commit this configuration does not contain;
- **replace or delete** such a resource;
- **re-create** a resource that a newer configuration deleted;
- forget a resource (a `removed` block, or `lifecycle { destroy = false }` in the configuration
  or only in state: it counts as a delete), or move one with a `moved` block (it counts as an
  update).

"Contains" means the writer's commit is this commit, its parent, or an ancestor of it. A commit
in this history made after the writer's run with exactly the writer's tree counts too, or (with
the full history) one with exactly the writer's configuration files. So a squash merge or a
rebase of the writer's branch is recognized when the main line had not moved in between, or had
moved only outside the configuration's files. A writer that put the configuration back to an
older state (a branch that only deletes a block, or sets an attribute back) is never matched
this way: an older commit with the same files proves nothing. So, without the writer's commit,
a tree this history had more than once, or files an older commit already had, never count.

oxid refuses rather than guesses where history cannot show the order:

- With the writer's commit here, a commit with its tree counts only when it was made after the
  writer's run, and none made before it may have that tree.
- Without the writer's commit, a matching tree proves nothing in a shallow or partial clone
  (one with `extensions.partialClone` or a promisor remote): the older commits it may repeat
  are not there.
- Without the writer's commit in a clone that is not shallow (a partial clone too: it leaves
  out blobs or trees, never commits), the writer is no ancestor of this commit, so when nothing
  matches the change is refused (`not_contained`), however long the history. Only a shallow
  clone, which may be missing the writer, still warns for an update (`shallow`); with the
  writer's commit here, a history longer than 2000 commits still answers
  `history_too_long`.
- Without the writer's commit, files matched in a full window of the commits that touch the
  configuration (100; with the configuration at the repository's root, every commit touches
  it) count for nothing: an older commit with the same files may lie beyond it. The change is
  refused (`not_contained`) unless something else matches.
- Atlantis's merge checkout (a local merge commit, never pushed) followed by the forge's merge
  commit of the branch, and any squash or merge made in the second the writer's run started,
  are refused once: the branch head, made before the run with the writer's tree or files,
  cannot be told from an old state that came back. A human passes `-allow-stale-for=<address>`
  once (in Atlantis, `atlantis plan -- -allow-stale-for=<address>`, then `atlantis apply`).
  Recognising these is future work.

When the main line moved in the configuration's own files before a squash merge or rebase, the
resources that branch wrote are refused once: pass `-allow-stale-for=<address>` for each (the
refusal lists them). Those resources then record the new commit, and later changes need no flag.

**Creating a new resource is never refused.** Two branches that each add a resource can both
apply.

Not checked: `destroy`, `plan -refresh-only` and `apply -refresh-only`, `state rm` and
`state mv`.

A saved plan (`plan -out`) records the revision it was planned from. Apply checks with that
revision only when the plan file is encrypted with the workspace's key (see
[encryption at rest](encryption.md)); a plain plan file's own hash can be recomputed by whoever
edits it, so apply checks the checkout's own revision instead, whose configuration must be the
plan's. A plain plan file is not authenticated: the cloud identities it records (see
[state and safety](state-and-safety.md)) bind only what the file claims, so whoever can edit it
can remove them; set an encryption key to seal plan files. The configuration is also checked to be what oxid loaded: a checkout between loading it
and reading its commit fails the command, and a file marked `skip-worktree` or
`assume-unchanged` with local edits counts as uncommitted.

## The refusal

The refusal names each resource, who last wrote it and when, the commit and run, why this
configuration does not contain it, and the narrowest way forward:

```console
$ oxid apply
Error: Refusing to change resources last written from a configuration this one does not contain:
  - terraform_data.from_a (delete): last written by alice, 3 minutes ago from commit 1a2b3c4d5e6f (run 0b9e5c2e-...); this configuration is at 9a8b7c6d5e4f: it is not in this configuration's history
Merge or rebase onto those commits and plan again (or fetch the full history). To create only your new resources now: `oxid apply -target=terraform_data.from_b`. To apply this configuration over them anyway (taking them over, e.g. after a squash merge of the branch that wrote them), a human passes -allow-stale-for=terraform_data.from_a (or -allow-stale for every one); recorded in the run.
```

"Who" is the run's agent (`OXID_AGENT_ID`, `AI_AGENT` or a detected agent runtime) or actor (`OXID_ACTOR`, the CI actor, `SUDO_USER` or the OS user). When the run came from CI, the CI run URL is named too. These names are attribution, not
authentication: whoever starts oxid can set them.

In the streaming `-json` output of plan, apply and destroy, and in `apply --json`, the error's `details.stale` lists each resource as
`{address, action, last_commit, last_run_id, last_writer, last_written_at, last_ci_run_url,
current_commit, reason}`, and `next` is `ask_human`. `reason` is one of `not_contained`,
`dirty_writer`, `shallow`, `partial_clone`, `history_too_long`, `newer_writer`, `git_failed`
or `unknown_commit` (`git_failed` also when git fails inside the repository, `unknown_commit`
when the configuration is not in one).

A refused plan or apply is recorded as a `refused` run with `error_code` `stale_config`:

```bash
oxid query "SELECT started_at, operation, actor, error_message FROM runs WHERE error_code = 'stale_config'"
```

## How to move forward

Pick the first one that fits:

1. **Merge or rebase.** Bring the other branch's commit into yours (`git merge main`,
   `git rebase main`), then plan again. This is almost always the answer.
2. **Create only your new resources.** When the refusal is only about deletes and your branch adds
   resources, the message names the command: `oxid apply -target=<your new address>`.
3. **Fetch the full history.** A shallow clone cannot prove what it contains. Fetch it
   (`git fetch --unshallow`, or `fetch-depth: 0` in GitHub Actions) and plan again.
4. **Override, as a human.** When you mean to undo or take over the other change (the branch that
   wrote it was abandoned, or its resource now belongs to you), pass
   `-allow-stale-for=ADDRESS` (repeatable) for exactly those resources. `-allow-stale` lets
   every refused change through. If any refused resource is not named by `-allow-stale-for`, the
   run is still refused and nothing is applied. The run records `allow_stale` and
   `provenance_json.stale_overridden` (the addresses):

   ```bash
   oxid apply -allow-stale-for=terraform_data.from_a
   oxid query "SELECT started_at, actor, allow_stale, provenance_json FROM runs WHERE allow_stale"
   ```

In agent mode (`OXID_AGENT_ID` set, or an agent runtime detected), `-allow-stale` and
`-allow-stale-for` are refused with `approval_required`: a person must run the command.

## Walk through it

This runs on one machine with no cloud account: `terraform_data` is built in. Two git worktrees
stand in for two people, and `-w ../state` makes them share one SQLite state (a team shares
PostgreSQL instead, through `OXID_DATABASE_URL`).

```bash
mkdir demo && cd demo
git init -q main && cd main
echo 'resource "terraform_data" "base" { input = "0" }' > main.tf
git add main.tf && git commit -qm base
oxid -w ../state init
oxid -w ../state apply -auto-approve

git worktree add -q ../a -b a
git worktree add -q ../b -b b
```

A adds a resource and applies:

```bash
cd ../a
echo 'resource "terraform_data" "from_a" { input = "a" }' > a.tf
git add a.tf && git commit -qm "add from_a"
oxid -w ../state apply -auto-approve
```

B adds another one. B's branch does not have `from_a`, so B's plan would delete it:

```bash
cd ../b
echo 'resource "terraform_data" "from_b" { input = "b" }' > b.tf
git add b.tf && git commit -qm "add from_b"
oxid -w ../state apply -auto-approve      # refused: stale_config, names from_a and its writer
```

B can create only its own resource now, or merge A first:

```bash
oxid -w ../state apply -auto-approve -target=terraform_data.from_b   # creates from_b only
git merge -q --no-edit a
oxid -w ../state apply -auto-approve      # nothing to delete, nothing refused
```

When both applies plan at the same moment (neither resource exists yet), both succeed: creating
is never refused. The next plan from either branch, before it merges the other, is refused as
above.

## When oxid cannot tell

| Case | Update | Replace, delete, re-create |
|---|---|---|
| The resource has no recorded commit (written before 0.11, imported from Terraform state, or from outside a git repository) | allowed, with a warning | allowed, with a warning |
| The writer's commit is missing from a shallow clone (or, with it here, more than 2000 commits back, or in a partial clone) | allowed with a warning; the row keeps its writer and records the run that changed it. Refused (`newer_writer`) when this commit is not newer than the row's last change (an old job re-run), and with `OXID_STALE_GUARD=strict` | **refused**: fetch the full history |
| This configuration is not in a git repository (a tarball in CI), or git fails | **refused** | **refused** |
| The run that last wrote the resource was deleted from `runs` | checked, with a warning: only commits made after the row's last write count as containing its writer, and whether a later shallow update changed it cannot be checked | as for an update; a re-create whose deleting run is gone is not checked |
| The writer applied uncommitted changes from another checkout | **refused** | **refused** |

A row changed by such a shallow update also needs, from every later configuration, the commit of
the run that changed it: an older checkout that contains the writer but not that commit would undo
the change, so it is refused (`last_change_not_contained`). A depth-1 job of the next commit sees
that commit as its parent and keeps updating.

A writer with uncommitted changes is trusted only by its own checkout. Once that work is committed and the resource is written again by a clean apply, the mark clears and other checkouts can change it.

Outside a git repository, oxid records no commit and refuses nothing, unless a resource was last
written from a git checkout: then a copy without `.git` cannot change it (it can still create new
resources).

When the configuration is inside a repository (a `.git` at or above it) but git fails (git
missing, a timeout, or `dubious ownership` in a CI container whose checkout another user owns),
every plan and apply warns and names git's error: the run records no commit, so the guard
cannot check it. Fix git (for dubious ownership, `git config --global --add safe.directory
<path>`, or run as the checkout's owner).

`OXID_STALE_GUARD=strict` refuses an update over a writer the history here cannot check
instead of warning: in a shallow or partial clone, and also in a full clone when the writer is
more than 2000 commits back. Any other value than `strict` (or unset) is an error. It is off by default, since CI
checkouts are shallow unless told otherwise.

From 0.11.4 the warning for a shallow or partial clone ends "Set OXID_STALE_GUARD=strict to
refuse such updates now: from oxid 0.12.0 they are refused by default.", and each run that warned
records the addresses and reasons (`provenance.details.stale_guard_warning`). Give CI the full
history now (`fetch-depth: 0`, `git fetch --unshallow`) so its jobs keep working then.

## Pinned workspaces

A pin says which commit a workspace must be at least as new as. It is for workspaces where only
the main line may apply (production, say).

```bash
oxid workspace pin origin/main            # a commit or ref of the configuration's repository
oxid workspace pin HEAD -advance          # the pin follows each whole apply
oxid workspace show -json                 # "pin": {"commit": "...", "advance": true}
oxid workspace unpin
```

- Plans and applies are refused (`pin_not_satisfied`) when the configuration's commit does not
  contain the pinned commit. An apply is also refused from a checkout with uncommitted changes.
- With `-advance`, each apply that applies a whole commit moves the pin to that commit, also when it has no changes. A
  `-target` or `-exclude` apply applies only part of a commit, so the pin stays (with a warning).
  Applies to an advancing workspace take the workspace lock, so they run one at a time, and after each whole apply the infrastructure matches the pinned commit.
- Destroy and refresh-only plans are not checked against the pin.
- A CI checkout is often detached with no local branches: pin `HEAD`, a full commit id, or a
  remote branch such as `origin/main`.
- `workspace pin` and `workspace unpin` are refused in agent mode (`approval_required`).

Every `workspace pin` and `unpin` is a run, and an apply that advances the pin records it on its own run, so the pin's history is in `runs`: the commit pinned, the pin removed, and each advance's `from` and `to`, all in `provenance_json.pin`:

```bash
oxid query "SELECT started_at, operation, actor, provenance_json FROM runs WHERE operation IN ('workspace pin', 'workspace unpin', 'apply') AND CAST(provenance_json AS TEXT) LIKE '%\"pin\"%' ORDER BY started_at"
oxid query "SELECT name, pin_commit, pin_advance FROM workspaces"
```

## CI setup

**Give CI the full git history.** A depth-1 clone can prove that it contains its parent commit,
nothing older. In a shallow clone, in-place updates of older resources still apply (with a
warning), but deletes and replaces of resources written before the previous commit are refused
until the history is there.

### GitHub Actions

```yaml
- uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1
  with:
    fetch-depth: 0              # the full history: oxid checks that it contains each writer's commit
    persist-credentials: false
- run: oxid init -input=false
- run: oxid plan -input=false -out=tfplan
```

State must be shared, so set `OXID_DATABASE_URL` (PostgreSQL) from a secret. Applies from
different branches no longer need a `concurrency` group to keep one from undoing the other (see
the known gaps below). Keep one if you want applies in a fixed order; with a pin in advance mode,
oxid runs them one at a time itself.

### Atlantis

Use the `oxid` workflow in [integrations/atlantis](../integrations/atlantis) with PostgreSQL.
Atlantis's merge checkout (`--checkout-strategy=merge`) makes a local merge commit that is
never pushed. When the forge then merges the branch with a merge commit, the next change to a
resource that pull request wrote is refused once (see above): comment
`atlantis plan -- -allow-stale-for=<address>`, then `atlantis apply`. A squash merge after it is
recognized as for any squash. Atlantis's default branch checkout clones at depth 1, and oxid
warns or refuses as in any shallow clone, so the workflow deepens the clone before `oxid plan`:

```yaml
- run: if [ "$(git rev-parse --is-shallow-repository 2>/dev/null)" = true ]; then git fetch -q --unshallow; fi
```

A human lets a refused resource through with `atlantis plan -- -allow-stale-for=ADDRESS`; the
saved plan carries the flag to `atlantis apply` (see the
[Atlantis integration](../integrations/atlantis/README.md#letting-a-refused-resource-through)).

### Agents

Agents follow the same rules. A refused agent gets `stale_config` with `next: "ask_human"`. It
should rebase its branch, or stop and ask. It cannot pass `-allow-stale` or change a pin.

## Known gaps

- Variable values given outside the repository (`-var`, `TF_VAR_*`, a `-var-file` elsewhere):
  two runs of one commit with different values can still undo each other.
- Files read by `file()` or `templatefile()`, and local modules outside the configuration and
  module directories: their uncommitted changes do not mark a run dirty.
- Root outputs: every apply writes them from its own configuration, as before.
- Reused CI runners that check out different branches into the same path on the same host: oxid
  takes them for one checkout when it trusts a writer's own uncommitted work.
- Committer times come from the committers' clocks.
- A squash, rebase or merge committed in the same second the writer's run started is refused
  once, whether or not the writer's commit is here: commit times have one-second resolution, so
  it cannot be shown to come after the run. A bot that merges right after apply can wait a
  second first.
- Atlantis's merge checkout followed by a forge merge commit is refused once (see above).

## Upgrading

The columns above come with schema version 11, which 0.11 applies the first time it opens a
database. From then on oxid 0.10 refuses that database ("newer schema"): upgrade every runner that
shares it at once. Existing rows have no recorded commit until they are next written. See
[upgrading to 0.11](migrating.md#upgrading-from-oxid-010).
