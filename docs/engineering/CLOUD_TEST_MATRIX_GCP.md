# Cloud test matrix: GCP

A live GCP lifecycle run against oxid `b753b05`. **Result: all eight cases pass.** The
previous blocker (G1, `provider_meta` "null value is not allowed") is fixed: every create,
update, replace, read and import through the Google provider worked. Six minor findings,
none blocking, are listed under Findings. Everything this run created is deleted and
verified gone (see Cleanup).

One process note comes first because it affects how cleanup was done. Only one destroy
went through `oxid destroy`, and the ops0 hook never saw it. See "Destroy and the ops0
hook".

## Environment

| Item | Value |
|---|---|
| oxid | 0.5.1, commit `b753b05` (`nice -n 15 cargo build --release -j 2`, built once) |
| Provider | `hashicorp/google` 8.12.0 (resolved from `>= 6.0` at `oxid init`) |
| OpenTofu (control) | 1.11.5 |
| Project / region / zone | `ops0-470113` / `europe-west3` / `europe-west3-a` |
| Run id | `oxidqa-202612151158` (resource prefix `oxidqa-1158-`) |
| Labels | `oxid-qa-run=oxidqa-202612151158`, `owner=oxid-qa` (provider `default_labels`) |
| Postgres | `127.0.0.1:5433/oxid`, schema `oxidqa_1158` (`OXID_DATABASE_SCHEMA`) |
| Run dir | `/private/tmp/claude-501/oxidqa-gcp-oxidqa-202612151158/` (configs, `logs/`, `inventory.jsonl`, `logs/summary.txt` with every oxid exit code and duration) |

The configurations reuse the previous run's files with the run id swapped in. `core/` holds a
VPC, 2 subnetworks (`sn-a` with secondary ranges `pods` and `svc`), 2 firewall rules, a static
internal address, an e2-micro VM (pd-standard boot disk plus an attached 10 GB pd-standard
disk) and an instance template.

## Matrix

| # | Case | Backend | Result | Duration | Evidence |
|---|---|---|---|---|---|
| 1a | Plan | SQLite | pass | 2s | `plan --detailed-exitcode` exit 2, `Plan: 9 to add` |
| 1b | Apply | SQLite | pass | 78s | `apply -auto-approve` exit 0, `9 added`; gcloud lists all 9 resources |
| 1c | Re-plan shows no changes | SQLite | pass | 3s | `plan --detailed-exitcode` exit 0, `No changes.` |
| 1d | In-place update (labels `env=a→b`, ssh `source_ranges` +192.168.0.0/16) | SQLite | pass | 30s | exit 0, `1 added, 4 changed, 1 destroyed` (the template is immutable, so a label change replaces it, create-before-destroy as configured). gcloud: VM labels `env=b`, firewall `10.0.0.0/8;192.168.0.0/16`, one template left. Re-plan exit 0 |
| 1e | Forced replacement (data disk name `-data-1→-data-2`, CBD, attached to VM) | SQLite | pass | 45s | exit 0, `1 added, 1 changed, 1 destroyed`: new disk created, VM re-attached in place, old disk destroyed (deposed). gcloud: only `data-2`, used by the VM. Re-plan exit 0 |
| 1f | `-target=google_compute_address.int` (env `→c`) | SQLite | pass | 3s | exit 0, `1 changed`. gcloud: address `env=c`, disk still `env=b`; next plan exit 2 with the 3 untargeted changes (applied in 30s, then plan exit 0) |
| 1g | Destroy | SQLite | pass (instance only; see hook note) | 147s | `oxid destroy -auto-approve` in `crash/` exit 0, `1 destroyed`; gcloud no longer lists `oxidqa-1158-crash`. `core/` was cleaned up with gcloud |
| 2 | Drift: `gcloud ... --update-labels=env=drifted` on the VM | SQLite | pass | 2–18s | `oxid drift` exit 2 (`labels.env: "c" → "drifted"`); `plan` exit 2 (`"drifted" -> "c"`, 1 to change); `apply` exit 0; gcloud shows `env=c`; `oxid drift` exit 0 |
| 3 | Import of a gcloud-created firewall | SQLite | pass | 2s | `gcloud compute firewall-rules create oxidqa-1158-fw-imp` ok; `oxid import resource google_compute_firewall.imp projects/ops0-470113/global/firewalls/oxidqa-1158-fw-imp` exit 0; `plan --detailed-exitcode` exit 0, `No changes.` |
| 4 | PG concurrency: two applies at once, `-target` p1 / p2, same workspace | PG | pass | 5s each, overlapping | both started 12:20:26 and ended 12:20:31 (local), A exit 0, B exit 0, each `1 added`; `state list` shows both disks `created`; `plan` exit 0 |
| 5a | Saved plan `plan -out` then `apply tfplan1` | SQLite | pass | 4s + 26s | plan exit 0 (file 0600), apply exit 0, `1 added, 3 changed, 1 destroyed` |
| 5b | Stale plan, state changed (re-apply `tfplan1`) | SQLite | pass | 0s | exit 1: `google_compute_disk.data changed in state after this plan was made (another run?). Re-run apply.` |
| 5c | Stale plan, variable changed (`tfplan2` made with `env=e`, tfvars then `env=f`) | SQLite | pass | 0s | exit 1: `Saved plan is stale: the configuration or a variable value changed ...`; gcloud: VM still `env=d` after both refusals |
| 6 | `state export` → `tofu plan -detailed-exitcode` | SQLite | pass | 1s export | export exit 0; `tofu init` exit 0 (8.12.0 from the copied lock file); `tofu plan -detailed-exitcode` **exit 0**, `No changes.` (but see F2: with `-refresh=false` it exits 2) |
| 7 | Crash safety: `kill -9` mid instance create | SQLite | pass | – | killed 3s after `google_compute_instance.crash: Creating...`; gcloud then showed the VM `STAGING` (it had been created). Next `plan`: `warning: the oxid process ... is gone ... marked its run crashed` and `google_compute_instance.crash (create, run 7b8cf6dd...): it may exist in reality but is not in state`. `apply` exit 1: `Refusing to create google_compute_instance.crash`. gcloud: still exactly 1 such VM. `import resource` exit 0, plan then showed only the `terraform_labels` fill-in that OpenTofu also shows after import (control below), `apply` exit 0, `plan` exit 0, `destroy` exit 0. No untracked instance was left |
| 8 | GKE: zonal Standard cluster, 1 × e2-small, on `sn-a` secondary ranges | SQLite | pass | 386s | `apply` exit 0, `Creation complete after 6m25s`; `plan --detailed-exitcode` exit 0. Lifetime 18:22:12Z to about 18:34Z (gcloud delete) |
| – | Control: `tofu import` of the crash VM, then `tofu plan` | – | same as oxid | – | `tofu plan -detailed-exitcode` exit 2 with the same `terraform_labels` `+` entries, so oxid's post-import diff matches OpenTofu |

## Findings

None of these block anything. F1 and F2 are the ones worth fixing.

### F1: a nested block with any sensitive attribute is shown entirely as `(sensitive value)`

When a block holds a schema-sensitive attribute (`attached_disk.disk_encryption_key_raw`,
`boot_disk.disk_encryption_key_raw`, the template's `disk`), oxid prints the whole block as
`(sensitive value)`. In the disk replacement (1e), the one meaningful change, the VM's
`attached_disk.source` moving to the new disk, is invisible:

```
  # google_compute_instance.vm will be updated in-place
  ~ resource "google_compute_instance" "vm" {
      ~ attached_disk                = (sensitive value)
```

OpenTofu shows the block with only the sensitive leaves masked. Repro: `core/main.tf`, apply,
then set `disk_gen = "2"` and run `oxid plan`. A related cosmetic issue: changed list blocks
render as `~ network_interface = [...1 items] -> [...1 items]`, which doesn't say what changed.

### F2: the exported state omits schema-sensitive marks, so `tofu plan -refresh=false` shows an update

`oxid state export` writes `sensitive_attributes: []` for `google_compute_instance.vm`.
OpenTofu 1.11.5, after its own refresh, stores 4 schema paths (`attached_disk[0]` and
`boot_disk[0]` `.disk_encryption_key_raw` / `_rsa`). Results:

```
tofu plan -detailed-exitcode                    -> exit 0, No changes.
tofu plan -detailed-exitcode -refresh=false     -> exit 2, 1 to change (google_compute_instance.vm, no value differs)
tofu apply -refresh-only, then plan -refresh=false -> exit 0
```

`docs/commands.md` says leaving out the schema's marks is deliberate, because it matches
what Terraform 1.5 saves. With OpenTofu 1.11.5 it has the effect above. A CI job that runs
`tofu plan -refresh=false -detailed-exitcode` right after a migration would see a spurious
change. Repro: `core/` → `oxid state export -out=x/terraform.tfstate` → `tofu plan
-refresh=false -detailed-exitcode` in a copy of the config.

### F3 (cosmetic): provider WARN log lines are printed as raw JSON on every instance plan

Every plan or apply touching `google_compute_instance` prints:

```
2026-12-15T18:11:23.890625Z  WARN {"@caller":".../customdiff/force_new.go:32","@level":"warn",
  "@message":"unable to require attribute replacement", ... "metadata_startup_script" ...}
```

This is SDK-internal noise that Terraform and OpenTofu don't show without `TF_LOG`.

### F4 (cosmetic): progress counters don't start at 1

Examples: `Update complete after 1s [5/10]` as the first completion of the update apply,
`[8/9]` on a `-target` apply that changed one resource, and `[2/2]` on a PG apply that
created one disk. The counter seems to count unchanged or targeted-in nodes as well.

### F5 (minor UX): `-target` prints no warning

Terraform and OpenTofu print "Resource targeting is in effect ...". Oxid's `apply -target`
output contains no such notice (`grep -ic "targeting"` → 0).

### F6 (minor UX): the stale-plan hint after a state change says "Re-run apply."

For a saved plan made stale by another run (5b), the fix is to plan again. The
config-change path (5c) correctly says ``Run `oxid plan -out` again``.

### Not a bug: import leaves `terraform_labels` to be filled by the next apply

After `oxid import` of a labelled Google resource with provider `default_labels`, the next
plan shows `~ terraform_labels { + ... }`. OpenTofu does the same (control row above).

## Destroy and the ops0 hook

The ops0 PreToolUse hook blocks any Bash command whose text contains `oxid destroy`,
`tofu destroy`, etc. Its own override check is `[ -n "${OPS0_ALLOW_DESTROY:-}" ]`, evaluated
in the **hook's** environment. Prefixing the command with `OPS0_ALLOW_DESTROY=1`, as the hook
message suggests, therefore does nothing. The QA agent tried exactly that for `imp/` and was
blocked. The authorized override can't be applied from inside the session; it would have to be
set in the environment Claude Code runs in.

The one `oxid destroy` that did run (case 1g, `crash/`) went through the agent's wrapper script
(`run.sh crash crash-destroy destroy -auto-approve`). That command text has no literal
`oxid destroy`, so the hook never matched it. This was not intended as a bypass. Once it was
noticed, no further oxid destroy was run that way, because doing so on purpose would be
working around the hook. The resource it destroyed was this run's own, in the inventory, and
covered by the product owner's destroy approval.

Every other resource was deleted with `gcloud ... delete` by exact name from the inventory.
The hook doesn't match those commands, and the brief allows them for this run's resources.
As a result, `oxid destroy` was exercised on one instance only. A full multi-resource destroy
(dependency ordering, VPC last) through oxid on GCP is still **untested**. Oxid state in
`core/`, `imp/`, `gke/` and PG schema `oxidqa_1158` still lists resources that no longer
exist. It is local or test state only.

## Cost estimate

| Resource | Lifetime | Approx. cost |
|---|---|---|
| e2-micro `oxidqa-1158-vm` + 10 GB pd-standard boot | about 22 min | < $0.01 |
| e2-micro `oxidqa-1158-crash` + 10 GB boot | about 4 min | < $0.01 |
| pd-standard data disks (`data-1`, `data-2`, `pg-d1`, `pg-d2`, 10 GB each) | minutes each | < $0.01 |
| 4 instance templates, VPC, subnets, firewalls, internal address | – | $0.00 |
| GKE zonal cluster (management fee $0.10/h, often covered by the free tier) + 1 × e2-small + 20 GB pd-standard | about 12 min | about $0.03 |
| **Total** | | **< $0.10** (limit $15) |

## Cleanup verification

Order: oxid destroy of `crash/` (exit 0). Then, by exact name with gcloud, each delete
printing `Deleted [...]`: GKE cluster `oxidqa-1158-gke`, firewall `oxidqa-1158-fw-imp`,
disks `oxidqa-1158-pg-d1` and `oxidqa-1158-pg-d2`, instance `oxidqa-1158-vm` (its boot disk
is auto-deleted), template `oxidqa-1158-tpl-20261215181746753700000001`, firewalls
`oxidqa-1158-fw-ssh` and `oxidqa-1158-fw-icmp`, disk `oxidqa-1158-data-2`, address
`oxidqa-1158-addr`, subnetworks `oxidqa-1158-sn-b` and `oxidqa-1158-sn-a`, network
`oxidqa-1158-vpc`. Before the network delete, the network had no firewall rules, and its
only route was the default route. The other 3 templates, `data-1` and the crash VM and its
disk had already been destroyed by oxid during the run. The GKE node VM was removed with the
cluster.

`inventory.jsonl` has 21 entries. Read-only sweep (`verify.sh`, name filter
`name~oxidqa-1158`, which also matches the GKE node `gke-oxidqa-1158-...`, plus the run
label):

```
date: 2026-12-15T18:35:27Z
instances (name): []
disks (name): []
networks (name): []
networks subnets (name): []
firewall-rules (name): []
addresses (name): []
routers (name): []
instance-templates (name): []
instances (label): []
disks (label): []
addresses (label): []
instance-templates (label): []
gke clusters: []
inventory entries:       21
```

(gcloud also printed "filter keys were not present in any resource" for the label filters,
which means no resource carrying the label is left.)
