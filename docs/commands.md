# Commands and features

Every command, plus the features beyond Terraform. Full reference at [oxid.sh/docs](https://oxid.sh/docs).

### Key Features

The example output below comes from a small configuration of `null`, `random` and `time`
resources.

#### Blast Radius Analysis

See which resources depend on one before you change it:

```bash
$ oxid blast-radius random_pet.vpc

💥  Blast radius for random_pet.vpc

  Severity: MEDIUM  (5 resources, 3 levels deep)

  Types: 1 null_resource, 1 output, 2 random_id, 1 time_static

  ▸ Depth 1 — direct dependent (3 resources):
    ~ pet (output)
    ~ random_id.subnet[0]
    ~ random_id.subnet[1]

  ▸ Depth 2 — transitive dependent (1 resources):
    ~ null_resource.cluster

  ▸ Depth 3 — transitive dependent (1 resources):
    ~ time_static.created

  ⚠ Changing random_pet.vpc may affect 5 other resource(s) across 3 level(s).
```

`--reverse` shows upstream dependencies instead:

```bash
$ oxid blast-radius time_static.created --reverse

🔍  Dependencies of time_static.created

  4 upstream dependencies, 3 levels deep
  ...
```

It also takes a resource type (`oxid blast-radius random_id`), `--state` to show only
resources that exist in state, and `--plan` to run it for each resource the current plan
changes.

#### Resource Change History

Every change Oxid makes to a resource is recorded. Creates and updates keep the attributes
after the change. A replace is recorded as two entries: a `replace-destroy` (shown as
`-/+ replace`) and a `replace-create` with the new object (shown as `+  replace`). Deletes,
imports and syncs are recorded too, and `state mv` carries a resource's history to its new
address. Sensitive values are stored and shown as `(sensitive value)`, as in `state show`.

```bash
$ oxid history time_sleep.wait

📋  Change history for time_sleep.wait

  2026-12-13T19:28:36.948055+00:00 ~  update (6m ago)
    id: 2026-12-13T19:26:33Z

  2026-12-13T19:26:46.730405+00:00 ~  update (8m ago)
    id: 2026-12-13T19:26:33Z

  2026-12-13T19:26:33.964392+00:00 ~  update (8m ago)
    id: 2026-12-13T19:26:33Z

  2026-12-13T19:26:33.913136+00:00 +  create (8m ago)
    id: 2026-12-13T19:26:33Z


  4 entries shown (use -n 50 for more)
```

For resources that have them, it also prints `tags` and common sizing attributes
(`instance_type`, `cidr_block`, `desired_size`, ...) and the tag and size changes between
entries. `-n` sets how many entries to show and `--json` prints the full records (sensitive
values masked).

Query history with SQL:

```sql
oxid query "SELECT address, action, captured_at FROM resource_history ORDER BY captured_at DESC"
```

#### Structured JSON Logging

Write structured logs for Datadog, Splunk, ELK, or OpenTelemetry:

```bash
oxid apply --log-file ./oxid.log
```

Each line is one JSON event. A `resource.apply.complete` event carries the address, type,
resource ID, action and provider; the `apply.summary` event carries the counts and elapsed time:

```json
{"timestamp":"2026-12-13T19:26:46.730509Z","level":"INFO","fields":{"message":"Resource applied successfully","event":"resource.apply.complete","address":"time_sleep.wait","resource_type":"time_sleep","resource_id":"2026-12-13T19:26:33Z","provider":"hashicorp/time","action":"update","workspace":"ec509a73-0c3a-4aa8-b8e3-9b71e3ff73fd"},"target":"oxid::executor::engine"}
{"timestamp":"2026-12-13T19:26:46.730552Z","level":"INFO","fields":{"message":"Apply complete","event":"apply.summary","added":0,"changed":1,"destroyed":0,"failed":0,"skipped":0,"elapsed_secs":0},"target":"oxid::executor::engine"}
```

#### Terraform/OpenTofu Log Bridge

Already using Terraform or OpenTofu? Pipe their JSON output through `oxid watch` to get structured logs without changing your workflow:

```bash
terraform apply -auto-approve -json | oxid watch --log-file ./tf.log
tofu apply -auto-approve -json | oxid watch --log-file ./tf.log
```

#### SQL-Queryable State

```sql
-- Find all t3.micro instances
oxid query "SELECT address FROM resources WHERE attributes_json->>'instance_type' = 't3.micro'"

-- Resources with an empty tags map
oxid query "SELECT address FROM resources WHERE attributes_json->'tags' = '{}'"

-- Count by resource type
oxid query "SELECT resource_type, COUNT(*) FROM resources GROUP BY resource_type"
```

Columns keep their `SELECT` order, and `WITH ... SELECT` works. Results are JSON values: numbers (PostgreSQL `numeric` as the nearest floating-point number
unless it is an integer), binary columns (`bytea`, SQLite blobs) as lowercase hex, timestamps as
text. A PostgreSQL column of a type oxid cannot show is an error; cast it (`col::text`).

`oxid query --schema` lists the tables a query can read and their columns (`-f json` gives
`{"runs": ["id", ...], ...}`). A query naming a column that does not exist is answered with the
columns of the tables it names, and one naming a table that does not exist with the list of tables.
On SQLite, `SELECT name FROM sqlite_master` lists every table. The meaning of each table and column,
`resources.version` included, is in [the state schema](state-and-safety.md#the-state-schema).

#### Smart Apply

Every resource is refreshed and planned, but only resources whose plan has changes are sent
to the provider to apply. Unchanged resources get a `Refreshing state...` line but no apply
call and no apply line. The end of an apply where one of seven resources changed (the
`[7/7]` counter counts every resource in the plan):

```
...
Plan: 0 to add, 1 to change, 0 to destroy.

time_sleep.wait: Updating...
time_sleep.wait: Update complete after 0s [7/7] [id=2026-12-13T19:26:33Z]

Apply complete! Resources: 0 added, 1 changed, 0 destroyed. Total time: 0s.
```

### All Commands

```bash
oxid init                              # install modules and providers, create state, import existing state
oxid init -upgrade                     # allow module and provider versions other than the pinned ones
oxid init -plugin-dir=PATH             # install providers only from this local directory (repeatable)
oxid -chdir=infra plan                 # run in another directory (before the command, as tofu)
oxid plan                              # preview changes
oxid plan -json                        # stream OpenTofu's machine-readable UI (one JSON object per line)
oxid plan --json                       # the plan as one JSON document (as oxid show --json)
oxid plan --detailed-exitcode          # exit 0: no changes, 1: error, 2: changes
oxid plan -out=tfplan                  # save the plan (holds secrets: the file is 0600)
oxid show tfplan                       # show a saved plan (sensitive values masked)
oxid apply                             # apply changes (exit 1 if you decline)
oxid apply tfplan                      # apply exactly the saved plan, without a prompt
oxid apply -json -auto-approve         # apply, streaming the JSON UI (destroy takes -json too)
oxid destroy                           # tear down infrastructure (refreshes every resource first)
oxid destroy -refresh=false            # destroy from stored state, without refreshing
oxid destroy -suppress-forget-errors   # succeed when lifecycle.destroy = false left objects in place
oxid state list [ADDRESS...]           # managed resource addresses, one per line (as tofu)
oxid state list --filter aws_vpc       # by type (or type=, status=, module=)
oxid state show <address>              # show resource details
oxid state rm <address>                # forget a resource (or every one in a module instance, in one transaction) without destroying it
oxid state mv <from> <to>              # move a resource, or a module instance (module.a module.b), in one transaction
oxid state unlock <address>            # release a lock left by a crashed run
oxid state unlock --run <id>           # release every lock of a run (`oxid query "SELECT id, status, holder FROM runs"`)
oxid state recover <file>              # save the objects of .oxid/errored-<run>.json
oxid state pending clear <address>     # forget a journaled create that never happened
oxid state setup-query-role            # PostgreSQL: read-only role for `oxid query`
oxid state export [-out=FILE]          # write the state as a Terraform .tfstate (holds secrets)
oxid state pull                        # the same, to stdout
oxid import tfstate [path]             # import a .tfstate file or the configured backend
oxid import resource <address> <id>    # import one existing resource by its provider ID
oxid import <address> <id>             # the same, as tofu import
oxid query "SQL"                       # query state with SQL (--format table|json|csv; secrets redacted)
oxid query --schema                    # the tables and columns a query can read
oxid blast-radius <resource>           # downstream impact analysis
oxid blast-radius <resource> --reverse # upstream dependency chain
oxid blast-radius --plan               # blast radius for planned changes
oxid history <resource>                # resource change audit trail
oxid drift                             # detect drift (exit 2 when found)
oxid sync                              # sync from an S3 Terraform backend or a local .tfstate
oxid output --json                     # show outputs (Terraform-compatible)
oxid watch                             # watch Terraform/OpenTofu JSON output
oxid graph                             # dependency graph (DOT format)
oxid providers                         # required providers, source and locked version
oxid workspace new|select|list|delete|show  # workspaces; the selected one applies to other commands
                                       # (`new` and `select -or-create` switch to it; `delete -force` if it has resources)
oxid validate                          # validate configuration
oxid validate -json                    # the result in tofu's validate -json format (exit 1 if invalid)
oxid version [-json]                   # oxid version, OpenTofu version it follows (-json: terraform_version), locked providers
```

`oxid drift` reads every resource from its provider and reports each attribute that differs from
state, as `terraform plan -refresh-only` does. That includes computed attributes that changed as a
side effect of the same apply, such as an IAM policy's `attachment_count` going from 0 to 1 once its
attachment was created. Terraform's ordinary `plan` lists such changes under "Objects have changed
outside of Terraform" only when they matter to the plan. `oxid plan` doesn't list them at all, and
`oxid drift` doesn't filter them, because working out which attributes matter needs a full plan.

Terraform-style single-dash flags work too: `-auto-approve`, `-out=tfplan`, `-detailed-exitcode`,
`-lock-timeout=30s`, `-input=false`. An unknown one (`-foo`) is refused rather than read as short
flags, and usage errors exit with status 1, as in OpenTofu (2 means "changes" with
`-detailed-exitcode`). `-version`, `--version` and `version` all print the version.

OpenTofu's CI flags are accepted: `-no-color`, `-refresh`/`-refresh=false` (plan, apply, destroy),
`-input=false`; `-lock=false`, `-compact-warnings` and `-concise` have no effect (oxid always
takes its per-resource locks). `init` accepts `-reconfigure`, `-migrate-state`, `-force-copy`,
`-get=…` and `-backend=…` with no effect, and `-backend-config=…` with a notice that it is ignored:
oxid keeps state in `.oxid/oxid.db` (`-w`), or in PostgreSQL with `OXID_DATABASE_URL`. It is refused
when the configuration has a backend block, which oxid reads alone (environments selected by
`-backend-config` would share or import the wrong state): import each environment's state into
its own workspace with `oxid import tfstate` instead (from `tofu state pull`). On/off flags take
`=true`/`=false` too (`-destroy=false`). Short flags stand alone (`-p 5`, not `-p5`).

`TF_CLI_ARGS` and `TF_CLI_ARGS_<command>` (`TF_CLI_ARGS_plan`, `TF_CLI_ARGS_state_list`) add
shell-quoted arguments right after the command name, before those on the command line (a flag
given twice takes the last value), and `TF_INPUT=false` (or `0`) is `-input=false`, as in OpenTofu.
The global options `-c`, `-w`, `-p`/`-parallelism=N`, `-lock-timeout=<duration>` (retry a held lock
that long; default `0s`, fail at once) and `-input=false` (never prompt: `apply` and `destroy` then
need `-auto-approve`) go before or after the subcommand.

`oxid init` in a git repository that does not ignore the working directory (`.oxid/`) prints a
one-line hint to add `.oxid/`, `tfplan` and `*.tfplan` to `.gitignore`: the state database and
saved plans hold secrets. It does not write `.gitignore` itself.

`oxid init` installs the modules a configuration calls (local paths, registry modules, `git::`
and `https://` sources, recursively) into `.terraform/modules`, with the same
`.terraform/modules/modules.json` as `tofu init`, and pins each remote one in
`.oxid/modules.lock.json` by its version, commit or archive hash and a hash of its files. Other
commands never download: a module not installed, or whose files changed since, is refused with
`run oxid init`. `oxid init -upgrade` picks new registry versions and git commits. Private
registries read `TF_TOKEN_<host>` and the CLI configuration's `credentials` blocks.
Resources in modules have their module addresses everywhere (`module.vpc.aws_subnet.private[0]`):
in plans, state, `-target=module.vpc` and `oxid state list --filter module=module.vpc`.

### Installing providers from local directories

As in OpenTofu, `oxid init` installs providers from local directories as well as registries:

- `oxid init -plugin-dir=PATH` (repeatable) installs only from those directories, never a registry.
- Otherwise the CLI configuration decides (`TF_CLI_CONFIG_FILE`, else `~/.tofurc`, `~/.terraformrc`
  or `$XDG_CONFIG_HOME/opentofu/tofurc`, plus `*.tfrc` and `*.tfrc.json` in `~/.terraform.d`), with
  a `provider_installation` block:

  ```hcl
  provider_installation {
    dev_overrides {
      "example.com/acme/thing" = "/home/me/go/bin"
    }
    filesystem_mirror {
      path    = "/srv/terraform-providers"
      include = ["example.com/*/*"]
    }
    direct {
      exclude = ["example.com/*/*"]
    }
  }
  ```

  `filesystem_mirror` reads both layouts `tofu providers mirror` and `terraform providers mirror`
  write: unpacked (`HOST/NAMESPACE/TYPE/VERSION/OS_ARCH/`) and packed
  (`HOST/NAMESPACE/TYPE/terraform-provider-TYPE_VERSION_OS_ARCH.zip`). `direct` is the provider's
  registry. `include` and `exclude` take `[HOST/]NAMESPACE/TYPE` patterns with `*`; without a
  host they match registry.terraform.io (where oxid looks up `hashicorp/null`) and
  registry.opentofu.org (where it looks for a project OpenTofu locked). Mirror paths name the
  provider's registry host: `tofu providers mirror` writes `registry.opentofu.org/...` for a
  hostless source, so name that host in `required_providers` to use such a mirror. As in OpenTofu the
  newest version any matching method has is chosen (or the locked one), and installed from the
  first method, in order, that has it for this platform.
- Without a `provider_installation` block, providers found in `~/.terraform.d/plugins`,
  `$XDG_DATA_HOME/opentofu/plugins` and the platform's data directories
  (`~/Library/Application Support/io.terraform/plugins` on macOS,
  `$XDG_DATA_HOME/terraform/plugins` and `$XDG_DATA_DIRS` on Linux) are installed from there,
  and everything else from its registry. Unlike OpenTofu, the working directory's
  `terraform.d/plugins` is used only when you name it (`oxid init
  -plugin-dir=terraform.d/plugins`, or a `filesystem_mirror` path), since a cloned repository
  could ship an unsigned provider there; `oxid init` warns when it exists and is ignored.

A package from a local directory is checked against the lock file the way OpenTofu checks it:
a zip against the locked `zh:` or `h1:` hashes of its version, an unpacked directory against the
locked `h1:` hashes (when there are any), and a new one is locked by its `h1:` hash alone (the
`zh:` hashes of every platform come only from a registry, so init warns that the lock file
covers only this platform). There is no signature to check: the directory is trusted as the
place you chose, as OpenTofu trusts it. Registry downloads keep every check they had.

`dev_overrides` makes oxid run the provider binary in that directory (`terraform-provider-TYPE`)
without installing, version selection or lock file checks; `init`, `plan`, `apply`, `destroy`
and `validate` print OpenTofu's "Provider development overrides are in effect" warning.
`network_mirror` and `oci_mirror` are not supported yet: installing a provider they would serve
fails, naming them. `plugin_cache_dir` is ignored: oxid keeps its own cache in `.oxid/providers`.

### Machine-readable UI (`-json`)

`plan -json`, `apply -json` and `destroy -json` write OpenTofu's JSON UI (version 1.2) to
standard output, one object per line, with `@level`, `@message`, `@module`, `@timestamp` and
`type`: `version`, `resource_drift`, `planned_change` (`remove` for a forget), `change_summary`
(with `forget`), `outputs`, `refresh_start`/`refresh_complete`, `apply_start`, `apply_progress`
(every 10 seconds), `apply_complete`, `apply_errored` and `diagnostic`, with the `change` and `hook`
objects `tofu apply -json` writes. Nothing else is written to standard output; `apply -json` and
`destroy -json` need `-auto-approve` (or a plan file), as in OpenTofu. Differences: the version
message is `{"oxid": "<version>", "ui": "1.2"}` and `@module` is `oxid.ui`; an error is a
diagnostic with oxid's wording and no source range; objects that leave the configuration are not refreshed before
they are destroyed, so they have no refresh messages. `plan --json` (two dashes) is unchanged: one
JSON document, as `oxid show --json` and `tofu show -json` write it.

`-target` (`-t`) plans only the targeted resources and what they depend on (a destroy: and what
depends on them), so several runs can each
work on their own resources. It warns, in one line, that other changes may be pending. When the run
updates or replaces a targeted resource that other resources read (`triggers = { a = x.id }`, not a
plain `depends_on`), the warning lists those it leaves out: they keep values computed from the old
object until they are planned too (add them with `-target`, or run `oxid plan`).

### Saved plans

`oxid plan -out=tfplan` saves the plan; `oxid apply tfplan` applies exactly that plan, without
planning again or asking, as in Terraform. Review it first with `oxid show tfplan` (`-json` for
machine output, which, like `plan --json`, holds sensitive values). Apply refuses the plan, changing
nothing, when anything it was made from has changed:

- a resource it changes, or one those changes read, has a newer row version in state (another run
  applied since; applying a plan that changes resources twice is refused this way);
- a configuration file in the configuration directory (`.tf`, `.tf.json`, `.tofu`, `.tofu.json`;
  `.yaml` and `.yml` for a YAML configuration), or the value of a variable
  (defaults, `*.tfvars`, `TF_VAR_*`, `-var`, `-var-file`);
- `.terraform.lock.hcl` (provider versions and package hashes; `plan -out` needs one);
- the selected workspace, or the oxid version.

The refusal prints the command that makes the plan again, with the same `-target`s and file
(`oxid plan -target=time_sleep.gateway -out=gateway.plan`, then `oxid apply gateway.plan`; for
`oxid apply -auto-approve`, the same `apply` line), to run with the same `-var`, `-var-file`, `-c`
and `-w` options. When only variable values differ (a separate CI job without the plan job's
`-var` options, say), the refusal names those variables and the `-var` (names only) and
`-var-file` options the plan was made with. Pull first if your checkout may be older than
the change that made the plan stale: a plan made from it would revert that change. `apply
-auto-approve` and `apply <planfile>` show the plan only once the locks are taken and the plan is
known to be current, so a refused apply prints only the refusal; `apply` with a prompt still shows
the plan before asking, and locks only after `yes`.

Values the plan left as `(known after apply)` are filled in by the provider at apply time, and each
resource's apply-time plan must agree with the saved one, otherwise the run stops before that change.
Data sources read during the plan are not read again: apply uses their saved values, as Terraform
does.

Unlike Terraform, the plan file does not carry a copy of the configuration and the variable values:
apply reads them again and requires them to be the same. Run apply from the same checkout, with the
same variables (`TF_VAR_*`, `-var`, `-var-file`) as the plan; Terraform would use the saved ones.
`-target` cannot be combined with a saved plan (plan with `-target -out` instead), and saved destroy
plans (`plan -destroy -out`) cannot be applied yet: use `oxid destroy`.

The file carries a SHA-256 of its contents, so a truncated, damaged or edited file is refused.
That is integrity, not authenticity: anyone who can write the file can also recompute the hash, so
keep plan files where only the people and jobs that may apply can write them. Like Terraform's, a
plan file holds sensitive values in plain text (planned attributes and variable values). Oxid
writes it owner-only (0600 on Unix); treat it, and any CI artifact holding it, as a secret.

The workspace a command uses is, in order: `OXID_WORKSPACE`, `TF_WORKSPACE` (both for one process,
checked like `workspace select`, which refuses while either is set), the one `oxid workspace
select` wrote to `.oxid/.workspace`, then `default`. As `tofu init`, `oxid init` creates the
workspace `TF_WORKSPACE` (or `OXID_WORKSPACE`) names when it does not exist (unless the configuration
has a backend or `terraform.tfstate.d/<name>`: oxid imports Terraform state only into `default`, so
create it with `workspace new` and `import tfstate` its state); other commands refuse a missing one. `oxid workspace show` prints the workspace in use.

#### Locks and crashes

Runs lock the resources they change, held by `user@hostname pid=N host=<host id> id=<random>`
(plus `agent=` with `OXID_AGENT_ID`) and renewed every 2.5 minutes. A lock whose holder is a dead
process on the same host is released by the next command there, with a warning, and that run is
marked `crashed`, with `completed_at` left empty (when it stopped is unknown); locks held from
other hosts expire 10 minutes after their last renewal. `oxid state unlock --run <id>` releases all
of a run's locks. The read-only commands `state list`, `state show`, `query` and `history` change
nothing, but report a run still marked `running` whose process on this host is gone, and the
operations it journaled.

`runs.agent_id` records `OXID_AGENT_ID` when it is set. An `apply` refused before it changes
anything (a held lock, a busy database, a stale plan, a plan file made from something that
changed, journaled operations at an address it creates) is recorded as a run with status
`refused` and its `error_code` (`lock_held`, `state_busy`, `plan_stale`, `saved_plan_mismatch`,
`pending_operations`). Refused runs do not count as runs anywhere oxid asks whether a workspace has
run (`init`'s import, the empty-workspace check, finding dead runs).

Before a create or delete is sent to a provider, a `pending_ops` row records it; saving the result
removes it in the same transaction. If oxid is killed in between, the next `plan`/`apply`/`destroy`
lists the address ("it may exist in reality but is not in state"), and `apply` will not create it
again until you `oxid import resource <address> <id>` it or run `oxid state pending clear
<address>`.

If saving state fails mid-apply, the run starts nothing new, lets what is running finish, writes
the objects it could not save to `.oxid/errored-<run_id>.json` (mode 0600), releases its locks and
exits 1 (after Ctrl-C or lost locks it exits as those do, still printing the error). Fix the
cause and run `oxid state recover .oxid/errored-<run_id>.json`, which writes over a row only if
it is still at `expected_version`. The file is JSON:

```jsonc
{
  "format_version": 1,
  "oxid_version": "0.6.0",
  "run_id": "…", "workspace": "default", "workspace_id": "…",
  "error": "the first state write that failed",
  "objects": [{
    "address": "aws_s3_bucket.logs",
    "write": "upsert",            // upsert: save as below; delete: remove the row; none: no row change
    "action": "create",           // the history action
    "resource_type": "aws_s3_bucket", "resource_name": "logs", "provider_source": "hashicorp/aws",
    "index_key": null, "status": "created",   // or "tainted"
    "attributes": { "id": "…" }, "sensitive_attrs": [], "schema_version": 0,
    "private": "<base64>",
    "expected_version": 12,       // the row version the write was checked against (null: no row)
    "old_object": null,           // a create_before_destroy's old object, still to destroy
    "error": "why it was not saved"
  }]
}
```

A provider error that comes with a new object (a create that failed half way) keeps the object
in state as `tainted`; the next plan replaces it.

`oxid query` shows no secret. In `resources.attributes_json` (and `resource_history`) every
top-level attribute holding a sensitive value (as `sensitive_attrs` marks it: `tags` as a whole
when only `tags["token"]` is sensitive) reads `"(sensitive value)"`, as does a sensitive output's
`output_value`; `resources.private` and `pending_ops.planned_json` read NULL. History rows are
masked when written and shown as stored (`stored_masked` = 1), so a replaced or deleted resource's
non-secret attributes stay readable. Rows written by earlier versions (`stored_masked` NULL; before
0.5.0 they were not masked) are masked by the resource's marks, or, once it is gone, show only
their `id`. A row is masked with the marks the resource had when it was written: if an
attribute becomes sensitive later, rows written before still show it, and rows imported from
Terraform state carry only the marks that state recorded. Error messages (`runs.error_message`,
`run_resources.error_message`) are shown as stored: a provider error that quotes a value can
show it. On SQLite
the query runs on an in-memory copy of the tables it names, redacted, never on the state
file; on PostgreSQL naming the tables themselves (`<schema>.resources`) is refused. The database itself still holds these values in plain text, as Terraform state does
(on PostgreSQL sensitive outputs are encrypted): anyone who can open `.oxid/oxid.db` or log in
as oxid's database user reads them. Columns sharing a name are kept, the later ones renamed
`name_2`, `name_3`, ... in every format.

Two commands ignore the selected workspace: `oxid query` sees every workspace's rows (filter on
`workspace_id`), and `oxid init` imports existing Terraform state into `default` (only while
`default` is empty and has never run).

### Moving back to Terraform or OpenTofu

`oxid state export` writes the selected workspace's state as a Terraform state file (format
version 4, read by Terraform 1.0 and later and by OpenTofu) to stdout, or to a file with
`-out=FILE`. OpenTofu 1.11.5 plans no changes with it, with or without `-refresh=false` (checked
by the tests), apart from the known limits below. Terraform 1.5.7 plans an in-place update of each
resource with a sensitive attribute that changes no value, only which attributes are sensitive: it
saves none of the marks the provider schema gives, and OpenTofu 1.11 does (no format satisfies
both). `terraform apply` of that plan settles it.

```bash
oxid state export -out=terraform.tfstate   # in the configuration directory
tofu init                                  # or: terraform init
tofu plan                                  # No changes.
```

`-out` writes the whole file to a temporary file next to it and links it into place, so it never
leaves a partial file and never replaces one: if a `terraform.tfstate` from before oxid is
still there, move it away first (or export to another name). For a remote backend, push it after `init`:
`terraform state push terraform.tfstate`. The file carries the workspace's own lineage and serial,
so pushing over a state of another lineage (the one oxid imported from, for instance) needs
`-force`.

The state is read under the workspace lock, waiting up to `-lock-timeout` for running applies, so
no apply that changes resources writes in between (an apply that changes no resource takes no
lock and may still store outputs or upgraded rows meanwhile). Taking the lock writes a lock row,
so export needs a database login that can write the state: a read-only PostgreSQL role (such as
the `oxid query` role) cannot export. It holds every value in plain text,
sensitive ones included, as Terraform state does: on PostgreSQL, sensitive outputs are decrypted with
`OXID_STATE_ENCRYPTION_KEY`. `-out` writes the file owner-only (0600 on Unix); treat it, and any
copy of it, as a secret.

What it writes: resources with their provider (`provider["registry.terraform.io/hashicorp/aws"]`,
alias included), `count` and `for_each` keys, schema version, attributes, provider private data,
and `"status": "tainted"` for tainted objects (Terraform replaces them, as oxid would); root
outputs with their type, sensitive as the configuration declares them. `sensitive_attributes` holds the marks the
configuration gives (a sensitive variable, or a value read from another resource's sensitive
attribute), worked out from the configuration as `plan` does, and those the resource's own
provider schema gives, as OpenTofu 1.11 saves them: the sensitive attributes inside a block or
nested attribute each by its own path (`attached_disk[0].disk_encryption_key_raw`). Without the
schema's marks, OpenTofu's `plan -refresh=false` plans an update. Each mark is written as the cty path the provider
schema gives it (attributes of objects and blocks, list block elements, map keys; a mark that
names no element of a list block holding several covers the whole block). Run it from the
configuration directory (it reads `.terraform.lock.hcl` there), after `oxid init`: schemas come only from the provider versions locked in
`.terraform.lock.hcl` and already in the provider cache (nothing is downloaded, and the lock file is
not touched; in a fresh checkout run `oxid init` first). If the configuration
cannot be loaded, the stored marks stand in for the configuration's; if a provider's schema cannot be
loaded, its resources keep their stored marks; either way with a warning. It also warns about
`.oxid/errored-*.json` files: objects a failed run could not save are missing from the export
until `oxid state recover` saves them.

It refuses, writing nothing:

- while operations were started but never saved (`oxid plan` lists them): the state may not match
  the real objects. Resolve them with `oxid apply` or `oxid state pending clear <address>` first;
- a resource in a status other than created or tainted, without a provider, or without a recorded
  schema version (rows an older oxid wrote; `oxid apply` records it), or whose address disagrees
  with its module, mode, type or name;
- on PostgreSQL, a sensitive output that cannot be decrypted (wrong or missing key).

Known limits: oxid does not store `dependencies`, so none are written (Terraform reads the
dependencies from the configuration and writes them at its next apply; until then, a resource
removed from the configuration is destroyed without ordering against what depended on it). Output
types are not stored either: a list or map output is written as the tuple or object type an
expression (`[a, b]`, `{ k = v }`, `for`, splats) gives, so an output that is a list, set or map
attribute of a resource is planned as an output change (`plan -detailed-exitcode` exits 2 while
printing "No changes."), which `terraform apply` resolves without touching infrastructure; so is
an object or tuple output holding a `null` (typed as a string). Export names every list or map
output in a warning. `create_before_destroy` is not written either (it only orders Terraform's
replacement of resources removed from the configuration).
