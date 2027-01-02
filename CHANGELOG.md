# Changelog

## Unreleased (0.11.5)

### Fixed

- A run with more ready instances than `-parallelism` printed "Creating..." (or "Updating...",
  "Destroying...") for every one at once, also those still waiting for a slot, then "Still
  creating..." for them while they waited, and their "complete after Xs" counted the wait. An
  interrupted apply (Ctrl-C) showed instances starting that never did. The line, and its time,
  now start when the instance really starts.
- A failed apply (or destroy) said "Apply complete! Resources: ..., 1 failed." before its
  error. It now says "Apply failed. Resources: ..." ("Destroy failed." for a destroy), with the
  same counts, and the error after it says "Error: 1 resource(s) failed" (not "Apply failed: 1
  resource(s) failed").
- An `import` block at a quarantined address ran the provider's import read before the
  `quarantined` refusal, so an id the provider could not read failed with the provider's error
  instead. The refusal now comes first, before the plan is shown (so `plan` no longer prints the
  plan it refuses in that case), and `blast-radius` in plan mode refuses it too.

## v0.11.4 (2027-01-01)

Migration and trust, from 0.11.4-rc.1, rc.2 and rc.3 (below; read rc.1's "Changed" and
[upgrading from 0.11.3](docs/migrating.md#upgrading-from-oxid-0113) first). No changes since rc.3.

## v0.11.4-rc.3 (2026-12-31, pre-release)

### Fixed

- `oxid plan` showed a create (or an `import` block) at a quarantined address as "will be
  created" and exited 0, while `apply` refused it. A plan (or `plan -destroy`) that would change
  a quarantined address is now shown and refused as its apply (or destroy) refuses it
  (`quarantined`, exit 1 also with `-detailed-exitcode`, recorded as a refused `plan` run; a plan
  file is not saved), as a stale plan already is. An operation whose run may still be going is
  only warned about by plan, as before, and so is one of a dead run that a plan on a read-only
  database login cannot mark crashed.
- `plan -destroy` and `destroy` with `-exclude` were refused for an unfinished create at an
  excluded address; an excluded create is now out of their scope.
- `oxid state pending inspect` and apply's `quarantined` refusal named `oxid state pending
  reconcile <address>` for an interrupted create, which cannot read an object with no id and only
  pointed elsewhere. For a create or replace-create they now say what the plan warning says: if
  it exists, `oxid import resource <address> <id>`; if not, `oxid state pending reconcile
  <address> -absent` (a replace-create also names removing the extra object when the address is
  still in state). When the run left an errored file, they name `oxid state recover <file>`
  first. The `quarantined` code's hint and docs/agents.md point to `oxid state pending inspect`.
- An apply stopped by Ctrl-C (or SIGTERM, SIGHUP) or by lost locks printed "Apply complete!
  Resources: ..."; it now prints "Apply interrupted. Resources: ...", in the `-json` UI's
  `change_summary` too.
- The lost-locks error said "run `oxid plan` to reconcile state", which a plan may now refuse; it
  names `oxid state pending inspect` first.
- `oxid state pending inspect` printed a create's unknown planned id as `id  oxid:unknown ,`
  (`planned_id` in `-json` held the internal marker); a create has no id there now.

## v0.11.4-rc.2 (2026-12-31, pre-release)

### Fixed

- A create interrupted by Ctrl-C (or lost locks) whose provider answers with an error and no
  object (Google's "context has been cancelled") keeps its intent journal row: `oxid state
  pending inspect` lists it, plans warn that it may exist and name `oxid import`, and `apply`
  refuses to create it again (`quarantined`) until `oxid import resource` or `oxid state pending
  reconcile -absent` resolves it. Before, the row was cleared, so an object
  the cloud finished creating anyway was in no state and nothing said so (found by the live GCP
  tests). The interrupt message said such an
  object is kept as tainted; it now says only a returned partial object is.
- A `cutover` refused because the source moved after its final sync said "Nothing was changed";
  the final sync stays committed, so it now says nothing was taken over and the sync stays.
  docs/migrating.md no longer says every step refuses before it changes anything: a cutover that
  stops after its final sync stays at `final_sync` or `cutover_verified` and resumes when run
  again.

## v0.11.4-rc.1 (2026-12-30, pre-release)

Migration and trust. `oxid migration` moves a Terraform or OpenTofu workspace to oxid in recorded
steps (assess, verify against OpenTofu, freeze, cut over, hand back), each refused when its
precondition fails, and never writes to the old backend. A killed run's unknown provider
operations are quarantined until a person reconciles them, saved plans use keyed commitments, and
a newer oxid's database can be opened read-only. No numbered schema migration: 0.11.3 and 0.11.4
runners can share one database. On PostgreSQL, run `oxid state migrate` with 0.11.4 first; read
"Changed" before upgrading, and [upgrading from 0.11.3](docs/migrating.md#upgrading-from-oxid-0113).

### Changed

- Behaviour change: on PostgreSQL the read-only commands (`plan`, `show`, `query`, `output`,
  `history`, `drift`, `blast-radius`, `state list`, `state show`, `workspace list`, `state pending
  inspect`, and `migration assess`, `verify` and `status`) run no DDL.
  On a pending numbered migration they refuse with `migration_required`, naming `oxid state
  migrate`, instead of applying it; write functions older than this oxid's alone do not stop them.
- Behaviour change: on PostgreSQL the first 0.11.4 write to a database whose write functions are
  still version 3 is refused (`migration_required`) for every login that may not install them:
  after `setup-roles`, every writer that is not a member of the owner role; before it, every
  login that does not own oxid's tables. Run `oxid state migrate` with 0.11.4 once, as the owner,
  at a quiet time (it creates three tables, which briefly blocks writes to `workspaces`).
- Behaviour change: saved plans are `oxid-plan-v2`. 0.11.4 refuses a 0.11.3 plan file as an
  unsupported format (`oxid-plan-v1`), and 0.11.3 refuses a 0.11.4 one: plan again
  after upgrading. On SQLite without encryption, applying a plan needs the
  `<database>.plan-keys/` directory next to the database (a CI job that carries only
  `.oxid/oxid.db` from plan to apply must carry `.oxid/oxid.db.plan-keys/` too; without it the
  apply is refused `saved_plan_mismatch`). On PostgreSQL `plan -out` is refused
  (`migration_required`) until the 0.11.4 functions are installed, and a planner login needs
  `oxid_plan_key`, which 0.11.4's `setup-roles` and `grant-writer -plan-only` grant; a plan-only
  group made by 0.11.3's `grant-writer -plan-only` cannot `plan -out` until that runs with 0.11.4
  (0.11.4 warns administrators).
- Behaviour change: an update, delete, replace, move or import at an address whose provider
  operation a dead run never finished is refused (`quarantined`) by `apply`, `destroy` and
  `refresh`, naming `oxid state pending reconcile <address>`. Before, only a create was refused
  there, and other changes went ahead with a warning. `destroy` also refuses over unfinished
  creates. The refusal of an operation whose run may still be going names `oxid state unlock
  --run <id>`, then `reconcile`, and neither names `oxid state pending clear` any more.
- Behaviour change: a write to a workspace that was encrypted and has lost its key rows is
  refused (`encryption_downgrade`) when a key is configured and the run history shows the
  encryption: a succeeded `enable`, `rotate-key` or `rekey` newer than every disable, or a recent
  run naming one of its key ids. Before, oxid warned "configured but not enabled" and wrote plain
  text. A workspace never encrypted keeps that warning. (#101)
- Behaviour change: a key from a key service (`aws_kms`, `gcp_kms`, `openbao`, `external`) whose
  current row sits beside a retired one must be vouched for by the retired key, else every command
  refuses `key_succession_unverified`, naming `oxid state encryption rekey`. This also stops a
  rekey that 0.11.3 started and left unfinished, and a workspace after a 0.11.3 `rotate-key`,
  which drops the voucher: rotate and rekey with 0.11.4. Passphrase keys are not checked. (#102)
- Behaviour change: `-refresh=false` reads data sources, as OpenTofu does, so such plans now make
  data source reads and take longer than in 0.11.3. A destroy plan with it reads none and uses
  cached state ("Using cached state"), as OpenTofu's. The line "Skipped (no cached state, use
  --refresh to read)" is gone. (#199)
- Behaviour change: an `encryption` block in an override file is merged into the module's by
  OpenTofu's rules (key providers and methods by type and name; a `state` or `plan` target takes
  the override's `method` and `fallback`, and stays `enforced` if either sets it) instead of
  refused. (#37)
- Behaviour change: `plan -json`, `apply -json` and `destroy -json` write OpenTofu 1.11.5's
  `ephemeral_action_started` and `ephemeral_action_complete` messages for each ephemeral open,
  renew and close, and a `planned_change` with action `open` (`<address>: Plan to open`) per
  opened instance. (#38)
- Behaviour change: a provider error gains one cause in its chain, `provider <source>, stage
  <stage>, retryable: yes|no`, for scripts that match on error text. With `-json` the error has
  `details.provider_failure` (`provider`, `address`, `stage`, `retryable`, `run_id`), whatever its
  code. `retryable` comes from the gRPC status or the transport, never from the message, and is
  never true for an `apply` past its deadline or a provider that exited.
- Behaviour change: `oxid init`, `oxid import tfstate` and `oxid sync` print a fidelity report on
  stderr ("Fidelity: 42 addresses, 3 outputs, kept exactly", or a warning listing what differs
  and the fields oxid does not keep), and their `-json` documents gain `fidelity`. It never
  refuses unless `-strict-fidelity`. Fields oxid names but does not keep (resource identity,
  `create_before_destroy`, `check_results`) are listed once per workspace and source, then one
  note line on later syncs.
- Behaviour change: `oxid init -adopt-lineage`, a bare `oxid apply -take-over` and `oxid
  workspace delete` are refused (`migration_in_progress`) while the workspace has a migration
  past `assessed`, naming `oxid migration cutover`, `abort` or `retire`. An `assessed` record
  blocks nothing: a bare take-over or adopt-lineage over it aborts it, and `workspace delete`
  deletes it with the workspace.
- Behaviour change: 0.11.3's `oxid state setup-roles` refuses a schema 0.11.4 installed (it finds
  functions it did not make): run `setup-roles` with 0.11.4. 0.11.3's `workspace delete` fails,
  deleting nothing, on a workspace that has a migration record.
- Behaviour change: on PostgreSQL every login that holds rights on `resources` gets the same
  rights on the new table `migration_records`, which the write functions read; a login given
  table rights by hand later needs it too (the refusal names the grant).
- Behaviour change: the first read-write SQLite open after a run that ended uncleanly runs
  `PRAGMA integrity_check`, once per such run (kept in `<database>.integrity-checked`), so that
  open is slower once. A damaged file is refused with `state_corrupt` and the restore steps,
  as is any "malformed" or "not a database" error from SQLite.
- Behaviour change: `oxid state encryption enable`, `rotate-key` and `rekey`, and every
  workspace migration step, record a `plan`-operation run (`provenance.details.encryption_event`,
  `migration_event`, `migration_verify`), and every state-writing run of an encrypted workspace
  records its key id (`provenance.details.kid`). `oxid history` and the run listings leave plan
  runs out; `oxid migration status` and `oxid query` show them.
- Behaviour change: `oxid query` on SQLite lists the new table `migration_records`.
- The warning for an update over a writer a shallow or partial clone cannot check now ends "Set
  OXID_STALE_GUARD=strict to refuse such updates now: from oxid 0.12.0 they are refused by
  default.", and the run records it (`provenance.details.stale_guard_warning`). Give CI the full
  history (`fetch-depth: 0`). (#59)

### Added

- `oxid migration`, a workspace migration (not `oxid state migrate`, which migrates oxid's own
  schema), recorded in the table `migration_records` and in runs
  ([guide](docs/migrating.md#6-the-guided-migration-oxid-migration)):
  - `assess`: ready, degraded or blocked per workspace, with a versioned JSON report, from static
    checks; `-check-credentials` adds one metadata call per backend and, for HCP Terraform, the
    execution mode, agent pool, variable names, variable sets and run triggers (GET only, never a
    value); `-bundle FILE` writes a masked, owner-only tar for a support request;
  - `verify`: OpenTofu's and oxid's plans of a copy of the state, with refresh, in an owner-only
    temporary directory, normalized and compared (`equal`, `accepted`, `differs`,
    `inconclusive`), with accepted differences in `-accepted FILE`; the reference is OpenTofu
    1.11.5 or 1.12.16 (`-reference-version`, downloaded and checked against a built-in SHA-256),
    or `-reference PATH` / `OXID_REFERENCE_BIN`; the reference's backend is replaced by a local
    one in that directory, and a configuration that would make it initialize another is refused;
  - `freeze`, `cutover`, `status`, `reconfirm [-adopt-source]`, `handback [-cancel]`, `retire`,
    `abort` and `bulk assess|verify|cutover -inventory FILE` (canary first). Freeze, cutover and
    handback refuse while an oxid older than 0.11.4 ran on the workspace recently.
  - After the cut-over oxid watches the old backend on every write, `plan`, `drift` and `status`
    (a metadata call; `OXID_SOURCE_WATCH_TIMEOUT`, default 10 s), and refuses writes once
    Terraform wrote it (`source_written`).
- `oxid sync -accept-source` (end a handback whose source differs from oxid's export, a person)
  and `oxid sync -json` (`workspace`, `updated`, `added`, `removed`, `fidelity`).
- `-strict-fidelity` on `init`, `import tfstate` and `sync`: refuse a state with fields oxid does
  not keep (`unsupported`, before writing), and fail when what oxid wrote differs from it.
- `oxid state pending inspect [ADDRESS]` (reads only; agents may run it) and `oxid state pending
  reconcile ADDRESS` with `-accept-read`, `-keep-state` or `-absent`, which reads the object back
  and records what is true ([recovery](docs/state-and-safety.md#unfinished-operations-inspect-and-reconcile)).
- Forward-compatible schema: a later oxid can mark a numbered migration as readable by 0.11.4,
  which then opens that database read-only (plans and queries work; writes refused
  `schema_too_new` with `details.mode: "read_only"`). Unknown columns read as NULL in `oxid
  query`.
- PostgreSQL write functions version 4, keeping every version 3 function 0.11.3 calls, and the
  tables `migration_records`, `plan_keys` and `client_sightings`.
- Error codes `migration_in_progress`, `migration_precondition`, `source_written`,
  `verify_reference`, `quarantined`, `encryption_downgrade`, `key_succession_unverified`,
  `state_corrupt` and `record_changed` ([agents](docs/agents.md#error-codes-of-0114)).
- A capability matrix ([docs/capability-matrix.md](docs/capability-matrix.md)) generated from
  `tests/capabilities.csv`, and a test that fails on a language construct the parser reads that is
  neither tested nor refused by name.
- OpenTofu 1.12.16 as a second reference: the weekly corpus runs against 1.11.5 and 1.12.16, each
  with its own baseline, and the differences are listed in
  [compatibility](docs/compatibility.md#opentofu-112).
- Tested backup and restore: CI restores a `VACUUM INTO` copy and a `pg_dump` (PostgreSQL 14, 16
  and 17) over a later state and plans no changes ([backups](docs/state-and-safety.md#backups)).
- `bench/run.sh` measures peak memory, database writes, lock wait and the error rate over
  `BENCH_REPEAT` runs, and times `import tfstate`; `tests/e2e/evidence.sh` writes the release's
  evidence report.
- Every 0.10 to 0.11.3 fix in this file is mapped to the test that guards it
  (`tests/fixtures/regressions.csv`, checked by a test), and fixes that had none have one now.
- CI runs the upgrade tests against 0.11.3 too, runs 0.11.3 and this build on one SQLite file
  and one PostgreSQL schema, checks 0.11.3 on version 4 functions and that plans never cross the
  two versions, and verifies the accepted parity fixtures against OpenTofu 1.11.5 and 1.12.16.
  (#52)

### Fixed

- A Google Cloud KMS call gives up after 45 seconds, the token fetch included, with
  `encryption_key_missing` naming Google's token service or Cloud KMS; before, a stalled network
  path could hold the command.
- A plan whose refresh finds an object deleted lists it in the plan JSON's `resource_drift` as a
  delete, as OpenTofu 1.11.5 does.
- Plan JSON reports each resource's provider schema version; it said 0 for every resource, so
  `oxid migration verify` could never pass on resources whose schema is above version 0 (an AWS VPC,
  subnet, security group or DynamoDB table, among others).
- A plan whose refresh finds an object changed outside oxid lists it in `resource_drift` as an
  update, as OpenTofu does; before, only deleted objects were listed. The streamed drift and
  `resource_drift` now compare the same objects.
- `oxid migration reconfirm`'s `noop_plan` refusal names the addresses that differ, the source's
  extra resources and the outputs that differ, in its text and in the `-json` details.
- `oxid migration handback -cancel` refuses when the source holds no state, unless a person passes
  `-source-gone-ok` (refused in agent mode); before, it warned and went ahead.
- A verify directory kept with `-keep` is never removed by the 24-hour sweep of killed runs'
  directories.
- The error for a key that does not match the workspace's names `oxid state encryption rotate-key`.
- Two `oxid migration cutover` runs at once: the second is refused (`migration_precondition`,
  `state`) while the first may still be running, instead of redoing its final sync so that both
  failed. A rerun after a cutover that ended waits for that process to be gone; on Windows, which
  cannot tell, it waits out the lock time (10 minutes) since the record's last change.
- A cutover on another host counts as running while it renews its workspace lock, which it now
  holds through its verify too (a `sync` meanwhile waits for it), so a verify longer than the lock
  time no longer lets a rerun in; a rerun that resumes a committed final sync waits the same way.
  A cutover that fails before its take-over (a final sync that fails, a verify that does not pass,
  a source written since) clears the runs it stored, so a rerun from another host does not wait
  for it.
- `oxid migration handback` after `oxid migration reconfirm` and an apply exports above the source
  serial reconfirm accepted; before, it was refused unless `-force`. A handback refused because the
  source was written leaves the record as it was; before, it moved to `hand_back_pending`.
- `oxid migration reconfirm` saves the source's new serial only once the record moved to
  `oxid_owned`: a reconfirm that lost a race (a handback or abort meanwhile) leaves the export
  check on the old serial.

### Security

- Saved plans no longer hold a plain SHA-256 of each variable value: the configuration and
  variable values are bound by HMAC-SHA-256 commitments, and the whole file by a MAC, under a
  key per workspace (derived from the data key with encryption on; otherwise a random key in
  `<database>.plan-keys/<workspace id>` on SQLite, owner-only, or the private table `plan_keys`
  on PostgreSQL). A key file readable by others is made private with a warning; one others can
  write is refused.
- #101 and #102: the plaintext downgrade and the unvouched key swap above.
- A key swap that deletes every key row and inserts one current key-service key is refused with
  `key_succession_unverified` when the newest run's key differs and no enable, rotate-key or rekey
  names the new key.
- `oxid migration verify` redacts sensitive numbers and booleans in its report, not only strings.
- #168, shipped in 0.11.2, gains a test for a plain history value written by hand in mode
  `full`, beside the existing ones (an OpenBao redirect to plain http, a plain pending operation,
  recovery into another workspace).
- `oxid migration verify` gives the reference oxid's environment without oxid's secrets, the
  CLI argument and data-directory overrides or trace logging, refuses `-keep` and a chosen
  reference binary in agent mode, and masks sensitive values in its report. The `assess` bundle
  masks run secrets, credential-like environment values, tokens read from files and
  `Authorization` headers. HCP Terraform is read with GET only, and variable values are never
  kept or printed.
- Free text stored with a migration step (`-paused`, `-by`, `-attest`) is sanitized (control
  characters and escapes removed, at most 512 characters), and refused when empty or when it
  looks like a secret.

### Known limits

- Only OpenTofu 1.11 and 1.12 are `verify` references; Terraform is not.
- The source watch detects a Terraform write after the cut-over on the next oxid run; it does not
  prevent one. A 0.11.3 runner does not honour the migration's refusals; on SQLite its writes
  during a handback go through (PostgreSQL's version 4 functions refuse them). On SQLite the
  guard compares each runner's own clock.
- The downgrade refusal (#101) relies on run history, which whoever can write the database can
  delete; `enforced = true` is the defence that holds. A fresh workspace with one key row and no
  sealed value yet can have that row swapped undetected (#102); `enforced` writes defend it.
- `oxid migration verify` exports the state under the workspace lock, so on PostgreSQL it needs a
  writer login. It runs provider reads and data sources with the environment's credentials: use
  read-only ones.
- Resource identity (#137) is not stored yet: `verify` and the 1.12 corpus leave it out of the
  comparison, and `oxid state export` writes states without it.
- PostgreSQL has no query view of `migration_records`; `oxid migration status` reads it.
- Against OpenTofu 1.12, oxid still lists ephemeral resources in the plan JSON, prints 1.11's
  text for imported resources, and names no `action_reason` where 1.12 names
  `replace_by_triggers` ([compatibility](docs/compatibility.md#opentofu-112)).

## v0.11.3 (2026-12-28)

- Behaviour change: every read of a Terraform backend (`init`, `import tfstate`, `sync`, `state export`, `apply -take-over`, the listing of its other workspaces) gives up after 60 seconds (`OXID_BACKEND_READ_TIMEOUT` changes it), the S3 SDK's retries and a pg connect included, naming the backend and its endpoint without credentials. Before, an s3 or pg backend that accepted the connection and never answered held the command forever. The gcs, http, remote and azurerm readers' HTTP timeout follows it, 5 seconds later, so a stalled read ends with that message too (before, at the default 60 seconds, the client's "error sending request" came first); cloud credential and key service requests keep their 60 seconds, and an invalid `OXID_BACKEND_READ_TIMEOUT` is warned of once. (#192)
- Behaviour change: a gcs backend whose bucket does not exist is an error, as in OpenTofu, creating nothing; a missing object in an existing bucket is still no state yet. The two are told apart by GCS's answer to the read itself ("No such object", or the XML API's `NoSuchKey`, is no state; any other 404, an empty one included, fails), so the object roles (`roles/storage.objectViewer`) are enough. Before, `oxid init` read it as an empty backend and made a new workspace oxid owned, whose plan created everything. The s3 (`NoSuchBucket`), azurerm (a missing container or account) and remote or cloud (a missing organization or workspace) readers already failed so. (#192)
- The s3 backend reader's errors give the kind of failure, and for an answer its HTTP status, error code and message, never the SDK's dump of the request ids, response headers and body. A reader timeout under a second is named as set (`within 500ms`; before, `within 0s`). (#192)
- The pg backend reader's errors name the server and the kind of failure (refused, timed out, TLS failed, authentication failed, or the SQLSTATE), never the database driver's message, so no user name or password reaches the output or the log file, whether it was in `conn_str`, `PG_CONN_STR`, `PGPASSWORD` or percent-encoded. (#192)
- Behaviour change: on PostgreSQL every state read has a deadline on the client, the pool's wait for a connection plus the session's `statement_timeout` (5m30s by default), and fails naming it instead of waiting for a database that stopped answering. `oxid query` keeps its own `OXID_QUERY_TIMEOUT`, and `0` still means no limit. (#91)
- Behaviour change: a crashed oxid run on the same machine is reclaimed once its locks missed a renewal, up to 180 seconds after it last renewed them, or once its run is older than the lock lease (10 minutes) when it held no lock; before, at once. A cloned machine shares the host id, so a live run there is no longer taken over. `oxid state unlock` still frees a crashed run's locks at once. (#122)
- Behaviour change: `terraform_remote_state` reads the outputs of the oxid workspace that holds the state it names (one imported from that state and applied by oxid since), from oxid's database, with no read of the old backend, and says so once per workspace. Before, it read the backend, whose state stopped changing at the import. Two such workspaces for one state refuse the plan, naming both; a sensitive output stored with a key this run does not have refuses it, naming the workspace. A mirror (`oxid sync`) or a workspace not applied since its import still reads the backend. (#194)
- `terraform_remote_state` reads the gcs, http, pg, remote and cloud backends, as `oxid init` does, besides local, s3 and azurerm. (#194)
- `oxid validate` warns of what a later plan or apply would refuse, from the configuration alone and through every module: WinRM provisioners, connection types other than SSH, `proxy_host`, an unknown `target_platform`, ephemeral values where they are not allowed (outputs, module variables, `for_each`, import IDs), `try` and `can` with `...`, `base64gzip`, and `terraform_remote_state` backends and settings oxid does not read. (#195)
- Behaviour change: `oxid init` of a backend oxid reads over the network (s3, gcs, azurerm, http, pg, remote, cloud) that holds a state, and `oxid import tfstate` (a file or standard input too) while the configuration has a backend block other than `local` (one oxid does not read included), make a read-only mirror of it (recorded as `sync`), as `oxid sync` does: apply, destroy, refresh, taint, untaint, `import ADDRESS ID` and the state edits are refused with `mirror_workspace` until a person runs `oxid apply -take-over`, while plan, query, output and drift work. A CI job that applied on merge right after `init` needs that take-over once. `init` ends by saying so, and warns once when the state is in a SQLite file on that machine only. An empty backend is oxid's at once, as before; a workspace 0.11.2 imported stays writable until `oxid sync` or a take-over. An import into a copy that is to become a mirror replaces its rows, as `sync` does. (#191)
- Behaviour change: `oxid init -adopt-lineage` is refused on a mirror (`oxid sync -adopt-lineage` reads the contents too), and elsewhere takes the backend's lineage only when the backend holds exactly what `oxid state export` writes now; otherwise it is refused (`backend_changed`) until a person compares `tofu state pull` with `oxid state list` and passes the new `init -force`. An owned workspace stays owned (recorded as `adopt-lineage`), as it does after `import tfstate -force` (recorded as `import -force`): `oxid sync` stays refused on both. `import tfstate` without `-force` into a workspace oxid wrote is refused also when no source is recorded, if the configuration names a remote backend. (#191)
- Behaviour change: the rollback. After `oxid state export | tofu state push -`, `oxid sync` without a file makes the workspace a mirror again when oxid exported after its last write, the backend holds exactly oxid's state with a serial above the one oxid last read (a pushed export), and oxid wrote nothing since, even an apply that changed nothing (recorded with `rollback: true`); a take-over that changed nothing, or an export never pushed, leaves the backend as it was, and a sync after it stays refused; a Terraform apply in between keeps it refused, naming the serial Terraform wrote above oxid's last export and the way back (import its changes with `import tfstate -force`, push oxid's state again, sync); without an export since oxid's last write it says to push first. Both this and `-adopt-lineage` need the providers' schemas installed (`oxid init`): a provider OpenTofu's state names on `registry.opentofu.org` and oxid's lock file on `registry.terraform.io` is one provider, so the export loads its schema and the sync finds it (before, "the providers' schemas are not installed", which `oxid init` did not mend), and the export keeps each resource's address as the state had it, writing a resource oxid created on the registry the imported state used for that provider. (#191)
- `oxid sync`, `oxid apply -take-over`, a re-run of `oxid init` (with `-adopt-lineage` too) and `oxid import tfstate` without a path read the Terraform workspace the workspace was imported from: after `TF_WORKSPACE=default OXID_WORKSPACE=app-prod oxid init`, `OXID_WORKSPACE=app-prod oxid sync` (the rollback's too) reads `default`; before, it read a Terraform workspace named `app-prod` and failed with "No Terraform state", the re-run `init` was refused as another state, and the import found no state. The take-over writes nothing to the backend, so the Terraform workspace selected (`.terraform/environment`) no longer refuses it; `oxid state export` still refuses one, since `tofu state push` writes there, and says to select the Terraform workspace the state came from (`tofu workspace select NAME` or `TF_WORKSPACE=NAME`), with `-force` last, naming the state a push would then replace. `TF_WORKSPACE` still names the Terraform workspace to read; one that holds another state is refused (`state_mismatch`). (#191)
- `-backend-config` works through the flow: `oxid sync`, `oxid apply -take-over` and `oxid state export` (`state pull`) take the flags `oxid init` was given, and are refused naming them when they are missing (`backend_changed` for the take-over and the export, `state_mismatch` for sync) or name another state (`state_mismatch`; a take-over the cross-root guard refuses names both causes, other flags or another root that needs `OXID_WORKSPACE`, where before it named only the second). Flags naming a key that holds no state are refused with `state_mismatch` saying so. `oxid sync` without a file also refuses (`state_mismatch`) when the backend block now names another state than the one the workspace holds. (#191)
- Behaviour change: `oxid apply -take-over` of a remote backend's state kept in a SQLite file is refused in CI (`CI` set to anything but `0` or `false`, or a CI system such as Atlantis detected), naming `OXID_DATABASE_URL`: two jobs with a SQLite copy each could both take the backend over. Elsewhere it warns. (#191)
- Behaviour change: in agent mode `oxid sync` without a file runs into a new workspace or a mirror; from a file or standard input, into a copy oxid may write, or with `-adopt-lineage` it is for a human (`approval_required`), and an owned workspace is refused (`mirror_workspace`). (#191)
- The destroy command reads `terraform_remote_state` outputs from oxid's copy as plan and apply do, and warns as they do about a frozen state. (#194)
- `oxid drift` of a state imported from Terraform skips its data sources, as plan does. Before, each was read as a managed resource ("the provider has no resource type ...") and reported as "in state but not in config", exiting 2. (#191)
- Behaviour change: a root no longer writes another root's workspace in a shared database by mistake. Each run records its root, the repository (its normalised `origin`, or its first commit without one) and the directory in it, never the remote's URL as given. Before anything is written, plan, apply, refresh, destroy, taint, untaint, `import ADDRESS ID`, `state rm`, `mv`, `recover` and `replace-provider` compare first the state source, offline (the backend settings as written, without the environment or URL queries, or a local state file's lineage), and refuse another one (`state_mismatch`); where that cannot tell, the root that wrote last: from a different root any apply that changes something is refused, a plan only when it deletes, replaces or forgets, and every other command at once (`state_mismatch`, naming both roots and `OXID_WORKSPACE`). The source check, and the root check of commands other than plan and apply, come before any provider call; plan and apply decide the root check on the plan, after reading data sources and planning, before applying. A root moved with `git mv` and committed is accepted by a whole apply from its new place, which records it there, also when it changes nothing in a workspace oxid already owns (in a copy imported from Terraform, the first apply that changes something records it, so the workspace stays a copy). Outside git, and for workspaces only 0.11.2 or older wrote, nothing is compared. This is an accident guard, not a security control. (#193)
- Behaviour change: `oxid init -backend=false` installs modules and providers and opens no state database: nothing is imported, no workspace created, no backend read, and on PostgreSQL no connection is made (before, the flag had no effect). `-backend-config` is said to be ignored with it. Run `oxid init` before `oxid plan`. (#195)
- Behaviour change: plan, apply, refresh and destroy before `oxid init` (no `.oxid/oxid.db`) are refused with `not_initialized` (after any configuration error), creating nothing. Before, they created an empty database and then failed with "No default workspace". On PostgreSQL they still create oxid's tables in an empty schema and fail that way, as docs/commands.md says. (#195)
- Behaviour change: `oxid validate -json` may report warnings (`warning_count`, diagnostics with `severity: "warning"`) for what a plan or apply would refuse; the exit status stays 0 without errors. Its provider count includes providers named only in `required_providers`. (#195)
- Behaviour change: a re-run of `oxid init` makes no backend call: it lists the backend's other Terraform workspaces only when this init read the backend, leaves out those a workspace of this database already holds, and prints one warning when the listing fails. (#192)
- Behaviour change: in agent mode the `output` and `show` forms that would print a sensitive value in plain text are refused with `sensitive_output`, printing no value: `oxid output NAME`, `output -raw NAME` and `output -json NAME` of a sensitive output, `output -json` when any output is sensitive, `show -json` of a state with a sensitive output or attribute, and `show -json PLANFILE` and `plan --json` when the plan holds a sensitive value. Every form of `output` is refused too when an output not marked sensitive shows the value of a marked attribute or of a sensitive output. `oxid output` alone still shows `<sensitive>`, and plain `plan` is allowed. Values that may come from another state's sensitive outputs, which `terraform_remote_state` does not mark: every 0.11.3 run that writes state records one flag, `read_remote_sensitive` (`true` when a state it read, or will read only at apply, had a sensitive output; a whole plan whose remote states have no instances records `false`; a run that reads none carries the newest writer's value; an apply of a plan file keeps its plan's; plan runs never count), and agent mode refuses `show -json`, `show PLANFILE`, `plan --json` and every `output` form that prints a value, and masks every value in the `Outputs:` list `apply` and `refresh` print after applying, when a writer recorded `true`, whatever the configuration says, or the configuration declares a `data "terraform_remote_state"` and this command read a sensitive one, or the newest writer recorded neither value (0.11.2 or older, an import or sync, or none yet). A plan file carries whether the rule refused when it was made, so `show` of it is refused wherever it is read. It over-refuses, for good once a writer recorded `true`; a mirror or copy of Terraform state, and 0.11.2 history, are let through after a newer 0.11.3 apply that reads the remote state and finds no sensitive output (for a mirror, a human's take-over first). Not covered: plain `plan` and the plan `apply` and `refresh` show before applying (values as usual), `oxid query`, `oxid state show`. A secret oxid holds no mark for, or one changed on the way (`base64encode`), still shows: agent mode is not a security boundary; encrypting the state and withholding the key is. (#105)
- An encryption key change (state encryption enable, rotate-key, rekey) waits for its lock renewal between batches, so a slow renewal no longer stops it with "renewing them timed out".
- An encrypted workspace's saved plan lists a secret holding a newline, a quote or a backslash among those its apply seals: before, its apply stored a `terraform_remote_state` sensitive output like a PEM key in plain text. (#105)
- A PostgreSQL URL without a user part (`postgres://host/db?user=...&password=...`) is no longer printed with its query: the startup line, connection errors and network mirror messages drop the query and fragment of every URL they show. The http backend reader drops the fragment too.
- `oxid state export -out` over an existing file names the way through: export to another file (`-out=oxid.tfstate`), then `mv terraform.tfstate terraform.tfstate.pre-oxid && mv oxid.tfstate terraform.tfstate`. (#196)
- `oxid state export` lists a resource's instances in OpenTofu's order (`x[2]` before `x[10]`), and the content checks of `-adopt-lineage`, the rollback `sync` and the export guard compare content, not the order a writer lists resources, instances, `sensitive_attributes` or `dependencies` in: a state OpenTofu wrote with `count` of 11 or more was refused as changed. (#191)
- Behaviour change: `oxid apply -take-over` takes the workspace lock, so a PostgreSQL writer scoped to part of the workspace (`grant-writer -module`) is refused (`write_not_permitted`) rather than taking the whole workspace over; before, a take-over with no changes succeeded for it. (#191)
- A git `origin` that is a local path with a non-ASCII character in its first bytes no longer makes every state-writing command panic, and a refusal between two checkouts that name one repository through different hosts (an SSH host alias) says to give both the same origin URL, also when the two name the root's directory in another case. (#193)
- The cross-root guard accepts a root as moved only when its old directory was committed once, is tracked no more, and holds no configuration file on disk, and this root's directory appeared where the old one went: in the last commit that touched the old directory and not in the one before it (or, for a move not committed yet, in git's index and not in HEAD). A root directory never committed, left on disk, or there before (another root of the repository that existed all along) is another root, so its apply is refused as its plan is. Before, after a `git mv` of one root any other root of the repository could apply, and delete, over its workspace. (#193)
- Windows: Ctrl-C, Ctrl-Break or closing the console before a run holds its locks (during a plan, or at the apply prompt) closes the ephemeral resources open and exits 130, as on Linux and macOS. Before, the process ended with them open. (#85)
- Correction: the 0.11.2 notes said release archives are reproducible; they were not, since the binaries still named build paths (the Rust library sources in the musl builds, a C dependency's sources under the Windows runner's user directory). From 0.11.3 the Rust library sources are mapped to `/rustc/<commit>` and Windows builds use a `CARGO_HOME` that names no user, the release fails when a binary names a runner path, and each release builds the `linux-musl-amd64` tarball again on another runner, in another directory, and stops when the two differ. docs/verifying-a-release.md shows the rebuild with the new flag. (#142)
- A release needs one approval, in the `release` environment, before its draft is made; signing, verification, publishing and the Homebrew update run in an environment only `v*` tags can use, which alone holds the tap token. The release stops when the tag is not on `main`, and a stable release is not published when the tap token is missing or cannot read the tap (before, the Homebrew update was skipped with a warning). (#45, #72)
- CI runs the upgrade and downgrade tests against 0.11.2 as well, and checks that a released 0.11.2 runner on the same database reads 0.11.3's mirrors, `adopt-lineage` and rollback records, and a two-root database, as 0.11.3 does. (#52)
- When `OXID_WORKSPACE` names a workspace that does not exist, the hint names the Terraform workspace `oxid init` would read, and how to read another (`TF_WORKSPACE=default OXID_WORKSPACE=app-prod oxid init`), and `init`'s hint for another Terraform workspace with state names `OXID_WORKSPACE` too when it is set. The migration guide's section on several roots on one database imports each root's `default` that way and loops over a root's Terraform workspaces with names per root; the workspace loops run in zsh as in bash; the Atlantis README's per-project `OXID_WORKSPACE` names the top-level project `root` and keeps `a/b` apart from `a-b`; and the guide says that `oxid query` on PostgreSQL needs `oxid state setup-query-role` first, and that an oxid consumer with a SQLite file of its own reads a producer's old backend, and that HCP `workspaces { tags }` needs `TF_WORKSPACE` for the oxid workspace `default`. (#196)
- The migration guide starts with the whole flow (upgrade every runner, preflight, the shared database, one `init` per Terraform workspace, then a person's sync, plan and take-over), and covers ownership, partial configuration, workspaces, several roots on one database, side by side use, CI (the GitHub Action, Atlantis, GitLab), keeping the `backend` block, and the rollback; `OXID_STALE_GUARD=strict` is recommended in CI. The compatibility, commands, agents and PostgreSQL pages and the Atlantis README follow the new behaviour. (#196, #59)

## v0.11.2 (2026-12-25)

- Mode full: a plain value in an encrypted workspace that no unfinished `enable` explains is refused as written outside oxid (changed by hand, or restored from a plain backup), and `enable` and `rekey` refuse to seal it, changing nothing; `enable -accept-plain` seals it as it is, recorded in the key row and refused in agent mode. Before, the refusal said to run `enable` again, which sealed the forged value so that `state show` presented it as trusted. Only an `enable` that has not finished is pointed at.
- A KMS call that times out or cannot connect is reported as that, naming the endpoint, not as the key provider refusing the data key.
- `oxid state encryption rekey` checks that every stored value opens before it writes its new key: a value no key opens (changed or copied by hand) now stops it with nothing changed, and the workspace still opens with the current key (before, the new key rows were already written, so the workspace then opened only with the new key while the message said the old one was kept). `status` names such a value instead of failing. A runner that has only one key of a rekey that did not finish is told so and how to finish it. `rekey -drop-unreadable` is in the encryption docs' command table.
- `init` shows a provider of a shared plugin cache at its path in the cache, not at the private copy oxid runs (removed after the run). A KMS refusal no longer ends its reason with two periods.
- Plan JSON lists ephemeral resource instances as OpenTofu does: in `resource_changes` (action `open`) and `planned_values`, never with a value, and in `configuration`; a reference to one names the instance (`ephemeral.random_password.p`), no longer also its type. (#86)
- Plan JSON's `configuration` lists the data source scoped to a `check` block. (#86)
- The human plan of an import that must be replaced prints OpenTofu's `# Warning: this will destroy the imported resource` line, and an import shows every attribute, unchanged ones too, as OpenTofu does. (#86)
- A provider that exits before its handshake fails the run at once with its exit status, even when a process it started still holds its output open (before, oxid waited for the 60 second handshake timeout), and what it started is killed with it. (#164)
- HCL whose operators have operands that fail to parse, nested (`a = c % c % {c % c % {...`), fails at once: the parser read each failed operand again, so the time doubled with each level and a few hundred bytes of configuration, template, lock file, CLI configuration, `TF_ENCRYPTION`, `-backend-config` file or quoted variable type could take minutes. oxid builds hcl-edit 0.10.1 with that fixed (`vendor/hcl-edit`); every file of a corpus of public modules parses as before. A text repeating more than 256 object keys is refused (each repeat is parsed again). (#108)
- An `oxid init` killed before its import committed no longer counts as an import: the next `init` imports the state (before, it imported nothing and `plan` proposed creating every object). Only a run that wrote state counts.
- `oxid state encryption enable` records that it finished only after it compacted the database: one stopped before that is reported by `status` and warned by every command, and running `enable` again removes the plain copies (before, `status` said every value was encrypted while the SQLite file's free pages still held them).
- Tests: a debug-only `OXID_TEST_FAULT=kill-at:<operation>:<step>` kills oxid at each commit boundary of `import tfstate`, `init` adoption, `sync`, `state mv`, `state rm`, `taint`, `import resource`, `state export`, the key changes and the SQLite and PostgreSQL migrations; tests/crash_points_test.rs kills each step on SQLite and PostgreSQL and checks that the state opens, no row is lost or duplicated, a second run completes, the plan is as expected, the locks are taken back and no canary secret is left in plain text. (#49)
- Tests: two `-target` applies of different addresses whose outputs are stored together, on SQLite and PostgreSQL, and a release-build check (CI) that the fault hooks are compiled out. (#48)
- The OpenTofu parity corpus runs in CI: `tests/e2e/corpus.sh selftest` on every pull request, and the whole corpus weekly and before a release (`.github/workflows/corpus.yml`), which fails when a configuration that planned the same stops matching, in plan JSON or in the human plan text, or the same-plan count drops. The corpus grows from 201 to 261 configurations with 60 local fixtures for override files, provider `for_each`, ephemeral resources and variables, and `import`, `removed`, `check` and `moved` blocks. (#86)
- PostgreSQL's write functions are versioned apart from the table schema: an oxid that finds older ones installs its bodies under the migration lock, once, with no new migration number, so 0.11.0 and 0.11.1 runners keep opening the database. `docs/postgresql.md` has the rollout order for a shared database. A writer login that may not install them is told that the owner must run `oxid state migrate`, with the installed and this oxid's versions. (#42)
- PostgreSQL: rolling out a 0.11 patch release no longer locks older 0.11 runners out (no migration number; a backup and `oxid state migrate` once, then the runners, as `docs/postgresql.md` describes). Whether read-only commands apply pending migrations is unchanged. (part of #52)
- PostgreSQL: `oxid_adopt_lineage` ignores `fresh` (it reset row versions and could lower the serial), refuses a serial below 0 or above 2^62, and lets a scoped writer change the lineage only of a workspace that held no row before the import. (#55)
- PostgreSQL: a re-encryption batch is written only under the key change's unexpired workspace lock and at the row versions it read; a lease lost while a batch waited fails the change, and a row written meanwhile stays as written. (#56)
- Root outputs are stored in one write, only while the workspace's serial is the one read before the rows they were evaluated from; otherwise they are evaluated again from the rows the other run committed and stored, once; if that loses too, they are left for the next apply with a warning. Whenever outputs are shown but not stored (that case, or a login that may not write outputs), `-json` omits them from its outputs message. (#57)
- PostgreSQL: a run started and completed is stamped by the database's clock for every login, so a runner's clock skew no longer moves run times. (#66)
- PostgreSQL: a connection whose `search_path` is not `OXID_DATABASE_SCHEMA` (a pooler that drops the `options` startup parameter) is refused when oxid connects, before any read or write. (#92)
- PostgreSQL: a migration waits at most 10 seconds for another session's table lock, then stops, names the sessions holding locks and changes nothing; it has no statement timeout under the migration lock. (#93)
- A run whose locks expire after its process died on another host is marked `crashed` by the next lock acquisition (error code `lease_expired`), on SQLite and PostgreSQL. (part of #95)
- PostgreSQL: a scoped writer begins only running runs (oxid records a saved plan's and a refused run by beginning and completing one), reports results only for addresses in its scopes, has a changed row recorded as an update rather than `no-op`, and names only its own runs as a row's revision. (#113)
- PostgreSQL: any error after a state write that the server did not report (not only an I/O error) leaves the write's outcome unknown, so it is not replayed one write at a time. (#119)
- PostgreSQL: only a running run can be completed, for every login: a crashed or finished run stays as recorded. (#120)
- PostgreSQL: oxid sets READ COMMITTED on its connections, so a database or role whose default isolation is SERIALIZABLE no longer refuses every write. (#133)
- PostgreSQL: two first `oxid init` runs at once both succeed, with the same workspace. (#134)
- PostgreSQL: a scoped writer's locks need a TTL of at most an hour, when taken and when renewed. (#174)
- Lost state locks now ask providers to stop the operations in progress, as a first Ctrl-C does, since another run may take the locks and change the same objects. (#40)
- A lock renewal is waited for, and a failed one retried, until three quarters of the lease have passed since the last renewal was sent; before, a renewal held up past its quarter-lease period (a slow database answer, or a long key change batch holding the process) stopped the run with "renewing them timed out" while most of the lease was left. A renewal that comes after the whole lease (the process was stopped, or the machine slept) says the lease expired. (#40)
- An apply or destroy is refused at any address it writes (moves, refreshed and imported rows, and deposed objects included) where another run's unfinished operation (update, delete, replace-destroy as well as create) belongs to a run that may still be going: still marked running, or crashed because its locks expired (`lease_expired`, its process may only be asleep). The refusal names the run, says whether it still renews a lock, and names `oxid state unlock --run` (once its process is gone) and `oxid state pending clear`. Rows of other crashed runs are handled as before. A run whose own row was marked `lease_expired` while its machine slept is released (`unlocked`) when it ends, and a dead process's on the same host by the next command. `oxid state unlock --run` of a run this login may not release says so and fails. (#41)
- A second interrupt (as a CI cancel sends: SIGINT, then SIGTERM) still records the run as finished with error code `interrupted`, so it is not left `running` with no lock, blocking its addresses. After it, and once the state database is known unreachable, the lock release and the run's record wait at most 2 seconds each, and a third interrupt exits at once. (#159)
- Ctrl-C, SIGTERM and SIGHUP stop a command waiting for a state lock (`-lock-timeout`) at once with exit 130, taking no lock and leaving no run row; an interrupt that comes while the locks are taken stops the run before it starts. (#88)
- SIGHUP (a closed terminal or SSH session) is handled as SIGTERM: the run stops gracefully, saves what providers report, records the run and releases its locks, also when the terminal is gone and writes to it fail. Started with SIGHUP ignored (`nohup`), oxid leaves it ignored. (#89)
- Ctrl-C at the apply prompt exits 130, closing each open ephemeral resource once, also when stdin is closed at the same moment (a cancelled CI job); the same holds for the other confirmation prompts. (#76)
- An interrupted run no longer says its state locks were released when releasing them failed; it prints the unlock command instead. (#156)
- A closed stderr no longer turns an interrupt or a run's error output into a crash: once a run has started (or after SIGHUP), output that cannot be written (a closed pipe, a hung-up terminal) is dropped, for stdout and stderr. (#157)
- A run stopped by Ctrl-C, SIGTERM or SIGHUP is recorded with error code `interrupted` instead of `apply_failed`. (#159)
- A plan file applied against another state with a workspace of the same name says it is a plan of another state, with both workspace ids, instead of naming the same workspace twice. (#116)
- The lock wait no longer retries in a hot loop after reaping a dead holder released nothing (a login that may not release those locks): it backs off and honours `-lock-timeout`, and says once that the run's own login or an administrator must unlock it, instead of "released its 0 state lock(s)" at every retry. (#121)
- A `local-exec` command's process group is killed when oxid is killed (`kill -9`), by the watchdog providers already have, and when the run's task ends early or panics; the command is started like a provider, one start at a time. (part of #177)
- When PostgreSQL becomes unreachable mid-run, the remaining state writes fail at once instead of each waiting for the pool, `OXID_PG_ACQUIRE_TIMEOUT_SECS` (1 to 600, default 30) sets how long the pool waits for a connection, and the errored-objects file is written as soon as a write fails, so it exists even after a second Ctrl-C. (#90)
- State writes, the run's final record and the lock release are bounded on the client side, so a database that stops answering without closing the connection cannot hang the end of a run; their deadlines follow `OXID_PG_ACQUIRE_TIMEOUT_SECS` (a state write's is at least 5.5 minutes). (part of #91)
- When the errored-objects file cannot be written to the working directory, it goes to an owner-only file with an unguessable name in the temp directory and the error names it; unsaved state is never printed to stderr in plain text. The file is replaced whole (written beside it, then renamed), so a process stopped while rewriting it leaves the old or the new one. (#176)
- Releases are created as drafts and published only after a verify job has checked every asset: its checksum, its keyless signature against release.yml at the tag, its provenance and SBOM attestations, and that the Linux binaries report the tag's version. A failed signing job leaves a draft and the Homebrew tap unchanged, and signature uploads no longer overwrite existing assets. (#43)
- install.sh, install.ps1, the GitHub Action and the Atlantis image now verify the release's keyless signature (made by release.yml at that tag) as well as its checksum; the Action fails closed from 0.10.0, install.sh and install.ps1 verify with gh or cosign when present, and `OXID_REQUIRE_SIGNATURE=1` makes a missing verifier fatal. (#44)
- Tests that need the released 0.10.0, 0.11.0 and 0.11.1 binaries run in CI: each release's database opens, migrates and plans no changes with the new build, and a new downgrade test checks that the previous release refuses a newer schema and changes nothing, or plans no changes when the schema is the same. (#46)
- PostgreSQL: `oxid state grant-writer ROLE -plan-only -workspace NAME` makes a plan login that can run `oxid init` and `oxid plan -out` (run rows only) while the database refuses its apply, import, `state rm` and locks; `grant-writer` now requires `-workspace` (`-workspace '*'` for every workspace), and the pull request plan example uses a plan-only login and warns that it reads every secret of unencrypted workspaces. (#54)
- Release builds use the compiler pinned in rust-toolchain.toml (1.101.0, also in mise.toml and as `rust-version`), protoc 25.1 and rustup-init checked by SHA-256 on every platform, a Rocky Linux 8 image pinned by digest, no restored cargo cache, and a time limit on every job. (#67)
- CI pins every action to a full commit SHA, runs every cargo command with `--locked`, and has a time limit on every job. (#68)
- Dependabot opens weekly grouped updates for GitHub Actions, Cargo and the Atlantis image. (#69)
- Advisory ignores moved to deny.toml, each with a reason, a review date and the release that removes it; the four stale ones are gone, and CI runs cargo-deny for advisories, licenses, crate sources and bans, failing on an unused ignore or one without a reason. (#70)
- rusqlite 0.41 bundles SQLite 3.54.1, which fixes RUSTSEC-2026-0459; sqlx's unused SQLite driver is replaced by an empty local crate so the two can be built together. (#71)
- OpenTelemetry export no longer hangs at exit on a busy machine: the exporter's HTTP client could stall on first use, dropping the run's spans with a timeout warning. (#73)
- The Ctrl-C and OpenTelemetry tests wait on what they can observe instead of fixed delays or retries, the Linux test job has time limits and reports every failing test, a weekly job runs the known flaky tests 50 times on Linux and Windows, and they are listed in tests/FLAKY.md. (#73)
- SECURITY.md lists 0.11.x as supported, describes encryption at rest, how releases are signed and what is in scope for the installers and CI integrations, and gives a target time to acknowledge a report. (#74)
- The Atlantis example now says plainly that plan runs code from the pull request with the server's credentials; repos.yaml lists explicit repositories, runs `init -lockfile=readonly` and requires `approved` and `mergeable` before apply, and the Atlantis image is pinned by digest. (#75)
- Tests that need OpenTofu, Docker, git or ssh-keygen fail under CI instead of passing when the tool is missing; Linux containers may be missing off Linux. (#77)
- More tests run on Windows: that no oxid secret reaches a provider's environment or a `local-exec` command's, the ephemeral canaries, ephemeral sinks, import and check blocks, `-refresh-only`, `-replace` and `-exclude`. tests/WINDOWS.md lists the tests that stay Unix-only and why. (part of #85)
- CI runs the PostgreSQL tests on PostgreSQL 14 and 17 as well as 16. (#78)
- A release waits for a green CI run of the tagged commit (or of a commit with the same tree) with every required job, and fails before any build without one. (#79)
- CI runs the test suite on macOS and the state, locking and safety tests on Linux arm64, and every release archive is smoke-tested (init, apply, a no-change plan, state export) on its own platform, the musl builds in Alpine, before the release is created. (#80)
- CI replays the Atlantis workflow and runs the GitHub Action against the latest release. (#138)
- scripts/check-release-versions.sh fails a release whose tag does not match Cargo.toml, or whose examples, Atlantis image, verification docs or SECURITY.md name another version; the release notes link the verification docs and add `brew trust ops0-ai/tap`. Example workflows, the Atlantis Dockerfile and its README name 0.11.2. (#139)
- Generated release notes compare a stable release with the previous stable tag, not a release candidate. (#140)
- The GitHub Action's `plan-sha256` now hashes the full plan (`show -json`, keys sorted, without the timestamp), so a change to a sensitive value alone between review and apply is detected. (#141)
- Release archives are reproducible: build paths are mapped out of the binaries, and tarballs are written sorted, with the tag commit's time and owner 0; docs/verifying-a-release.md shows how to rebuild one and compare. (#142)
- install.sh and install.ps1 find the latest release through the github.com redirect instead of the rate-limited API (the API is used only with GITHUB_TOKEN), retry downloads, and print the download size. (#143)
- The provider download timeout tests run in about 10 s instead of about 160 s, through a debug-only `OXID_TEST_HTTP_TIMEOUT_SCALE`; one ignored test keeps the real timeouts and runs weekly. (#144)
- A state file or errored-objects file whose field has an unexpected type is refused by line and column only: the parse error no longer quotes the value, which could be a secret, on the terminal, in `--json` output or in `runs.error_message`. (#53)
- Secrets are masked at every output sink: every log writer (the terminal at any level, `TF_LOG_PATH`, `--log-file`) masks each line with the run's secrets, so provider output at DEBUG is masked too; so are a failed resource's message, `-json` error diagnostics and the final error. (#97)
- Providers, provisioners, the external key command and the Azure CLI no longer receive the state backends' own credentials (`PG_CONN_STR`, `TF_HTTP_PASSWORD`, `TF_HTTP_USERNAME`, `ARM_ACCESS_KEY`, `ARM_SAS_TOKEN`, `GOOGLE_BACKEND_CREDENTIALS`), nor `BAO_TOKEN` when an `openbao` key provider is configured. The Azure CLI also gets the filtered environment the other children get. Cloud credentials and `TF_TOKEN_*` stay: providers read them. (#100)
- A keyword-form connection string (`host=... password=...`) in `OXID_DATABASE_URL` is never printed, in the backend banner or in errors. (#114)
- `yamldecode` refuses a document that expands to more than 1000000 values through its aliases, instead of running out of memory. (#106)
- A chain of up to 4096 locals, each reading the next, plans: deep chains continue on a fresh stack. A longer one is an error, not a stack overflow that aborts the process. (#107)
- Size caps on what oxid reads whole: registry and mirror JSON (16 MiB), credential, KMS and OpenBao answers (1 MiB), provider archives and state from the s3, gcs, azurerm, http and remote backends (2 GiB, refused at once by Content-Length). The external key command and the Azure CLI may write 1 MiB, provider output lines are read 64 KiB at a time, `base64gunzip` makes at most 256 MiB, and `file` and its kin refuse a device or a FIFO. (#109)
- Provider RPC deadlines: PlanResourceChange, ReadResource, UpgradeResourceState, MoveResourceState and ConfigureProvider no longer fail after 30 seconds, and ReadDataSource, ImportResourceState and ValidateResourceConfig no longer wait forever. All wait up to 20 minutes, or `OXID_PROVIDER_RPC_TIMEOUT` (`90s`, `1h`); past it the provider is sent Stop and the error names the RPC, what it was for and how long oxid waited. The handshake allows 60 seconds, as go-plugin. No lock of the provider pool is held while a provider answers, so one that hangs blocks no other provider. (#51)
- A provider that writes to stdout after its handshake, or bytes that are not UTF-8 to stderr, keeps running: stdout is drained to the debug log, and stderr is read past such bytes. (#164)
- Providers are reached over go-plugin's mutual TLS on every platform, not only Windows; a provider that offers no TLS is refused. (#98)
- Provider archives: an entry must be one plain file name (letters, digits, `.`, `_`, `+`, `-`; no drive, stream or device name), duplicates are compared ignoring case, an archive may hold at most 1000 entries and unpack to at most 4 GiB, and a mirror or local zip is checked against the lock file before anything is unpacked. (#99)
- Provider signatures: every spelling of registry.terraform.io (a trailing dot, `:443`, any case) pins HashiCorp's key for `hashicorp/*`; a registry key's subkey must be flagged for signing, unexpired and unrevoked; provider downloads must be https; `OXID_INSECURE_SKIP_PROVIDER_SIGNATURE` is refused in CI and in agent mode. (#111)
- `--log-file` and `TF_LOG_PATH` refuse a symbolic link to a file and a file of another user, and write nothing to it. The user's own existing log file that others may read is made 0600 first, with a note. Devices and FIFOs (`/dev/stderr`, `/dev/null`, a pipe) are used as before. (#171)
- Passphrases and unwrapped data keys are wiped from memory when dropped, `aes-gcm` wipes its key, and the Debug form of an encryption configuration names its arguments without their values. (#170)
- Release builds check integer overflow. (#181)
- The Azure CLI credential call fails after 60 seconds with a message naming it, and the AWS KMS client has connect, attempt and operation timeouts. (#161)
- An `import` block whose `id` is an ephemeral value is refused ("The import ID cannot be ephemeral"), and an object `import resource` or an `import` block reads that holds an ephemeral input of the run is refused before anything is written. (#87)
- Registry discovery, provider and module version listings and downloads, and network mirror documents are retried, 3 attempts in all, after a connection error, a timeout, a 5xx answer or a 429 (after its `Retry-After`, at most 30 seconds), with backoff. A checksum or signature mismatch is never retried. The unused retry helper is gone. (#94)
- PostgreSQL: `oxid state setup-query-role` gives the query role's login role-level limits a plain SQL client gets too: `statement_timeout` and `idle_in_transaction_session_timeout` of `OXID_QUERY_TIMEOUT` (30s), `default_transaction_read_only`, at most 10 connections, and `temp_file_limit = 1GB` when the login may set it. `oxid query` runs with only `OXID_QUERY_DATABASE_URL` set (no `OXID_DATABASE_URL`), and refuses a login that owns oxid's tables. (#103)
- Agent mode refuses, from one policy table, with `approval_required`: `-adopt-lineage`, `-allow-empty-state`, `-allow-shared-objects`, `oxid sync`, `oxid import tfstate`, `oxid workspace delete -force`, `oxid state rm`, `mv`, `unlock -run`, `pending clear`, `export`, `recover`, `replace-provider`, `setup-roles`, `setup-query-role`, `grant-writer` and `revoke-writer`, a `dev_overrides` entry of the CLI configuration, and installing a provider the lock file does not name from a local directory. `OXID_AGENT_DETECT=0` with an agent runtime detected is recorded on the run (`agent_mode` in `provenance_json`). Agent mode is still not a security boundary. (#104)
- `fuzz/` holds cargo-fuzz targets for the parsers that read untrusted input: `.tf` and `.tf.json` files, expression and locals evaluation, every built-in function, cty msgpack and JSON values and type constraints, state files and OpenTofu's encrypted envelope, saved plan files, the lock file, the CLI configuration and `encryption` blocks. CI runs each for 60 seconds on a nightly pinned by date; the main build does not use nightly. (#108)
- The provider gRPC connection fails after 60 seconds when the provider never accepts it. The RPC deadlines and the pool lock were fixed by #51. (#110)
- Windows: `oxid state export -out` gives its file the owner-only ACL, as oxid's other private files have (tempfile's mode does not apply there). (#112)
- `remote-exec` makes its uploaded script `0700` (OpenTofu uses `0777`), so another user on the server cannot rewrite it before it runs, and an SSH connection with neither `host_key` nor `bastion_host_key` prints a warning naming the host, once. (#115)
- An install removes the staging directories (`.oxid-tmp*`) older than an hour that a killed install left beside the provider cache or in `.terraform/modules`. (#160)
- A traversal of more than 1024 steps (`local.a.b.b...`, `x[0][0]...`) is refused when the configuration is parsed, by `validate` too, instead of planning in quadratic time. (#163)
- The cached provider schema is used only when its file and directory belong to this user and no other user may write them; otherwise the provider is asked again. (#165)
- A package of a shared plugin cache (`plugin_cache_dir`, `TF_PLUGIN_CACHE_DIR`) runs from a hard link (or a copy) in the working directory's `providers-meta`, hashed again through it, so it cannot be swapped between its check and its start; a cache directory another user owns or may write is reported. (#166)
- Module sources: an ssh user name starting with `-` or holding `%` is refused; module git runs with `core.fsmonitor=false`; netrc's `default` login goes only to the host the configuration names (not to one a registry's answer names); git older than 2.45.1 is warned about; and the loader counts module calls against the 10000 call cap, so a diamond of local module calls is refused in `plan` and `validate`. (#167)
- Key providers and recovery: an `openbao` standby's redirect is followed only over https, or to the same host in the configured scheme (the token is not sent elsewhere); in mode `full`, a plain history value or pending operation is refused (`encryption_value_invalid`); PBKDF2 metadata of OpenTofu-encrypted state may ask for at most 10,000,000 iterations; `oxid state recover` writes only into the selected workspace. docs/encryption.md says that sealed values are bound to their slot, not to a row version. (#168)
- Behaviour change: the `pg` state reader verifies a server's certificate and host name (`verify-full`) when it is not on this machine and neither `conn_str` nor `PGSSLMODE` sets `sslmode`; a local server keeps `require`. The certificate must chain to the Mozilla roots, which do not hold the Amazon RDS or Cloud SQL CAs: for those and self-signed servers add `sslrootcert=<CA bundle file>` to `conn_str`, or `sslmode=require` to read as 0.11.1 did; the connect error says so. The `http` reader warns when it would send a password over `http://` to another machine. (#169)
- Selecting a workspace writes `.workspace` whole and owner-only; the copy kept before the 0.11 upgrade is created new (a symlink at its path is not followed); the unused `FileLock` is gone. Plan and errored files were already replaced whole (#176). (#172)
- PostgreSQL hardening: migrations run with `search_path` pinned to oxid's schema, `pg_catalog` and `pg_temp`; owner and writers role names read from `enforcement` must be ones `setup-roles` makes; the query role is granted EXECUTE on its views' redaction function; `oxid query` refuses a query role that can read `encryption_keys`; a scoped writer's row must carry its address's key; history, output and lock ids come from `gen_random_uuid()`. The write functions are version 3 of the bundle (no migration number). (#173)
- Behaviour change: `oxid query` on SQLite stops at `OXID_QUERY_TIMEOUT` (30s) with a message; a bare number there is seconds on both backends (`30`; PostgreSQL alone read it as milliseconds before, and a bare value of 1000 or more now warns, naming the `ms` form), and `2min` or `500ms` keep their unit; a query result of more than 1000000 rows or 512 MiB fails on both backends naming LIMIT (PostgreSQL rows are read one at a time), and a `local-exec` command's output is read in 64 KiB pieces and only its last 64 KiB kept for the error. (#175)
- The `.gitignore` hint of `oxid init` runs git as the stale-write guard does (`core.fsmonitor=false`, no hooks, no `GIT_DIR` overrides), so the repository's configuration runs no command. (#178)
- Module archive entries with `:`, a trailing dot or space, or a Windows device name (`NUL.tf`, `COM1`) are refused on every platform; workspace names `.` and `..` are refused, and a new workspace name may not hold `:` (an existing one stays usable); the `local` backend reader refuses those names. (#179)
- Tests: module confinement with a directory link on Windows, and the plain-state check of `sync` and of a `terraform_remote_state` source target. (#180)
- Tests: a model-based test of the state backends: seeded random runs take, renew and lose locks, journal, commit, store outputs, import, sync, move and re-encrypt, checking after every step that the serial never goes back, a row version never names two rows, nothing is written after its lease is gone, stored outputs match their rows and the journal belongs to live or crashed runs; failing seeds are kept in `tests/fixtures/state_model/seeds.txt`, and `OXID_TEST_STATE_MODEL_CASES` and `OXID_TEST_STATE_MODEL_STEPS` lengthen a run. (#47)
- Tests: the same sequences run on SQLite and PostgreSQL in lockstep, their normalized tables compared after every step. (#81)
- Tests: runners 10 minutes ahead and behind on PostgreSQL get run, history and lock times from the database clock, and SQLite lock expiry is UTC in every time zone. (#83)
- Tests: sequences of imports, syncs, take-overs, exports and concurrent `init` runs on SQLite and PostgreSQL. (#84)
- SQLite: only a running run can be completed, as on PostgreSQL: a crashed run stays crashed (one whose locks expired while its machine slept is released as `unlocked` when it ends). (#120)
- SQLite: an import's history rows name the import's run, as on PostgreSQL. (#81)
- SQLite: a sync and a move also end the update and delete journal rows that crashed runs (known to be gone) left at the addresses they write, as a commit does; on PostgreSQL a move now does too, whether or not its row is encrypted. (#118)
- PostgreSQL: a resource row's write time is the database's clock for every login, so a runner whose clock is ahead no longer makes the stale-config guard refuse later commits as `newer_writer`. (#83)
- SQLite: two first `oxid init` runs at once no longer fail with `database is locked` or a UNIQUE constraint error: opening a new database waits for the other process, and creating a workspace that another init created meanwhile uses that one, as on PostgreSQL. (#84)
- Of two first `oxid init` runs of one workspace at once, the second is no longer refused as if its own workspace held the state: it imports into the workspace the other created (skipping what is already there), or is refused because the other holds the lock. Of two first inits of different workspaces adopting one state, the second is refused naming the workspace that imported it (as having its lineage), also when that import lands between its checks; the checks are made again under the workspace lock before importing. (#84)
- The stale-config guard checks every forget of a stored resource as a removal, whatever the reason (a `removed` block, `lifecycle { destroy = false }` in the configuration as well as only in state), so a stale branch with a lower `count` no longer forgets another branch's instance unchecked; a create over a stored row whose object is gone is checked as an update. Each planned action is classified by name, so a new one cannot skip the guard. (#82)
- When the configuration is inside a git repository but git fails (git missing, a timeout, `dubious ownership` in a CI container), every plan and apply warns and names git's error instead of acting as if there were no repository, and changes over resources with no recorded commit are warned there too. A refusal there names git's error and gives the reason `git_failed` (`unknown_commit` stays for a configuration outside git). (#58)
- A file marked `skip-worktree` or `assume-unchanged` with local edits counts as uncommitted, and a checkout (or edit) between loading the configuration and reading its commit fails the command instead of recording one commit for another's files. (#60)
- When the run that last wrote a resource was deleted from `runs`, the guard says so, and only commits made after the resource's last write count as containing its writer (before, any commit with the writer's tree could). The retention recipe in docs/state-and-safety.md keeps the runs the guard reads. Storing the last changer's commit on the row itself needs a schema change and is not in this release. (#127)
- docs/concurrency.md's table says that only a shallow clone warns for an update over a missing writer (a partial clone refuses, as since 0.11.1), and the README lists Windows. (#136)
- `apply tfplan` with a plain (unencrypted) plan file checks the stale-config guard and the workspace pin against the checkout's own revision, not the one the file claims (its hash can be recomputed by whoever edits it); an encrypted plan file is still applied with its own revision. (#116)
- A saved plan records its providers' cloud identities (for `aws`, `google` and `azurerm`: account, project or subscription, tenant and region, and the principal and profile when no account is known, from the configuration or the environment; static access keys alone are not identified), and its apply is refused (`saved_plan_mismatch`, naming the provider) when a provider is configured for another one, before anything is changed. A provider started only to delete resources whose configuration is gone is not compared. (#61)
- The stale-config guard's verdict runs on any commit history (`revision::History`), and a property test checks it on 10,000 generated histories (merges, squashes, rebases, reverts, same-second commits, unfetched branches; full, depth-1 and partial clones, low history limits) and checks parity with git on real repositories. Whether a writer returned to an older tree is now read over all of its ancestors when a match needs it (before, only the newest 2000); when git cannot finish that walk, the answer is unknown (`history_too_long`). (#50)
- `OXID_STALE_GUARD=strict` refuses an update over a writer a shallow or partial clone cannot check, instead of warning (also for a writer more than 2000 commits back); the default is unchanged. (#59)
- `oxid sync` removes the root outputs and deposed objects the state it syncs no longer has, in the transaction that writes its rows: an output removed from the source (a password) no longer stays in the mirror, and a deposed object the source destroyed is no longer planned for deletion or exported. (#62)
- Two imports of one state into two workspaces at once no longer both succeed: the lineage is checked again inside the import's (or sync's) transaction, on PostgreSQL under a lock on the lineage, and the second is refused (`state_mismatch`). (#63)
- Every state write is fenced by its run's lock, for every login: moves, the `lifecycle.destroy` save after a move, provider re-records, upgraded-state saves, cleared hotfix marks, the pin and the lineage too, so once a run's lease is gone nothing more it sends is written. `oxid workspace pin` and `unpin` take the workspace lock. On PostgreSQL this is write function bundle 3 (no migration number; 0.11.0 and 0.11.1 runners keep working). (#65)
- Clearing an address's journal rows (`oxid state pending clear`, `oxid import resource`, `oxid state recover`) keeps the deposed and replace-destroy objects journaled there, which still exist and no row tracks; `oxid state pending clear -all` forgets them too, and the command says what it kept. (#117)
- A run that commits an address also ends the update and delete journal rows that crashed runs (known to be gone) left there, so plans stop reporting a pending update for an address a later apply reconciled. (#118)
- SQLite calls run on a blocking thread, one at a time: a stalled file system no longer blocks the async runtime, so the lock heartbeat still times out and the run stops, and a call that panicked no longer makes every later call panic. SQLite state belongs on a local disk. (#123)
- Forgets, refresh-only writes and `import` block writes made before the walk go through the run's state writer: one that fails is the run's state write failure (`state_write_failed`), with its object in `.oxid/errored-<run>.json` for `oxid state recover`. (#124)
- An apply with no resource changes advances the pin only once its outputs are stored, and an apply whose outputs or pin advance fail is recorded as failed. (#125)
- A replacement applies the create plan it checked against the approved plan, instead of planning the create again (a provider may answer a second plan otherwise). (#126)
- The selected workspace is read once per command, so a `workspace select` in another terminal meanwhile cannot apply one workspace's configuration to another workspace's state. (#128)
- Re-importing a state on SQLite updates the sensitive flag of an existing output, as PostgreSQL does. (#129)
- Behaviour change: `oxid import tfstate` into a workspace imported before is refused (`mirror_workspace`) once oxid has written to it since (an apply, a destroy, a `state` edit): an import only adds rows, so objects oxid destroyed would be tracked again and the outputs reverted. `-force` imports anyway and is refused in agent mode; `oxid sync` keeps a workspace that mirrors Terraform state current. (#130)
- The copy SQLite takes before the first 0.11 migration (`<file>.pre-0.11`) is written under a name of its own and linked into place only while none is there, so two processes upgrading one file at once leave one complete copy, never none. (#131)
- Importing or syncing a state whose objects carry resource identity says that it is not kept: oxid does not store it yet, so `oxid state export` writes those objects without it. (#137)
- The unused file lock and batch executor are removed. (#135)
- A targeted destroy also locks every configured instance that depends on its targets, also one not in state yet: an apply creating one from a target makes the destroy wait or be refused, instead of state recording an object that depends on a destroyed one. (part of #64)
- PostgreSQL 13 is the minimum from this release (the write functions use the built-in `gen_random_uuid()`); 0.11.1 and older also ran on PostgreSQL 12. On an older server oxid refuses when it connects, before it reads, creates, migrates or installs anything, so a database 0.11.1 uses on PostgreSQL 12 is left as it is and 0.11.1 keeps working on it (before, any command installed the new write functions there, and every later write failed, of 0.11.1 too).
- A run that failed after it committed rows (a partly failed `destroy -target`) counts as oxid writing the workspace, as a succeeded one: a later `import tfstate` is refused without `-force` and `sync` is refused. The check that refuses the import runs under the workspace lock, and an import journals its deposed objects in its own transaction.
- On SQLite, each batch of `oxid state encryption enable`, `rekey` and `disable` is fenced by the workspace lock, as on PostgreSQL: a lease lost between batches writes nothing more.
- The next upgrade removes temporary database copies (`<db>.pre-0.11.<id>.tmp`) an hour old that a killed upgrade left.
- A plan no longer marks `terraform_data`'s `triggers_replace` with `# forces replacement`, and a forced value becoming unknown is marked on both sides of the arrow (`time_static.rfc3339`), as OpenTofu 1.11.5 prints them. The JSON plan's `replace_paths` is unchanged. (#145)
- `oxid query` masks only the marked part of an attribute (`input["pw"]`, not all of `input`) and the values that copy it, on SQLite and PostgreSQL, as `state show` does; an attribute where a copied map's key shows is masked whole. History rows written before 0.5.0 are still masked by whole attribute. On PostgreSQL a writer updates the query views (also ones a 0.11.1 `setup-query-role` made again), and 0.11.1 runners keep querying them. (#146)
- A number or boolean secret is also found as text inside a string (`"port-${nonsensitive(var.n)}"`), and a number whose text shows a string secret is masked too; numbers match by value however written (`48213`, `48213.0`, `4.8213e4`). As for a string secret, a text of 4 characters or more is found inside a longer string, a shorter one only as the whole value. In `oxid query` and in stored history, on SQLite and PostgreSQL. (#146)
- `oxid query` shows dynamic values (`terraform_data`'s `input`, `output` and `triggers_replace`) as plain JSON, without oxid's internal type wrapper, so JSON functions over `attributes_json` give what `show -json` shows. (#147)
- `oxid init` lists and counts a provider once when the state records it under the other default registry host (state another engine applied). (#148)
- A configuration that names a provider's registry host moves rows imported from the other default host to it at the next apply, so `init` installs one provider and `state export` names one host; `init` then drops the other host's `.terraform.lock.hcl` entry, as `tofu init` drops entries nothing uses. (#153)
- A Cloud KMS key that refuses the data key is answered with the `gcloud kms keys versions restore` and `enable` hint, not the AWS one. (#149)
- `oxid state export` with a configuration that does not load says so first, naming the file and line, and that the export uses the stored sensitive marks only. (#150)
- `oxid query` shows no copy of a secret in a history row written before 0.11.1 whose resource is gone: such a row of a run before 0.11.1 (or of no run) shows only its `id`, on SQLite and PostgreSQL. (#151)
- `host_key` is read as OpenTofu reads it: a key type and a base64 key (the type word is not checked; what follows the key is ignored). A key mismatch names the host and the presented and pinned keys by type and SHA256 fingerprint. (#152)
- Behaviour change (deprecation): a `host_key` that is a bare base64 key, with no key type, still works in 0.11 but warns, and is refused from 0.12 as OpenTofu refuses it. Write it as `<key type> <base64 key>`, as a `.pub` file holds it. (#152)
- A `dynamic` block that would generate `provisioner`, `connection` or `lifecycle` in an override file is refused naming the override file and the `dynamic` block's line, not the file it merges into. (#154)
- Writing to a mirror workspace points to `oxid sync` (or `oxid sync <file>`) when oxid read the mirrored state itself; only a mirror synced from standard input gets the `tofu state pull | oxid sync -` hint. (#155)
- OpenTelemetry spans dropped because the export queue was full are counted in one warning at exit, naming the queue size in effect, and `docs/commands.md` names `OTEL_BSP_MAX_QUEUE_SIZE` as the limit. (#158)
- `oxid state encryption rekey -drop-unreadable` drops each value no key opens (listing its row) and finishes; without it, a rekey stopped by such a value says so and keeps the old key. A command refused after an interrupted `enable` in mode full says to run `enable` again. (#132)
- The run's first record is bounded on the client side, as its final record is; `docs/postgresql.md` says which settings a transaction pooler loses and to set them on the role. (part of #91)
- The external key command and the YAML runner's `terraform_binary` are started as `local-exec` is: in their own process group (a Job Object on Windows), killed whole when their run is dropped or times out and, on Unix, when oxid is killed; the YAML runner's command gets no stdin. (part of #177)
- `docs/state-and-safety.md` has a backup, restore and recovery runbook and a "Limits and sizing" section. (#96, #162)
- SQLite lock renewals run on a connection of their own, so a long call on the shared one (a slow re-encryption batch, VACUUM, a busy wait) no longer delays the renewal until the lease lapses. (follow-up to #123)
- A shared-cache provider runs from one private copy per package hash, reused by later and concurrent runs (a new executable on every start could be stopped by macOS' first-run check on a busy host), and on macOS a provider killed before its handshake is started once more. (#166)

## v0.11.1 (2026-12-24)

- **State import from the `azurerm` backend.** `oxid init`, `oxid sync`, `oxid import tfstate` without a path and `terraform_remote_state` read Azure Blob state as OpenTofu lays it out (`key` for `default`, `<key>env:<workspace>` for the others; other workspaces are listed after an import). Authentication follows OpenTofu's order: `access_key`, `sas_token`, then an Azure AD credential (client secret, OIDC, managed identity, AKS workload identity, the Azure CLI), used for the blob with `use_azuread_auth` or to list the account key through Resource Manager. `environment` and `metadata_host` select the cloud, and the `ARM_*` variables are read. Reads take no blob lease and leave one in place. A client certificate is refused by name. Tested against the Azurite emulator, not live Azure.
- State that OpenTofu encrypted with the `aws_kms`, `gcp_kms`, `openbao` or `external` key
  provider is decrypted on import (`init`, `sync`, `import tfstate`) and by
  `terraform_remote_state`, and `oxid state export` writes it encrypted the same way, so `tofu`
  reads it. `tofu state pull | oxid import tfstate -` is no longer needed for them.
- `openbao` and `external` key providers also encrypt oxid's own state.
- A key provider or setting oxid does not support is refused by name, naming
  `tofu state pull | oxid import tfstate -`.
- An `aws_kms` alias and the key's ARN count as the same key: a workspace encrypted with one
  opens with the other, and a rotation between them is refused as no change. When KMS cannot
  describe one of them, a rotation is refused ("cannot tell whether ... are the same key") and
  a key mismatch says why.
- Behaviour change: `oxid init` of a new workspace refuses a key setup oxid cannot honour (an
  unknown key provider or argument, a missing required one) before it imports, creates or
  downloads anything; before, it warned, installed providers, and the first state write was
  refused. A workspace that already holds plain state keeps the warning and stays plain, and
  `validate` does not check the key setup.
- Behaviour change: `enforced = true` with an `unencrypted` method (a fallback too) is refused
  for import and export, as OpenTofu refuses it.
- The `openbao` key provider reads `BAO_CACERT`, `BAO_SKIP_VERIFY` and `BAO_NAMESPACE`, and
  follows a standby node's redirect, as OpenTofu's client does; `BAO_CAPATH`,
  `BAO_CLIENT_CERT`, `BAO_CLIENT_KEY` and `BAO_TLS_SERVER_NAME` are refused by name.
- The `external` key provider's command gets the environment providers get (no `OXID_STATE_*`,
  `TF_ENCRYPTION` or key variables), and an invalid JSON answer is reported by position only.
- `impersonate_service_account_delegates` of oxid's own `gcp_kms` key is used (it was accepted
  and ignored).
- `GOOGLE_CREDENTIALS`, `GOOGLE_IMPERSONATE_SERVICE_ACCOUNT` and
  `GOOGLE_BACKEND_IMPERSONATE_SERVICE_ACCOUNT` are read for a `gcp_kms` key provider of
  OpenTofu-encrypted state as OpenTofu reads them, and `GOOGLE_OAUTH_ACCESS_TOKEN` is the source
  token of an impersonation (also for oxid's own gcp_kms key).
- `oxid state pull` (and `state export`) writes each object's `dependencies` and `oxid show -json`
  its `depends_on`, as OpenTofu 1.11.5 records them: every resource and data source the object
  reaches through references, locals, module inputs and outputs and `depends_on`, by
  configuration address. oxid stores none, so they come from the configuration (none without
  it). `terraform_version` is now the OpenTofu language version oxid follows, 1.11.5 (it was
  "1.0.0"; Terraform 1.5 reads it). oxid still does not save the data sources its own runs
  read (only those imported from Terraform state are in it), so they are not in `show -json` or
  the export.
- `oxid state list` lists in OpenTofu's order: the root first, shorter module paths before
  longer, data sources before managed resources.
- `oxid refresh --json` lists every object the refresh read and kept in `refreshed` (it listed
  only those whose value changed, so nearly always nothing).
- `oxid query --schema` lists the same tables on SQLite and PostgreSQL: SQLite's unused legacy
  `modules` table is no longer listed.
- Plans show `id`, `name` and `tags` inside a changed object value (such as `terraform_data`'s
  `input`) even when they are unchanged, at any depth, as OpenTofu does (they were counted as
  hidden). Inside nested blocks they are still hidden.
- `oxid workspace show` (and `-json`) no longer prints "Using ... backend" on stderr.
- A saved plan is read once: the bytes checked for encryption are the bytes applied.
- The stale-write guard refuses where history cannot show the order (it never accepts more
  than 0.11.0): with the writer's commit here, a commit with its tree made before its run
  refuses; without it, a matching tree in a shallow or partial clone (also one with only a
  promisor remote) proves nothing, and files matched in a full window of the commits that
  touch the configuration count for nothing; each then gets the verdict 0.11.0 gives when
  nothing matches (a full window or a promisor-only clone: refused); git's grafts file is
  ignored. Without the writer's commit in a clone that is not shallow (partial ones included,
  which hold every commit), a change nothing matches is refused (`not_contained`) instead of
  warned for an update as `history_too_long` or `partial_clone`. Atlantis's merge checkout followed by a forge merge
  commit, and merges in the second the writer's run started, are refused once (pass
  `-allow-stale-for`; documented).
- The guard reads the configuration files of many commits with two `git cat-file --batch` calls
  instead of a few calls per commit, and keeps each commit's result for the run.
- A saved plan records what its `-allow-stale-for` let through (each address with the run that
  last wrote it), and its apply lets those through again, only over that same writer (refused in
  agent mode).
- The shallow-clone refusal names both fixes: rebase onto the main line, or fetch the full
  history (`git fetch --unshallow`; in GitHub Actions `fetch-depth: 0`). In an Atlantis step, a
  stale saved plan says to comment `atlantis plan`.
- Atlantis: the shipped workflow deepens a shallow clone before planning, and passes the
  comment's `-allow-stale-for=ADDRESS` flags (and nothing else) to `oxid plan`. The README covers
  Atlantis's repo locking, `.gitignore` lines and `sslmode=disable` for local trials.
- `plan` warns once when a `terraform_remote_state` reads the Terraform state a workspace oxid
  manages was imported from (same backend settings, or a local file with that lineage): that
  state is frozen as of the import.
- `oxid state encryption status` says on PostgreSQL when 0.10's `OXID_STATE_ENCRYPTION_KEY` is no
  longer needed, also when it is not set where status runs, and names an interrupted `rekey`
  (finished by `rekey` again) instead of advising `enable`.
- Docs: a plan shows the old value of an unmarked copy of a secret, as OpenTofu does
  ([security](docs/security.md)).
- **Ephemeral resources** (`ephemeral "type" "name" {}`), as in OpenTofu 1.11: `count`,
  `for_each`, `enabled`, `depends_on` and conditions; opened during plan and again during apply
  (ValidateEphemeralResourceConfig, OpenEphemeralResource), renewed at the provider's
  `renew_at`, closed when the run ends, also after an error or an interrupt, with OpenTofu's
  "Opening...", "Open complete", "Closing..." and "Close complete" lines. Their results are
  ephemeral: never in state, plan files or logs, and refused with OpenTofu's error where it
  refuses them. A root provider configuration may read one (opened before that provider is
  configured, closed when the providers stop). They were refused when a plan expanded one to
  instances.
- Provider `for_each` (OpenTofu 1.9): one provider instance per key, selected with
  `provider = aws.r[each.key]` and passed to modules in `providers`, with the instance's
  provider on each state instance as OpenTofu writes it (imported and exported), OpenTofu's
  static `for_each` rules, its "Provider instance not present" refusal and its warnings when a
  resource or module call shares the provider's `for_each`. A child module's own `provider`
  block with `for_each` is still refused.
- `remote-exec` and `file` provisioners now run over SSH instead of being refused, with the
  `connection` block (the resource's, the provisioner's arguments taking precedence): password,
  private key, certificate (RSA included) and SSH agent logins, a bastion host, `host_key` and
  `bastion_host_key` pinning (a bastion without `bastion_host_key` is checked against
  `host_key`, as in OpenTofu), `timeout` retries, `script_path`, `target_platform`, and SCP
  uploads of files, `content` and directories with OpenTofu's trailing-slash rule. Connection
  passwords and keys are masked as run secrets and never written to state. Invalid provisioner
  and `connection` arguments are refused when the configuration loads, as OpenTofu validates
  them. The SSH agent is not forwarded to the server. WinRM connections stay refused at plan (no
  maintained pure-Rust WinRM client), and `proxy_host` is refused at apply.
  refuses them. One whose configuration is not known yet, or whose dependencies have changes
  pending, is opened at apply only. A root provider configuration may read one (opened before
  that provider is configured, in dependency order, a cycle refused; opened again with the
  provider configured again for the apply; closed when the providers stop or on Ctrl-C). They
  were refused when a plan expanded one to instances.
  block with `for_each` is still refused. When a resource's `provider` changes, apply now
  records the new provider instance on every instance, unchanged ones included (no provider
  call), as OpenTofu does; `state export` refuses a resource whose rows still name two
  provider configurations, a state OpenTofu cannot read.
- **`oxid query` and history no longer show a sensitive value a provider copied into another
  attribute of the same resource** (`terraform_data.output` holding a sensitive `input`: whole,
  inside a list or map, inside a longer string or a JSON document, or a sensitive number or
  boolean). Without an encryption key, 0.10 and 0.11.0 showed it in plain text in
  `resources.attributes_json` and `resource_history`. Only what a mark points to counts: a
  non-secret tag beside a sensitive one stays readable where another attribute repeats it.
  History rows written before 0.11.1 still hold the copy; `oxid query` masks it while the
  resource is in state. Upgrading on PostgreSQL: run `oxid state setup-query-role` once as
  oxid's database user; until then `oxid query` refuses the views an earlier version made
  (and views made by a newer oxid ask for an upgrade).
- **`oxid state setup-query-role` without `OXID_QUERY_ROLE_PASSWORD` keeps the query role's
  login and password**; 0.11.0 turned an existing role back to `NOLOGIN`, which broke
  `OXID_QUERY_DATABASE_URL`.
- **`oxid query` stays quick on resources with many strings and many sensitive values**: each
  row's sensitive values are read once (on SQLite in oxid itself, as history masks them).
- Tests: the OpenTelemetry tests that count what a collector receives re-run an attempt whose
  flush a stalled CI host cut off at its 2 s cap, instead of failing on it.
- **`oxid state export` no longer ends a `sync` mirror.** In 0.11.0 the export's serial bump
  counted as an oxid write: after it, `oxid apply` ran without `-take-over` and the next
  `oxid sync` was refused. `state pending clear` and `state encryption disable` no longer count
  either.
- **`oxid state export` and `oxid apply -take-over` refuse when the Terraform state was written
  after oxid last read it** (`backend_changed`). In 0.11.0
  `oxid state export | tofu state push -` silently replaced a teammate's newer apply, because
  the export's serial is above it. Both now read the state the configuration's backend holds
  (where `tofu state push` writes) and pass only when it has the lineage and the serial oxid
  last imported or synced, or exactly what this export writes. They fail closed, naming both
  serials: a lower serial, a backend that cannot be read, settings given with `-backend-config`
  (oxid does not keep them), backend settings changed since the import, another Terraform
  workspace selected, or no state there while oxid holds one imported from a file or standard
  input are refused too. After an export was pushed and oxid changed the state again, the next
  export needs `-force`. `-force` goes ahead, and is refused in agent mode
  (`approval_required`). `oxid state pull` is the same command.
- **The export's serial is one above the serial the backend holds** (0.11.0: one above oxid's
  own serial, which after oxid applies is above any teammate's next apply). A Terraform apply
  between `oxid state export` and `tofu state push` now makes the push refuse the export, as
  for any older state.
- Docs: where the state goes (`.oxid/oxid.db`, or `OXID_DATABASE_URL` set before the first
  `init`), `init` before `plan` in the preflight, how to stop Terraform writers per backend, that
  an imported workspace is writable at once, checking serials before a rollback push, and keeping
  the `backend` block after the move.
- **Override files are merged.** `override.tf`, `*_override.tf` and their `.tf.json`, `.tofu` and
  `.tofu.json` forms were refused at load; they are now merged into the blocks they override, in
  the root module and in child modules, by OpenTofu 1.11's rules (lexical file order; arguments
  replace arguments, nested blocks replace their whole type, `lifecycle` merged argument by
  argument, `required_providers` entry by entry, `backend` and `cloud` replacing each other), with
  OpenTofu's errors for a missing base block, `depends_on`, and `moved`, `import`, `removed`,
  `check`, condition and validation blocks. An `encryption` block in an override file stays
  refused.
- oxid runs natively on Windows x86_64: releases include `oxid-windows-amd64.zip` (signed and
  attested like the other archives) and `install.ps1`, and CI builds and tests on Windows. See
  [Windows](docs/windows.md).
- On Windows, providers are reached over go-plugin's automatic mutual TLS on their loopback port,
  so other local users cannot call them; a provider that does not offer TLS is refused.
- On Windows, `local-exec` without `interpreter` runs `cmd /C`, as OpenTofu does; providers and
  `local-exec` commands run in Job Objects, so an interrupt kills them with what they started,
  and providers (with what they started) die with oxid however it ends.
- On Windows, state, plan and log files, the SQLite `-wal` and `-shm` files and the working
  directory are created with an owner-only DACL (the owner and SYSTEM). Ctrl-Break stops a run
  as Ctrl-C does; closing the console window stops it at once, as a second Ctrl-C does
  (Windows ends the process seconds later). The locks of a run that was killed are taken over
  when their lease expires (no early takeover on Windows).
- A key change (`state encryption enable`, `rekey`, `rotate`, `disable`) holds the workspace lock
  with a lease it renews, as a run does, instead of one that never expires: a key change killed
  where oxid cannot tell its process is gone (another machine, or Windows) no longer leaves the
  workspace locked until `oxid state unlock`.
- On Windows, the CLI configuration is read from `%APPDATA%\tofu.rc` (or `terraform.rc`) and
  `%APPDATA%\terraform.d`, implicit provider directories include `%APPDATA%\terraform.d\plugins`,
  module downloads read `%USERPROFILE%\_netrc`, Google application default credentials come from
  `%APPDATA%\gcloud`, `pathexpand` falls back to `USERPROFILE`, and
  `abspath`, `basename`, `dirname` and `path.cwd` follow Go's Windows path rules.
- On Windows, a symlink in a module archive is extracted as a copy of the file it names.
- **`oxid import tfstate` refuses a state that moved an object the workspace already tracks.**
  An import only adds rows, so a newer state with `count` added (or a `moved` block) kept
  `aws_instance.x` and added `aws_instance.x[0]` with the same id, and the next plan destroyed
  the object as the orphan at `x`. Now an import into a workspace with rows compares each new
  address's type, provider and id with the rows at other addresses, in the import's
  transaction, and refuses naming each pair; `oxid sync` replaces the rows on a mirror.
- **PostgreSQL: importing into an emptied workspace no longer moves its serial back or resets
  versions to 1.** The serial is the greater of the workspace's and the state's, as on SQLite,
  so a version a saved plan holds is never repeated.
- Security: a module's `//subdir` (also one named by an `X-Terraform-Get` answer) must resolve
  inside the fetched package, and the package is checked before anything is moved. A symlink
  in a fetched repository can no longer make `oxid init` move, and then delete, a directory
  outside `.terraform/modules`.
- Security: state in plain text is refused, as OpenTofu does, where an `encryption` target
  applies (`state` for `init`, `sync` and `import tfstate`; `remote_state_data_sources` for
  `terraform_remote_state`) unless its method chain has an `unencrypted` method, and always
  with `enforced = true`. Before, plain state was read whatever the encryption configuration
  said.
- Security: the release workflow runs with read-only repository access except in the jobs that
  publish and attest, pins its third-party actions to commit SHAs and `cross` to a release,
  builds with `--locked` without a restored `target/` cache, and checks the protoc download
  against a pinned SHA-256.
- **Ephemeral values never fail a state write after a provider call.** An ephemeral resource's
  result is kept out of state by its marks alone, as in OpenTofu, not by scanning for its
  bytes, so a secret it returns that is part of ordinary values (an account id in every ARN)
  no longer makes the apply refuse to save the objects it created. What a provider returns
  after making or changing an object is saved as it is; the scan for root ephemeral variables'
  values runs only before provider calls (plan files, plan JSON, planned objects) and its error
  names the attribute.
  `check`, condition and validation blocks. An `encryption` block in an override file, and an
  override of a variable `type` where either type has `optional()` defaults, stay refused.
- **Every `required_version` is checked.** With several `terraform` blocks, oxid warned only about
  the first constraint; it now checks them all, as OpenTofu does.

## v0.11.0 (2026-12-23)

### Upgrading from 0.10

The steps, in order: [Upgrading from oxid 0.10](docs/migrating.md#upgrading-from-oxid-010).

- **The state schema moves to version 13 when 0.11 first opens a database**, and oxid 0.10 then
  refuses that database ("newer schema"). Upgrade every runner that shares a database (SQLite
  file or PostgreSQL schema) together. Nothing is rewritten: rows from 0.10 simply have no
  recorded revision until they are next written.
- **Plans and applies can now be refused with `stale_config`.** In a git repository, oxid records
  on each resource the commit that last wrote it, and refuses to update, replace or delete a
  resource (or re-create one another branch deleted) when the current commit does not contain
  that writer's configuration. Merge or rebase, or pass `-allow-stale` (recorded in the run).
  CI with a depth-1 clone: in-place updates still apply (with a warning), but deletes and
  replaces of resources written before the previous commit need the full history
  (`actions/checkout` with `fetch-depth: 0`). Outside a git repository nothing changes, unless
  a resource was last written from a git checkout: then changing it from a copy without `.git`
  is refused too.
- **A refused `plan --json` now writes an error document on stdout**
  (`{"format_version": "1", "error": {"code": ...}}`, for `stale_config`, `pin_not_satisfied`
  and `unsupported`), where 0.10 wrote nothing. The exit code is still 1.
- **No container image.** Releases no longer publish `ghcr.io/ops0-ai/oxid`; use the release
  binaries or Homebrew. The 0.10.0 image stays where it is but gets no updates.
- **The first 0.11 command on a 0.10 database says so** on stderr (the migrations applied, and
  that 0.10 can no longer open it), and on SQLite first saves a copy of the file as it was at
  `.oxid/oxid.db.pre-0.11` (owner-only), which 0.10 still opens. Migration 12 (the encryption key
  table and output types) is applied on open too.
- **Providers and provisioners no longer receive oxid's secrets**: every `OXID_STATE_*` variable,
  `TF_ENCRYPTION`, `OXID_DATABASE_URL`, `OXID_QUERY_DATABASE_URL`, `OXID_*PASSWORD*` and the
  `TF_VAR_` of a variable a key provider reads are removed from their environment (`PG*` stays).
  A `local-exec` that runs a nested `oxid` names what it needs in its own `environment`
  (`OXID_DATABASE_URL = var.db_url`).
- **`state { enforced = true }` no longer refuses every write when oxid can encrypt with the
  block's key**: oxid then encrypts its own state and refuses only a write that would be plain
  text. `TF_ENCRYPTION`'s `enforced` counts as the block's.
- **The `encryption` block's key (or `TF_ENCRYPTION`'s) now also encrypts oxid's state**: a
  workspace imported with it is encrypted, and every later command on it needs the same key
  (0.10 used it only to read the imported file).
- **`oxid state export` writes a serial above every earlier one** (it records the serial it
  wrote), and refuses an empty workspace that was never imported or applied
  (`--allow-empty-state`).
- **Schema version 13 on first open, on both backends**, after 11. PostgreSQL gains oxid's write
  functions (every state write now goes through them; nothing is enforced until `oxid state
  setup-roles`), `resource_locks.db_role`, `resource_history.db_user` and
  `resource_history.moved_from`, and the `writer_scopes` and `enforcement` tables; SQLite gains
  the same three columns (always NULL). Applied versions are now a set: a database holding a
  version this oxid does not know is refused, even below its highest.
- **`state mv`, `state recover`, `state pending clear`, `init`'s import and `import tfstate`
  each record a run**, begun before they write, and `state recover`'s rows, history and journal
  carry that run's id (not the failed run's). A failed import is recorded as a refused run.
  An apply that changes only outputs saves them in an `apply` run under the workspace lock; one
  that changes nothing no longer rewrites unchanged outputs. Root outputs, a whole destroy's
  output removal and an advancing pin are written before the run is marked finished.
- **PostgreSQL:** a state lock now fences only writes of the database login that took it (a
  holder's text alone no longer does); a write that names no run is recorded in the login's one
  running run of that process, if any; `CREATE EXTENSION pgcrypto` is attempted only when a
  migration is pending.
- **History of moved resources:** `state mv` and `moved` blocks write one `move` history row
  per move, from the move itself. On PostgreSQL a move no longer rewrites the old address's
  history rows: they stay at the old address, and `oxid history <new address>` follows
  the move back (PostgreSQL still lists them for the old address, SQLite does not).
- **A PostgreSQL login granted `INSERT`, `UPDATE` and `DELETE` on oxid's tables after the first
  0.11 open** also needs `GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA <schema> TO <login>` and
  `GRANT SELECT ON <schema>.enforcement TO <login>`, as the functions are what write (logins that
  held DML when 0.11 first opened the database get both from the migration).

### Encryption at rest

- Once a key is configured (`OXID_STATE_PASSPHRASE`, or OpenTofu's `encryption` block with a
  `pbkdf2`, `aws_kms` or `gcp_kms` key provider), oxid encrypts the secrets in its state client
  side with AES-256-GCM, on SQLite and PostgreSQL: sensitive attributes, any attribute, history
  value or output that holds one of the run's secrets (a sensitive variable copied into
  `terraform_data.output` or a connection string), provider private data, the crash journal,
  sensitive outputs, saved plan files and errored-objects files. Ids and other attributes stay
  queryable; `OXID_STATE_ENCRYPTION_MODE=full` encrypts every value. The key never reaches the
  database server, and an encrypted workspace's outputs no longer use pgcrypto.
- New workspaces are encrypted on first use; a workspace with state warns once until `oxid state
  encryption enable` encrypts it (in batches, resumable, then `VACUUM`). `status`, `rotate-key`,
  `rekey` and `disable [-lost-key]` complete the life cycle; see
  [Encryption at rest](docs/encryption.md). On PostgreSQL with
  `setup-roles`, these commands (and making a new workspace's key) are for unscoped logins; a
  scoped writer reads and writes an encrypted workspace with the key.
- Fail closed: `encryption_key_missing`, `encryption_key_invalid` (a wrong passphrase),
  `encryption_key_mismatch` (a key table that names another key or mode than the runner's) and
  `encryption_value_invalid` (a value changed or copied by hand); nothing falls back to plain
  text. AWS KMS keys are bound to the workspace and key row with the encryption context
  `{"oxid_workspace": "<workspace id>", "oxid_kid": "<key id>"}`.
- OpenTofu-encrypted state imported by `init`, `import tfstate` or `sync` is stored encrypted with
  the configuration's key, never in plain text.

### Adoption

- `import tfstate` and `init` keep the imported state's lineage and serial, so `oxid state
  export` followed by a plain `tofu state push` (no `-force`) hands the state back, also right
  after the import; `sync` keeps the serial too.
- Dynamically typed attributes (`terraform_data` `input`/`output`, `terraform_remote_state`
  `outputs`, azapi `body`) imported in Terraform state's `{"value", "type"}` form read as their
  value: the first apply after an import no longer fails with "unsupported attribute" or saves a
  wrong value, `show -json` shows the value, and 0.10 rows are rewritten by migration 12.
- `oxid state export` encrypts the state as the configuration's `encryption` block says (pbkdf2
  with aes_gcm, OpenTofu's format); `-unencrypted` writes plain text.
- Output types are kept from the imported state and stored by apply (a list output exports as
  a list), and OpenTofu's `registry.opentofu.org` provider host and the default host are one
  provider in the export.
- A named workspace is never planned as empty while its Terraform workspace has state
  (`terraform.tfstate.d/<ws>`, the s3 `env:/<ws>/<key>`, gcs `<prefix>/<ws>.tfstate`, pg's
  `name`): `plan` and `apply` refuse it naming `OXID_WORKSPACE=<ws> oxid init`, which imports
  it, and `workspace new` says so. `OXID_WORKSPACE=<ws> oxid init` where only the default
  Terraform workspace has state names both ways on: import that state, or start empty.
- `init` lists the other Terraform workspaces of s3, gcs and pg backends too.
- A state whose objects are half or more in another workspace is refused by `init` and `import
  tfstate` (two workspaces would manage the same objects); `-allow-shared-objects` imports it
  anyway. Importing the same state again refuses an older serial and says when a newer one kept
  the rows already there.
- `init -adopt-lineage` takes the backend's lineage and serial for a workspace imported before
  (by 0.10, say), after checking the state's objects are this workspace's, so the export goes
  back without `-force`.
- A plain `init` after one with `-backend-config` no longer refuses "backend settings
  changed"; `import tfstate` with no path takes `-backend-config` too.
- On PostgreSQL, a state with sensitive outputs and no key is refused before any provider is
  installed or row written, naming `OXID_STATE_PASSPHRASE`, the `encryption` block,
  `TF_ENCRYPTION` and `OXID_STATE_ENCRYPTION_KEY`; an import stores the state's serial.
- `terraform_remote_state` reads s3 states with `role_arn`, `assume_role` or
  `assume_role_with_web_identity` (and `use_path_style`, `endpoints.sts`), as `init` does; a
  sensitive output of the remote state is read unmarked, as OpenTofu reads it, and is a secret
  of the run: any attribute, history value or output holding it is encrypted at rest.
- `state export` without the plan's variables uses the stored sensitive marks, with a warning,
  instead of refusing.
- Terraform 0.12's `provider.null` and 0.13's legacy `registry.terraform.io/-/null` provider
  addresses import as `registry.terraform.io/hashicorp/null` (`provider.terraform` as the
  built-in provider); `state replace-provider` accepts rows that still hold them. Terraform
  0.11's `attributes_flat` objects are refused by name instead of being imported empty.
- `oxid init` and `import tfstate` read state from where it lives: local, `s3` (also
  `assume_role` and web identity), `gcs` (gcloud application default credentials, service
  account keys, impersonation), `http` (`TF_HTTP_*`), `pg` (`PG_CONN_STR`) and HCP Terraform or
  Terraform Enterprise (`cloud` and `remote`, read-only). `azurerm` is not read yet.
- `-backend-config` files and `KEY=VALUE` pairs merge into the backend block, also an empty one.
- Workspaces: `TF_WORKSPACE` names the Terraform workspace to read and `OXID_WORKSPACE` the oxid
  workspace it lands in; `terraform.workspace` follows the imported name. `init` refuses when
  tofu has another workspace selected and neither is set, and names the commands.
- One workspace holds one state: a directory whose backend or lineage does not match the state
  its workspace was imported from is refused (`state_mismatch`); `-adopt-lineage` accepts a
  lineage changed by `tofu init -migrate-state`. A failed read creates no database or workspace.
- `oxid sync -` reads state from standard input, and `sync` reads every backend above. A synced
  workspace is a mirror: writes are refused (`mirror_workspace`) until `oxid apply -take-over`,
  and `sync` is refused into a workspace oxid has written.
- Deposed objects (the old objects of a create_before_destroy replacement Terraform or OpenTofu
  did not finish) are imported instead of refusing the whole import: the plan lists each as
  `# <address> (deposed object <key>) will be destroyed`, apply and a whole destroy destroy
  them, and `state export` hands any left back as deposed instances.
- `init` installs and locks the providers the imported state names for resources the
  configuration no longer has, as `tofu init` does, so their destroy is planned instead of
  being refused for want of `required_providers`.
- `terraform_remote_state` decrypts encrypted state with the configuration's `encryption`
  block (`remote_state_data_sources`: the data source's own `remote_state_data_source`, then
  `default`), not only with `TF_ENCRYPTION`.
- A `provider` block with `for_each` (OpenTofu 1.9's provider instances) is refused by name at
  `init`, before anything is imported, instead of reaching the provider as an argument and
  failing after the import.
- A multi-line attribute that becomes unknown is shown `<<-EOT ... EOT -> (known after
  apply)` in plans, no longer with oxid's internal unknown marker.

### Safe concurrency

- Every resource row and run records its configuration revision: `config_commit`,
  `config_dirty`, `config_tree`, `config_worktree`, `config_hash`, `config_run_id`, queryable
  with `oxid query` on SQLite and PostgreSQL.
- The stale-write guard checks at plan and again at apply under the resource locks, so a saved
  plan overtaken by another branch's apply is refused as `stale_config`. Squash merges, rebases
  and merge checkouts are recognized by tree; a writer with uncommitted changes is trusted only by
  its own checkout. Creating new resources is never blocked: two branches that each add one apply
  concurrently.
- `oxid workspace pin <commit-or-ref> [-advance]` and `oxid workspace unpin`: a pinned workspace
  refuses (`pin_not_satisfied`) configurations whose commit does not contain the pin, and
  uncommitted applies; in advance mode the pin follows each whole apply and applies to the
  workspace run one at a time. Shown by `workspace show` (stderr), `workspace show -json` and
  `oxid query`.
- A tree match no longer counts when it is an older tree that came back (a delete-only or
  attribute-revert branch), so such a branch cannot undo a coworker's work.
- Refusals name the last writer, how long ago, its CI URL and run id, and the narrowest way
  forward (`-target` when only removals block); `-json` diagnostics and `plan --json` carry the
  same as `details` and `next`.
- `-allow-stale-for=ADDRESS` (repeatable) lets only that address through. In agent mode,
  `-allow-stale`, `-allow-stale-for`, `-take-over`, `workspace pin` and `workspace unpin` are
  refused with `approval_required`, before any lock, and recorded.
- Pin and unpin record what they changed, and an advancing apply records `{from, to}`, so pin
  history is a query. In a depth-1 clone, an update is refused (`newer_writer`) unless this
  commit is newer than the row's last write; CI should check out with `fetch-depth: 0`.
- A clean apply from the same files as an uncommitted writer clears that row's uncommitted mark.
- Known gaps: variable values from outside the repository, and root outputs, are not covered
  ([Safe concurrency](docs/concurrency.md#known-gaps)).

### Enforced writes on PostgreSQL

- `oxid state setup-roles` makes PostgreSQL enforce who may write the state: a `NOLOGIN` owner
  role owns oxid's tables and its write functions (then `SECURITY DEFINER`), and writer logins
  have no `INSERT`, `UPDATE`, `DELETE` or `TRUNCATE` on any oxid table: they write only through
  the functions, which check on the server that each write is in the login's own running run,
  under a lock the login holds, and within its scopes. History is append-only for writers, every
  row write appends a history row the server stamps, and runs, locks and history record the
  login (`session_user`), whatever the client reports. Migrations, `workspace delete` and role
  changes are for administrators; a writer opening a database with a pending migration is
  refused `migration_required`. Still no server process to run.
- `oxid state grant-writer ROLE [-workspace GLOB] [-module PREFIX] [-type GLOB] [-pin] [-login]
  [-existing]`, `oxid state revoke-writer ROLE [-scope ID]` and `oxid state writers [-json]`
  (every scope, and every login that bypasses them: superusers, administrators, a `public`
  schema's owner, CREATEROLE logins on PostgreSQL 15 and older).
- An apply changing an address outside the login's scopes is refused `write_not_permitted`
  (new code) after planning and before any change is applied, recorded as a refused run; a
  module's writer leaves the root outputs as they are, with one warning.
- Writers' other refusals are coded too: registering the workspace's providers needs a
  whole-workspace scope; a writer applying to a new workspace with an encryption key
  configured is refused before planning (making the key is an administrator's), with the
  reason recorded; `setup-query-role` by a writer and a login left with no table privileges
  say `write_not_permitted`, naming what to do.
- Tested against raw SQL as each kind of login (writers in and out of scope, the query role, a
  login with no grants, administrators) on PostgreSQL 14, 16 and 17. What is not
  enforced (administrators, logins sharing a scope, self-reported content and attribution,
  reads, cloud credentials) is listed in [PostgreSQL](docs/postgresql.md#enforced-writes-setup-roles-and-writer-logins).

## v0.10.0 (2026-12-22)

OpenTofu parity. Configurations written for OpenTofu 1.11 that oxid refused now plan and apply:
`local-exec` provisioners, ephemeral variables, `check` and `import` blocks, `lifecycle {
enabled }`. The commands operators use every week are here (`-replace`, `taint`, `-refresh-only`,
`-exclude`, private registries, network mirrors, a shared plugin cache, `TF_LOG`), and the
commands agents use most gain `--json` with a stable error code. Read "Upgrading from 0.9"
first: provisioners now run.

### Upgrading from 0.9

- **`local-exec` provisioners now run**, on `apply` and `destroy`, also when an agent runs
  oxid. A configuration that has them runs the commands it names, as the user running oxid, with
  oxid's environment, database variables (`OXID_DATABASE_URL`, `OXID_DATABASE_SCHEMA`,
  `OXID_STATE_ENCRYPTION_KEY`) included. Only apply configurations you trust; review what an
  agent wrote before it applies (see [state and safety](docs/state-and-safety.md#provisioners-run-what-the-configuration-names)).
  Guardrails that refuse provisioners and deletes without a human are planned for 0.11.
- **No state schema change.** The schema stays at version 10, so 0.9.x and 0.10 clients can share
  one SQLite file or PostgreSQL schema during a rolling upgrade. A plan saved by 0.9 is refused by
  0.10, as a plan from any other version is: plan again.
- **`lifecycle { enabled }` has no index.** Moving from `count = var.on ? 1 : 0` to `enabled =
  var.on` changes the address from `a[0]` to `a`, as in OpenTofu; without a `moved` block the
  plan deletes the object and creates it again.
- **Commands that gain `--json` in 0.10 print one error document on stdout when they fail
  with `--json`**:
  `{"format_version": "1", "error": {"code", "message", "hint", "next", "details"}}`, with the
  exit code unchanged. The `--json` and `-json` of `plan`, `show` (with a plan file), `apply`,
  `destroy`, `output`, `validate`, `version` and `history` keep their formats and their failure
  output.
- **`TF_LOG` is read.** It raises oxid's own log level, on stderr or in `TF_LOG_PATH`, so CI
  that sets `TF_LOG=DEBUG` for OpenTofu now sees oxid's debug lines. Provider stderr stays at
  warnings unless `TF_LOG_PROVIDER` or `--verbose` is set, which differs from OpenTofu: it keeps
  unmasked provider output out of CI logs.
- **`encryption` blocks are accepted**, with one warning that they describe OpenTofu's files, not
  oxid's. With `state { enforced = true }`, every command that writes oxid's state (`apply`,
  `destroy`, `refresh`, `import`, `sync`, `taint`, `untaint`, `state rm`, `state mv`, `state
  replace-provider`, `state recover`, and `init` when it imports) is refused with code
  `encryption_enforced`; with `plan { enforced = true }`, `plan -out` is. oxid does not encrypt
  its own database or plan files yet (planned for 0.11). Before 0.10 any `encryption` block was
  refused at parse.
- **The `-target` warning starts with `Warning:`**, OpenTofu's word, not `warning:`. Its
  `-json` UI diagnostic names `-exclude` too (with `-json` the stderr line is no longer printed,
  only the diagnostic), and the stderr line has its own wording when `-exclude` is used. Scripts that match `warning: Resource targeting is in effect` on
  stderr need the new case. The new warnings (checks, deprecations, the read-only lock file,
  `taint -allow-missing`) use `Warning:` and OpenTofu's text too.
- **Providers from a host other than registry.terraform.io** (registry.opentofu.org, a private
  registry) are found through the host's service discovery (`/.well-known/terraform.json`,
  `providers.v1`), as OpenTofu finds them, and the registry API requests carry the host's token.
  A host that answered `/v1/providers/` without a discovery document now fails.
- **`runs.error_message` is filled for failed applies and destroys**: each failed instance's
  error, sensitive and ephemeral values masked. It was NULL except for refusals.
- **A plan refused for what oxid cannot run** (a `remote-exec` provisioner it would run, an
  ephemeral resource with instances) is recorded as a `refused` run, operation `plan`, code
  `unsupported`, also without `-out`.
- **A `resource` or `data` block without exactly two labels is an error**, as in OpenTofu; 0.9
  skipped it silently.
- Messages: `-state`, `-state-out` and `-backup` are still refused, now with "oxid keeps state in
  its database (`-w`, `OXID_DATABASE_URL`); `-state` is not supported" (naming the flag given)
  instead of "flag provided but not defined".

### Added

Language:

- **Ephemeral variables and outputs** (`ephemeral = true` on a variable, or on a child module's
  output). Their values may flow into write-only attributes (`password_wo`), provider
  configuration, `local-exec`, locals, `count`, other ephemeral variables and outputs, and
  `ephemeralasnull()`. Anywhere else (a resource argument, `for_each`, `enabled`, a plain output,
  a child module variable not declared ephemeral) the plan fails with OpenTofu's error. They are
  never written to state, history, the journal, a plan file, plan JSON, the errored-objects file,
  `--log-file`, `TF_LOG_PATH` or OpenTelemetry. A saved plan keeps only their names: at `apply
  plan.bin`, an ephemeral variable without a default must be set again (`-var`, `-var-file`,
  `TF_VAR_*`), and a value other than the plan's does not make it stale. A root module output
  cannot be ephemeral, as in OpenTofu.
- **`local-exec` provisioners**: `command`, `interpreter` (default `/bin/sh -c`), `working_dir`,
  `environment` and `quiet`, with `when = destroy`, `on_failure = continue` and `self`, also in
  `removed` blocks. Create-time provisioners run after a create (not after an update), in order.
  The new object is saved `tainted` first, so a crash before they finish, or a failure with
  `on_failure = fail`, leaves it tainted and the next plan replaces it. Destroy-time provisioners
  run before the delete while the resource block (or a `removed` block naming it) is in the
  configuration, including for `a[1]` when `count` drops from 2 to 1; as in OpenTofu, none run for
  a tainted object or for the old object of a `create_before_destroy` replacement. Output is
  printed as `<address> (local-exec): ...`, masked, and suppressed when the provisioner's
  configuration holds a sensitive or ephemeral value; `quiet = true` hides the command. Ctrl-C
  kills the command and everything it started in its process group. The `-json` UI gains
  `provision_start`, `provision_progress`, `provision_complete` and `provision_errored`, and plan
  JSON's `configuration` lists each resource's `provisioners`.
- **`remote-exec` and `file` provisioners and `connection` blocks parse.** A configuration that
  has them plans and applies as long as no plan would run one (behind `count = 0`, or on an
  instance already created). A plan that would run one (a create, or with `when = destroy` a
  delete) is refused before any change, naming each instance, the provisioner and its file and
  line (code `unsupported`); `oxid destroy` checks the same. `chef`, `puppet` and other removed
  provisioner types are refused at parse, as in OpenTofu.
- **`check` blocks**, in any module: assertions are evaluated after plan and after apply, and a
  failed one is the warning "Check block assertion failed", never an error. A scoped data source
  is read again at apply ("# data.X will be read during apply", `action_reason:
  "read_because_check_nested"`), so `plan -detailed-exitcode` returns 2, as in OpenTofu; an error
  reading it is a warning. Plan JSON gains `checks`.
- **`import` blocks** in the root module, with `id`, `for_each` and a `to` that can name an
  instance in a module (`each.key` and `each.value` in its keys). The plan imports and reads the
  object, plans the configuration against it and shows "# x will be imported" and "Plan: N to
  import, ..."; apply writes the row (history action `import`). A target already in state is not
  imported again. Plan JSON's `resource_changes` gain `importing`.
- **`lifecycle { enabled = ... }`** on resources, data sources and module calls: one instance
  without a key when true, none when false; a disabled object reads as `null`. Not with `count`
  or `for_each`, as in OpenTofu.
- **`deprecated` on variables and outputs**, with OpenTofu's warnings ("Deprecated variable used
  from the root module", a module call setting a deprecated variable, "Value derived from a
  deprecated source"). `-deprecation=module:none` hides those of module calls.
- **`provider::terraform::encode_tfvars`, `decode_tfvars` and `encode_expr`**, when
  `required_providers` names `terraform.io/builtin/terraform`.
- **`terraform.applying`**, true during apply and destroy, and ephemeral.
- **Sensitive parts of dynamic attributes** (`terraform_data.input = { k = var.secret, plain =
  "p" }`) are masked by path in plan output and plan JSON's `before_sensitive` and
  `after_sensitive`, as OpenTofu masks them, not as one whole attribute.
- **`ephemeral` resource blocks parse.** A configuration plans while they expand to no instances
  (`count = 0`, an empty `for_each`, `enabled = false`), and references to them see an empty
  tuple. One with instances, or with an expansion not known at plan, is refused at plan (code
  `unsupported`). Opening them is planned for 0.11.

Commands and flags:

- **`-replace=ADDRESS`** on `plan` and `apply` (repeatable) replaces the instance even if the
  plan would update it or do nothing: `action_reason: "replace_by_request"`, "will be replaced,
  as requested". Not with `-destroy` or `-refresh-only`. An address not in state is ignored, as
  `tofu plan` ignores it.
- **`oxid taint ADDRESS` and `oxid untaint ADDRESS`** (`-allow-missing`), with OpenTofu's
  messages. The status changes under the address's lock, with a history row (`taint`,
  `untaint`) and a run row.
- **`-refresh-only`** on `plan` and `apply`, and **`oxid refresh`** (`apply -refresh-only
  -auto-approve`): every managed object is read from its provider, the plan shows what changed
  outside oxid ("Note: Objects have changed outside of Oxid") and proposes no change; apply writes
  the refreshed objects and the root outputs to state (history action `refresh`, run operation
  `refresh`) and removes the objects their provider reports gone. Not with `-refresh=false` or
  `-destroy`. `oxid drift` is unchanged: it never writes.
- **`-exclude=ADDRESS`, `-exclude-file=FILE` and `-target-file=FILE`** on `plan`, `apply` and
  `destroy`. A plan leaves out the excluded instances and what depends on them; a destroy keeps
  them and what they depend on. A file holds one address per line, `#` starts a comment, and a
  blank line is OpenTofu's error ("Variable name required"); a file that names no address is
  refused. Target and exclude options cannot be combined, as in OpenTofu.
- **`oxid state replace-provider FROM TO`** (`-auto-approve`): every resource whose provider is
  FROM uses TO, its alias kept, in one transaction under the locks of the addresses it changes,
  with a history row each (`replace-provider`, `oxid history` shows `provider: FROM → TO`) and a
  run row. The configuration and `.terraform.lock.hcl` are not changed: name TO in
  `required_providers` and run `oxid init` afterwards.
- **`oxid state migrate [--dry-run]`** applies the state database's pending schema migrations
  under the migrator's lock and prints each version (every other command still migrates on first
  use). `--dry-run` lists them and changes nothing.
- **`oxid import tfstate -`** reads the state from standard input, so `tofu state pull | oxid
  import tfstate -` imports from any Terraform backend.
- **`oxid show -json` without a plan file** prints the state in the format of `tofu show -json`.
- **`oxid init -lockfile=readonly`**: init fails, with OpenTofu's message, rather than add a
  provider to `.terraform.lock.hcl` or change a locked version; new hashes for a
  locked version are not saved (OpenTofu's warning "Provider lock file not updated"). Not with
  `-upgrade`.
- Accepted for OpenTofu scripts, with no effect: `-consolidate-warnings`, `-consolidate-errors`,
  `-show-sensitive` (oxid never prints secrets on request) and `validate -no-tests`.
  `-deprecation=module:all|local|none` is honoured (`module:local` shows every module call's
  warnings for now).

Providers:

- **Private provider registries**: a provider source `HOST/NAMESPACE/TYPE` is found through the
  host's service discovery, with its token from `TF_TOKEN_<host>` or a `credentials` block of the
  CLI configuration. The token is sent only to requests on that host and port, over https; never
  to a `providers.v1` API or a download on another host. Signatures are checked against the keys
  the registry returns.
- **`network_mirror`** in `provider_installation` (https only), as OpenTofu's network mirror
  protocol. Mirror packages are unsigned, in OpenTofu too: each archive must match a hash the
  mirror lists for it (when it lists any) and, once locked, the lock file, which is the trust
  anchor. `oci_mirror` is still refused when a provider would be installed from it.
- **A shared plugin cache**: `plugin_cache_dir` in the CLI configuration or
  `TF_PLUGIN_CACHE_DIR`, naming an existing directory, in OpenTofu's layout, so oxid and tofu can
  share one. oxid writes nothing into its package directories: its install record and schema
  cache go to `.oxid/providers-meta/` in the working directory. Every cached package is hashed
  again on use; an official `hashicorp/*` provider found there is downloaded and verified
  against HashiCorp's key once per working directory.

Operations:

- **`TF_LOG`, `TF_LOG_PATH` and `TF_LOG_PROVIDER`.** `TF_LOG` (`TRACE`, `DEBUG`, `INFO`,
  `WARN`, `ERROR`, `OFF` or `JSON`, for OpenTofu's JSON lines) sets the level of oxid's own logs,
  never below warnings. `TF_LOG_PATH` (read only with `TF_LOG`) appends them to an owner-only
  file, and stderr keeps only warnings; a file that cannot be opened is a warning.
  `TF_LOG_PROVIDER` sets the level of provider stderr. Providers inherit all three, as before.
- **Reading OpenTofu-encrypted state**: `init`, `sync`, `import tfstate` and
  `terraform_remote_state` decrypt state written with the `pbkdf2` key provider and the
  `aes_gcm` method (and `unencrypted`, with `fallback` chains). For imports the passphrase is a
  literal or a root variable (`var.NAME` from `-var`, `-var-file`, `TF_VAR_*` or its default),
  and `TF_ENCRYPTION` is merged with the configuration's block as OpenTofu merges them;
  `terraform_remote_state` reads `TF_ENCRYPTION` only (see Known limits). A wrong
  passphrase is refused, never imported as empty. Other key providers (`aws_kms`, `gcp_kms`,
  `openbao`, `external`) are refused by name. See
  [OpenTofu state encryption](docs/state-and-safety.md#reading-opentofu-encrypted-state).
- **`OXID_PG_POOL_MAX`** (1 to 100, default 10): the most connections one oxid process opens to
  PostgreSQL, for runners behind PgBouncer or RDS Proxy and servers with a small
  `max_connections`.

Machine output:

- **`--json` (and `-json`)** on `init`, `refresh`, `taint`, `untaint`, `import` (both forms),
  `state list`, `state show`, `state rm`, `state mv`, `state unlock`, `state replace-provider`,
  `state migrate`, `workspace list|show|new|select|delete`, `providers` and `drift`: one JSON
  document on stdout (`format_version` "1"), everything else on stderr. Values in these payloads
  are always masked. On failure the document is the error object above; the codes, with what to
  do next, are in [commands](docs/commands.md#json-output-and-error-codes).

Distribution:

- **A container image**, `ghcr.io/ops0-ai/oxid:vX.Y.Z` for `linux/amd64` and `linux/arm64`
  (`:latest` for the newest stable release only): the release's static musl binary on alpine
  with `git`, `openssh-client` and `/bin/sh`, running as user `oxid` (uid 10001) in `/work`.
- **Signatures, provenance and SBOMs**: each release tarball has a keyless cosign signature
  (`<tarball>.sigstore.json`), GitHub build provenance and a CycloneDX SBOM of the crates built
  for its target (`<artifact>.cdx.json`, also attested); the image is signed and attested, with
  BuildKit's SBOM of its alpine packages. See [verifying a release](docs/verifying-a-release.md).
- **`integrations/atlantis/`**: a `repos.yaml` workflow, a Dockerfile adding oxid to the Atlantis
  image, and a script that replays Atlantis's plan and apply steps against PostgreSQL.

### Fixed

- **Several `terraform {}` blocks are merged**, as OpenTofu merges them: the last one used to
  replace the others, dropping their `required_providers` or backend settings.
- **`oxid drift` no longer fails on a long attribute value with multi-byte characters**: values
  over 80 bytes were cut at a byte that could split a character.
- **`oxid state recover` saves an untainted object over its tainted row**: it used to count it as
  already saved when only the status differed.
- **Storing a sensitive output on PostgreSQL** takes no second pool connection while its
  transaction holds one, so it cannot wait on a small pool.
- **Provider registry requests are never redirected from https to plain http**, and relative
  download and checksum URLs in a registry's answer are resolved against it, as OpenTofu does.
- **`oxid watch`** logs Terraform events it does not know only with `TF_LOG_PROVIDER` or
  `--verbose`: their text is Terraform's own and may hold values.

### Known limits

- `remote-exec` and `file` provisioners (and WinRM connections), ephemeral resources with
  instances, override files, the `cloud` block, provider `for_each` and variables in a module's
  `source` or `version` are not supported yet; see
  [compatibility](docs/compatibility.md#not-supported-yet). Provider `for_each` is not refused by
  name: the plan fails configuring the provider ("unsupported provider argument or block
  `for_each`").
- The ephemeral byte scan, the backstop behind the sink checks, looks only for values given to
  root ephemeral variables (`-var`, `-var-file`, `TF_VAR_*`), not their defaults. A default, or a
  value derived from one without containing it (`upper(var.secret)`), is caught by its ephemeral
  mark alone.
- A successful create with create-time provisioners writes a second history row, `untaint`: the
  object is saved tainted until they finish.
- Encrypted state whose pbkdf2 metadata asks for more than 60,000,000 iterations or a key over 64
  bytes is refused (a crafted file could otherwise stall a run); passphrase length and minimum
  iterations are not checked.
- `encryption { ... enforced = true }` set only in `TF_ENCRYPTION` is not honoured: the refusal
  reads the configuration's block. `terraform_remote_state` decrypts only with `TF_ENCRYPTION`'s
  `remote_state_data_sources { default { ... } }`, with a literal passphrase: the configuration's
  `encryption` block and `remote_state_data_source "name"` blocks are not read for it.
- `init` with a `backend "local"` whose `path` is an expression warns and imports nothing (plan
  and apply then refuse the empty workspace until it is imported, or `--allow-empty-state`); an
  `s3` backend with an expression in a setting it reads is refused. An `init` whose import is
  refused still leaves the new database and the `default` workspace in place.
- Check warnings carry no source location, and a check block reports one status for all its
  assertions. After a postcondition fails at plan, OpenTofu still prints the plan; oxid prints
  only the error. An error in a check's scoped data source other than its read
  (a precondition, a postcondition) still fails the run, where OpenTofu warns.
- An `import` block's `provider` argument is not used: the target's own provider imports it.
- `-deprecation=module:local` shows every module call's warnings, as `module:all` does.
- In a `.tf.json` resource with several provisioner types in one object, they run in name order,
  not file order.
- The error table in `src/agent/codes.rs` holds design 0004's full list, and many of its codes
  are not raised yet (among them `lockfile_readonly`, `import_failed`, `provisioner_failed`,
  `ephemeral_value`, `not_initialized`, `validation_failed` and `plan_failed`): those failures
  report `internal`. The refusals of the `cloud` block and of a `backend "remote"` (or another
  backend oxid cannot import from) report `internal`, not `unsupported`. A panic,
  a `--log-file` that cannot be opened, and usage errors in words that `TF_CLI_ARGS` added print
  no error document. A busy PostgreSQL database reports `internal`, not `state_busy`.
- `state migrate --dry-run` on PostgreSQL still creates an `OXID_DATABASE_SCHEMA` that does not
  exist yet (empty), as opening the database does.
- Provider stderr follows `TF_LOG_PROVIDER` or `--verbose`, not `TF_LOG` alone (on purpose, see
  Upgrading).

## v0.9.1 (2026-12-21)

### Fixed

- **A one-character regex class followed by another class** (`^[^x]+[a]$`, `[r][a]`) is read as two classes in `regex`, `regexall` and `replace`. It used to escape the second `[` and give wrong values with no error.
- **A module `version` with a `v` prefix** (`"v0.24.1"`) selects 0.24.1, as OpenTofu does. A constraint part that is not a number is refused, so `"v2.0.0"` can no longer install a floating registry tag such as `0` without an error. A provider `version` with a `v` prefix is refused, as OpenTofu refuses it.
- **`lifecycle` bools written as strings** (`create_before_destroy = "true"`, `"1"`, `"false"`, `"0"`) are converted as OpenTofu converts them, not refused.
- **A null sensitive attribute inside a block** is no longer shown as `(sensitive value)` in a plan, and plan JSON marks sensitive parts at their paths (`"authentication_mode": [{"passwords": true}]`, `"triggers": {"s": true}`), not their whole top-level attribute.
- **Flush heredocs (`<<-`) with `~` strip markers** dedent as OpenTofu's do: after the markers trim their lines, and inside `%{ if }` and `%{ for }` too, in `.tf` files, `.tfvars` files and `-var` values. Some used to lose or keep indentation that OpenTofu does not.
- **A string template with an unknown part is known not to be null**, so `"projects/${x.id}" == null` is `false` at plan time and a `count` that tests it plans.
- **Output changes are padded to every output's name**, a null or unchanged one's too, as OpenTofu pads them.
- **A local module source `../`** is written as `./..` in `.terraform/modules/modules.json`, as OpenTofu writes it.
- **Plan JSON writes provider addresses in lower case** (`registry.terraform.io/azure/azapi` for `Azure/azapi`), in `provider_name` and the configuration's `full_name`.
- **A directory with no configuration files** says so and names `.tf` files, not only `.yaml` ones.
- **`-json` on a command that has none** (`oxid state show -json x`) fails with OpenTofu's `flag provided but not defined: -json`, not an internal flag name.
- **An s3 backend with `role_arn` or `assume_role`** is refused by `oxid init` and `oxid sync` before any AWS call. Both were ignored, so the bucket was read with your own credentials. Import such state with `tofu state pull > state.tfstate` and `oxid import tfstate state.tfstate`.

## v0.9.0 (2026-12-21)

Run provenance and OpenTelemetry export, from 0.9.0-rc.1 and rc.2 (below; read "Upgrading from 0.8.0" there first: the state schema moves to version 10).

### Changed

- **OpenTelemetry export is stable**: span names, attributes and log keys are only added to from now on, never renamed or removed.

### Fixed

- **A closed stdout no longer stops a run** (`oxid apply -auto-approve | head`): it used to exit mid-apply, leaving the run marked `running` and its locks held until the next command reclaimed them. Once a command starts taking state locks, output to a closed stdout is dropped and the run finishes. Before that, the command still exits quietly (status 141).
- **A refused destroy is recorded** as a `refused` run (`lock_held`, `plan_stale`, `state_busy`), as a refused apply already was.
- **An apply refused because a resource it reads is being changed by another run is recorded as `refused`** (`lock_held`), not `failed`: nothing was changed. One that stops for this partway through is still `failed`.

## v0.9.0-rc.2 (2026-12-21, pre-release)

### Fixed

- **A saved plan refused as stale by the engine's checks now prints only the refusal**, not the plan first (which could look as if it applied): when a resource it only reads changed, a file read by a function changed, or the configuration now expands other instances. The same holds for `apply -auto-approve`: its plan is now shown once it is known not to be stale.
- **An apply refused by the engine's staleness checks now records its message**: `runs.error_message` held NULL for these `plan_stale` refusals, while every other refusal stored its message.
- `docs/state-and-safety.md` now says what OpenTofu also does: a value a provider computes from a sensitive input (`terraform_data.output`, `random_pet.id` with a sensitive `prefix`) is not marked unless the provider's schema calls that attribute sensitive, so it shows in `state show`, `oxid query` and history.
- `oxid --help` no longer has an em dash in the `init` line.

### Added

- `examples/agents/`: a cloud-free demo of two agents changing one SQLite state at the same time, a conflicting change refused naming the holder, a stale saved plan refused, and `oxid query` showing which agent did what.
- `integrations/`: a Claude Code skill, an `AGENTS.md` for Codex and a GitHub Action example (pinned version, sha256-checked, plan only unless approved).
- CONTRIBUTING, SECURITY and CODE_OF_CONDUCT, issue and pull request templates, and `docs/ARCHITECTURE.md`.
- The README is rewritten for AI agents, with every snippet run on 0.8.0 and 0.9.0-rc.1. The old speed comparison page (`docs/benchmarks.md`) is removed.

## v0.9.0-rc.1 (2026-12-20, pre-release)

### Upgrading from 0.8.0

- **The state schema moves to version 10** (new `runs` columns, all nullable). A database upgraded by 0.9 is refused by earlier oxid versions ("newer schema"), so upgrade every runner and CI job that shares it together; release candidates too.
- **`--log-file` lines gain `span` and `spans` keys**, and two audit events per run (`run.started`, `run.completed`, target `run_audit`). Keys are only added: nothing is renamed or removed.
- **`plan -out` now writes a run row** (operation `plan`, already `succeeded`), after the file. It is best effort: a row that cannot be written gives one warning and never fails the plan. Plan rows do not count as the workspace having run.
- **`state rm` and `import ADDRESS ID` are now runs** (operations `state rm` and `import resource`), and their history rows carry the run's id. After either, a workspace emptied by hand counts as having run: `init` no longer imports a `terraform.tfstate` into it, and `plan` no longer refuses it.
- **Applying a saved plan, and `destroy -refresh=false`, configure the providers before taking the locks** (as a fresh plan already did), so a provider that fails to configure now fails before a run row exists.
- **Providers get a user-agent tag**: `oxid-invocation/<id>` is appended to `TF_APPEND_USER_AGENT` in their environment, which the AWS and Google providers add to their `User-Agent` (CloudTrail `userAgent`, GCP audit logs `callerSuppliedUserAgent`). `OXID_NO_USER_AGENT_TAG=1` leaves it as you set it.
- **Providers no longer inherit `OTEL_EXPORTER_OTLP_*HEADERS`**, nor an `OTEL_EXPORTER_OTLP_*ENDPOINT` holding a user name, password, query string (`?token=`) or fragment. YAML mode's `terraform` keeps them.
- **The lock holder and `runs.agent_id` are cleaned**: an `OXID_AGENT_ID` or `USER` that looks like a key or token is no longer stored (the holder then reads `unknown@...`).
- **sqlx's statement log lines are gone** on PostgreSQL: its `slow statement` warning (any statement over 1 s) printed the SQL to stderr, and `-v` printed every statement. oxid reports a slow `plan -out` row write once, in its own warning.
- `TF_LOG` and `TF_LOG_PATH` are still not read by oxid (providers inherit them, as before).

### Added

- **Run provenance**: every run row records who or what started it (`initiator_kind` human, agent, ci or unknown; `actor`, the OS user and host, the AI agent and session, the CI system, run URL and commit), `--reason` / `OXID_REASON`, the saved plan it applied (`plan_sha256`, and who made the plan), the trace id, the oxid version, the cloud identities its providers were configured with, and on PostgreSQL the database login (`db_user`). `oxid query` reads them; see [run provenance](docs/commands.md#run-provenance-who-and-what-ran-it). They are attribution, not authentication. New variables: `OXID_ACTOR`, `OXID_AGENT_SESSION`, `OXID_REQUEST_ID`, `OXID_REASON`, `OXID_RUN_CONTEXT`.
- **OpenTelemetry export (experimental)**: traces, named as OpenTofu's, and the two audit events, over OTLP http/protobuf, when `OTEL_TRACES_EXPORTER=otlp` / `OTEL_LOGS_EXPORTER=otlp`. No values, provider configuration, error messages or provider output are exported. A dead or slow collector costs at most 2 s and one warning, never the exit code.
- A saved plan file records who made it (`made_by`); `apply` of it records the plan's SHA-256.

## v0.8.0 (2026-12-20)

### Upgrading from 0.7.1

- **Usage errors exit with status 1**, as in OpenTofu, not 2 (which means "changes" under `-detailed-exitcode`).
- **Unknown one-dash flags are refused** (`flag provided but not defined: -foo`) instead of being read as short flags: `plan -chdir=x` used to set the configuration directory to `hdir=x`. Short flags must now stand alone, with their value as the next word: `-p5`, `-n5`, `-fjson`, `-Tmodule` and clusters such as `-vp 3` are refused the same way; write `-p 5`, `-v -p 3`.
- **`oxid state list` prints one address per line**, as `tofu state list`; the table is gone (`oxid state show` and `oxid query` have the details). Addresses given after it (`oxid state list module.a`) keep only those and what is inside them.
- `-refresh`, `-input`, `-lock` and `workspace select -or-create` take their value only as `-flag=value` (`-refresh false` no longer works; `-refresh` alone is `true`), as in OpenTofu.
- **`TF_CLI_ARGS`, `TF_CLI_ARGS_<command>` and `TF_INPUT` now apply to oxid** (they were ignored): a runner setting a tofu flag oxid does not have (`TF_CLI_ARGS_init=-lockfile=readonly`) now fails with `flag provided but not defined`, and `TF_INPUT=0` makes `apply` and `destroy` without `-auto-approve` fail instead of prompting.

### Added

- **`count` and `for_each` over a managed resource's planned value**, as in OpenTofu: an expansion that reads a resource's attribute waits for that resource to be planned and expands from the planned value when it is known (`count = tonumber(time_sleep.s.triggers["n"])`, `for_each = terraform_data.d.input`, on resources, data sources and module calls, chains of them too). terraform-aws-modules/eks 21.30.2 now plans (its node groups size `data.aws_eks_cluster_versions` from `time_sleep.this[0].triggers`); compared offline with `tofu plan`, it differs only in how two data sources read at apply are shown (see Known limits). A value still unknown at plan is refused as before. The resource is planned and refreshed once (twice when a `moved` block changes the object it was first planned from); a saved plan records the values it expanded from, so `apply` expands the same instances, also when `-target` left the resource out. `oxid destroy`, `graph`, `drift` and the other commands that plan nothing expand such a `count`/`for_each` from the instances in state, as they do for data sources.
- Global `-chdir=DIR` before the command, as in OpenTofu.
- Accepted for OpenTofu CI scripts: `-no-color` (all commands), `-refresh`/`-refresh=…` on `apply` too, `-lock=…`, `-compact-warnings` and `-concise` (no effect). `init` accepts `-reconfigure`, `-migrate-state`, `-force-copy`, `-get=…` and `-backend=…` (no effect) and `-backend-config=…` (ignored, with a notice saying where oxid keeps state; refused when the configuration has a backend block, which oxid would read without those settings, so environments could share or import the wrong state: import each environment's state into its own workspace with `oxid import tfstate`).
- `TF_CLI_ARGS`, `TF_CLI_ARGS_<command>` and `TF_INPUT`, handled as OpenTofu handles them; a flag given twice takes the last value, and every on/off flag also takes `=true`/`=false` (`-destroy=false`, `-auto-approve=true`).
- `-version` and `--version` print what `oxid version` prints.
- `oxid workspace show`, `oxid workspace select -or-create NAME`, and `oxid init` creates the workspace `TF_WORKSPACE` names when missing, as `tofu init` does (refused when the configuration has a backend or `terraform.tfstate.d/<name>`: oxid imports Terraform state only into `default`).
- `oxid import ADDRESS ID`, as `tofu import` (same as `oxid import resource`).
- `oxid state pull`: the state as a Terraform state file on stdout (as `state export`).
- `oxid validate -json`, in the format of `tofu validate -json`.
- A saved plan applied without the variable values it was made with (a separate CI job) is refused naming the variables that differ and the `-var` (names only) and `-var-file` options of the plan.

### Changed

- **The refusal of a resource's `count` or `for_each` not known at plan** now uses OpenTofu's wording: `null_resource.c: Invalid count argument: the "count" value depends on resource attributes that cannot be determined until apply, so oxid cannot predict how many instances will be created` (and `Invalid for_each argument`: `the "for_each" value includes keys or set values from resource attributes that cannot be determined until apply, and so oxid cannot determine what will identify the instances of this resource`, or for a set `the "for_each" set includes values derived from ...`). It was `` `count` depends on values that are not known until apply``.

### Fixed

- **PostgreSQL state stores dynamic values written with their type** (`terraform_data` `input`/`output`, for one): their marker key held a NUL byte, which JSONB refuses, so the apply failed saving the journal and the state. PostgreSQL now stores that key as `"\u0001oxid:typed"` (and reads it back as before); SQLite rows and plan files are unchanged. A map key equal to either form is refused. Before this fix PostgreSQL could not store these values at all; downgrading a PostgreSQL state to 0.7.1 shows these rows as plain objects (a changed `triggers_replace` would plan a replacement). Upgrade every oxid that shares a PostgreSQL state together: an older client reading these rows sees the same.
- **A registry module's exact `version` installed a moving major tag.** When a registry lists a floating tag such as cloudposse's `2` beside `2.0.0`, `version = "2.0.0"` installed `2` when the registry listed it first (a range such as `< 2.1` when it listed it last), the latest 2.x code; it now installs `2.0.0`, as OpenTofu does. A module an earlier oxid installed this way stays pinned to the tag: run `oxid init -upgrade` to replace it.
- **`oxid init` no longer hangs on a stalled provider download** (module downloads stalled for up to 10 minutes). Provider and module HTTP requests fail, naming the URL (without its query), after 30 s without a connection, 60 s without a response, or 60 s without data mid-download; a provider download or provider registry answer also fails when it averages under 100 bytes/s over 60 s (a server trickling a byte at a time kept it waiting indefinitely), and a module's git clone over https fails after 60 s below 1 byte/s. A provider download still has no limit on its total time.
- **A data source whose arguments are known was read at apply whenever anything it reached had a change pending**, through variables, locals or module outputs too. It is now read at plan unless one of its `depends_on` (or its module call's) or a managed resource its own arguments name has a change pending, as OpenTofu decides it (eks's node group AMI parameter, whose name reaches a new `time_sleep` through a module variable, is read at plan, so `release_version` is known in the plan), and so is one over `for_each` elements holding unknown values that reads only their known parts (`inputs = { k = each.value.name }` beside `other = null_resource.a.id`).
- **A replacement destroyed its old object before the old objects of what depends on it.** With `random_pet.p` replaced and `null_resource.n` (which uses it) replaced too, oxid destroyed and recreated `p` before destroying `n`; it now destroys `n`, destroys `p`, creates `p`, then creates `n`, as OpenTofu does, through chains and modules too. As in OpenTofu, a dependent that is replaced without `create_before_destroy` also goes before the create of a `create_before_destroy` replacement and before an in-place update of what it depends on, and so does one removed from the configuration that holds its `id` (oxid infers that order from the ids in state). Such a dependent's destroy shows as `null_resource.n (destroy): Destroying...` in progress lines (`null_resource.n: Destroying...` in `-json`).
- **`tests/e2e/live/run.sh aws down` reported deleted objects as left over**: the AWS tagging API lists objects for minutes after they are deleted. Each object it lists is now checked directly (`describe-vpcs`, `describe-subnets`, `describe-security-groups`, `describe-security-group-rules`, `describe-route-tables`, `describe-internet-gateways`, `describe-network-acls`, `head-bucket`, `get-role`) and counted only if it still exists; an object of another kind, or one the check cannot answer for, still counts.
- A whole `oxid destroy` removes the root outputs from state, as OpenTofu does.
- **Log lines kept their colors with `NO_COLOR`**, provider lines oxid forwards too (`ERROR Response contains error diagnostic ...`). They now follow the same rules as the rest of the output: not with `-no-color` or `NO_COLOR` (unless `CLICOLOR_FORCE`), nor when standard error, where they go, is not a terminal.
- **A repeated key in an object constructor** (`{ a = 1, a = 2 }`) keeps the last value, as in OpenTofu, instead of failing to parse with "expected unique object key; found redefined object key" (terraform-aws-modules/alb, terraform-google-modules/network). Every item is still evaluated in order, so an error in a replaced value is reported, as OpenTofu reports it. A repeated key in a module call's `providers` fails with OpenTofu's "Duplicate provider address".
- **`concat` of a list and an empty `list(dynamic)`** (`concat(distinct([{ k = "n" }]), distinct([]))`, the terraform-google-modules IAM helper) gives the list's elements, as in OpenTofu, instead of "a list of dynamic cannot hold a object". A list, set or map built with a dynamic element type now takes it from its elements, as go-cty's `ListVal` does.
- **`log(x, base)`** is computed for any arguments (it was refused unless the result was 0 or 1), as Go's `math.Log(x) / math.Log(base)`, bit for bit with the OpenTofu built for the same CPU: Go's arm64 and amd64 `math.Log` differ in the last bit for about 1 input in 1000 (`log(176, 2)`), and oxid follows the one for the CPU it runs on. Checked against Go on both over 2.4 million inputs, and against `tofu console`. An argument of `log` or `pow` past the range of a 64-bit float (`1e300 * 1e300`) fails with OpenTofu's "value must be between ... inclusive" instead of being taken as infinity.
- **`moved { from = x  to = x[0] }` when `count` is added** to an existing resource (Azure verified modules) moves the instance without a key, as in OpenTofu, instead of failing with "Moved object still exists": with a keyed `to` both ends are instances, and the instance without a key is no longer declared. With `count = 0` the moved object is destroyed. "Moved object still exists" names a resource instance, module instance or module call as OpenTofu does, instead of always "resource". A plan whose changes are only moves no longer prints the symbols legend, and with output changes says "You can apply this plan to save these new output values", as OpenTofu's does.
- **A data source was read at plan though a `depends_on` naming a module call with no instances made OpenTofu read it at apply.** avm-res-storage-storageaccount's containers have `depends_on = [module.blob_service]`, a call with `count = 0` and `storage_account_id = azapi_resource.this.id`. Such an entry now counts as OpenTofu counts it: every managed resource before the call, including what its arguments, `count`, `for_each` and `depends_on` read, and what the calls above it wait for, through locals, data sources and nested calls, with or without instances. A `depends_on` on a variable or local counts the same way, and in a module also what the module's `count`, `for_each` and `depends_on` read. A module call's `depends_on` on a resource counts that resource and every resource before it (on one instance of it, `null_resource.x["a"]`, nothing), a data source's own only that resource. A resource counts with all its instances (`depends_on = [null_resource.r[0]]`, or an argument naming `null_resource.r[0]`, waits for a new `r[1]` too). A data source's own `depends_on` on one instance of a module call (`module.x[0]`, `module.x["k"].o`) counts nothing, nor does its module call's; one reached through a variable, local or call counts, as in OpenTofu.
- **A `depends_on` on a resource with many instances made the graph quadratic.** Each dependent instance got an edge from every instance of the resource: 8000 instances with `depends_on = [null_resource.gate, null_resource.per]` on 8000 `per` instances built 64 million edges, and `oxid graph` took 8 s and 3.3 GB. Past 4096 such edges from one resource, its instances now go through one barrier node, as OpenTofu's one node per resource, so the edges grow with the instances (the same case takes under a second). It applies to a resource's or data source's own `depends_on`, a module call's `depends_on`, a module call's `count`/`for_each`, and references to a whole resource (`for_each = null_resource.per`, `length(null_resource.per)`). What runs, in what order, what a failure skips, what `-target` selects and the order of destroys are as before, and smaller graphs are built edge for edge as before.
- **Past that barrier, applies and graph builds were still quadratic.** With 8000 `dep` instances after 8000 `per` instances: re-applying a change to `dep` alone listed every `per` each `dep` reads once per `dep` (8.5 GB, now 0.45 GB); replacing both added an edge from each `dep`'s destroy to each `per`, delete-then-create (2 GB, 38 s, now 0.45 GB, 23 s), or from each `dep` to each old `per`, create-before-destroy (4 GB, 48 s, now 0.54 GB, 21 s); and `count = 8000` instances naming `length(null_resource.per)` took 1.4 s to build (now 0.03 s). The read checks are now shared through the barrier, both replacement orders go through one node per barrier, and once a resource's barrier exists, references naming no `count.index` or `each.*` are resolved once for the rest of the instances that make them. What is applied, in what order, what a failure or a stop skips and `oxid graph` are as before.

### Known limits

- With `-target`, a resource that a `count` or `for_each` reads is refreshed and planned even when no target reaches that expansion (OpenTofu refreshes only what the targets need), so an error there fails the targeted plan.
- A data source read at apply shows every attribute it is not given as `(known after apply)`, where OpenTofu leaves optional attributes that are not computed out (null), and a set inside its configured nested blocks keeps the configuration's order, where OpenTofu sorts it (eks: `tls_certificate.this`, kms's `aws_iam_policy_document.this`).
- Each change still checks every resource it reads in state just before it is made, as before: 8000 `dep` instances that each read 8000 `per` instances make 64 million row checks, and that apply takes about 2.5 minutes (the memory is fixed above).
- A pending delete of an instance that is only in state does not defer a data source's read, where OpenTofu's does: `depends_on = [null_resource.cnt]` with `cnt[1]` left in state by `count = 1`, a `count = 0` resource or module call with objects in state, or a `for_each` call losing a key. Oxid also does not count a resource with no instances (`count = 0`) or what is before it, named directly (a module call's `depends_on = [null_resource.z]`) or reached through it (a local holding it). A `-target` of such a data source does not plan those deletes either.
- For a data source's own module, what it waits for and what a `-target` of it or a failure before it reaches is taken in its own module instance only, where OpenTofu takes every instance of the module (`-target=module.m[0].data.x.d` does not plan a change in `module.m[1]`). `oxid graph` does not show that a data source waits for every instance of a resource it names (`x[1]` before a data source naming `x[0]`).
- `oxid graph` does not show the edges that go through a resource's barrier (past 4096 edges from its instances to what depends on all of them).

## v0.7.1 (2026-12-18)

### Upgrading from 0.7.0

- **`oxid plan -json` (one dash) now streams the JSON UI**, as `tofu plan -json` does; it used to print the plan document. Use `oxid plan --json` (two dashes, unchanged) or `oxid show -json <planfile>` for the document. Every other command's `-json` is unchanged.
- **Providers in user-level plugin directories are now installed from there**, as OpenTofu installs them: without a `provider_installation` block, a provider found in `~/.terraform.d/plugins`, `$XDG_DATA_HOME/opentofu/plugins` or the platform's data directories is installed from it and locked by its `h1:` hash (no signature, as OpenTofu trusts it), instead of downloaded from its registry. The project's own `terraform.d/plugins` is not searched (see Added).

### Added

- **`lifecycle { destroy = false }`** on a resource, as in OpenTofu 1.12, in `.tf` and `.tf.json`: when the instance would be destroyed it is forgotten instead (removed from state, left in place), with the `forget` action `removed` blocks use. That covers an instance gone from the configuration (its block deleted, a lower `count`, a smaller `for_each`), `oxid destroy`, and a replacement, which forgets the old object and creates the new one (`./+ forget and then create replacement`, JSON actions `["forget", "create"]`). The setting is kept per instance in state (`resources.skip_destroy`, and `skip_destroy` in `state export` and `import tfstate`), so an instance whose block is deleted is still forgotten; apply updates it when the configuration changes, and a `removed` block with `destroy = true` overrides it (on destroy too, where OpenTofu 1.12 still forgets the object). `prevent_destroy` has no effect on such a resource. A destroy that forgets one exits 1 with OpenTofu's "Destroy was successful but left behind forgotten instances", unless `-suppress-forget-errors`. Only a literal `true` or `false` is accepted (OpenTofu also takes a constant expression such as `!true`), and a data source's `lifecycle` refuses `destroy`, as OpenTofu's does. State schema migration 9 adds the column; an older oxid refuses the upgraded database.
- **`data "terraform_remote_state"`** reads the root outputs of another state, as OpenTofu does: the `local` backend (`path` and `workspace_dir`, relative to the working directory) and `s3` (`bucket`, `key`, `region`, `profile`, `endpoints.s3` or `endpoint`, `workspace_key_prefix`, and settings that do not change what is read such as `encrypt`; others, such as `assume_role`, credentials or `use_path_style`, are refused for now), with `workspace`, and `defaults` for outputs the state lacks. `outputs` keeps each output's type (a `map(string)` stays a map). No stored state fails with OpenTofu's "Unable to find remote state". Other backends (`gcs`, `azurerm`, `remote`, ...) are refused, naming the backend, when the data source is read (`oxid validate` does not check them). Deliberate difference: an output stored as sensitive is marked sensitive in `outputs`, so an output reading it needs `sensitive = true`; OpenTofu leaves it unmarked.
- **`oxid version`**, and **`oxid version -json`** with the fields of `tofu version -json` in its order: `terraform_version`, which is the OpenTofu language version oxid follows (1.11.5), since wrappers that check a minimum Terraform/OpenTofu version read it and would refuse oxid's own 0.x number; then `oxid_version` (oxid's own version), `platform` and `provider_selections` from `.terraform.lock.hcl`. `oxid version` prints oxid's version and a line `compatible with OpenTofu v1.11.5`. `oxid --version` is unchanged. Plan JSON (`plan --json`, `show --json`) reports the same `terraform_version` (it was `oxid-<version>`).
- **Provider-defined functions** ([#15](https://github.com/ops0-ai/oxid/issues/15)). `provider::<name>::<function>(...)` and `provider::<name>::<alias>::<function>(...)` work as in OpenTofu 1.11.5, in `.tf` and `.tf.json`, in locals, outputs, resource and data source arguments, `count`, `for_each` and modules (each with its own `required_providers` local names): the provider's GetFunctions and CallFunction (protocols 5 and 6), arguments converted to the parameter types, unknown arguments giving an unknown result, nulls refused unless the parameter allows them, sensitive arguments making the result sensitive, and OpenTofu's error messages. The call goes to the provider's running configuration when the run has one (the calling module's own, else the root's default; a configuration passed to a child module through `providers` is not used for functions yet), else to an instance started only for functions and never configured, so functions such as `provider::aws::arn_parse` need no credentials. A provider used only for its functions is installed and locked by `oxid init`. Results are cached for the run. Checked against `tofu plan` with hashicorp/time, hashicorp/assert and cdktn-io/cfncompat (the `join`, `sub`, `select` and `split` the CDK bridge generates). The built-in `terraform` provider's functions are not supported yet.
- **Providers install from local directories**, as in OpenTofu 1.11.5: `oxid init -plugin-dir=PATH` (repeatable; only those directories, no registry), the CLI configuration's `provider_installation` block (`filesystem_mirror` with `path`, `include` and `exclude`; `direct` with `include` and `exclude`; `dev_overrides`), read from the same files as its `credentials` (`TF_CLI_CONFIG_FILE`, `~/.tofurc`, `~/.terraformrc`, `*.tfrc`, `*.tfrc.json`), and without such a block the user-level implicit directories OpenTofu searches (`~/.terraform.d/plugins`, `$XDG_DATA_HOME/opentofu/plugins` and the platform's data directories), whose providers are then not fetched from a registry. Deliberate difference: the working directory's `terraform.d/plugins`, which OpenTofu also searches implicitly, is used only when named (`-plugin-dir=terraform.d/plugins` or a `filesystem_mirror` path), since a cloned repository could ship an unsigned provider there; `oxid init` warns once when it exists and is not named. Mirrors may be unpacked (`HOST/NAMESPACE/TYPE/VERSION/OS_ARCH/`) or packed (`terraform-provider-TYPE_VERSION_OS_ARCH.zip`). Packages are checked against `.terraform.lock.hcl` and locked by their `h1:` hash as `tofu init` does (the lock files were compared byte for byte, after formatting, for `-plugin-dir`, a `filesystem_mirror`, the implicit search and a mirror installing what a registry locked), and init warns that such a lock file covers only this platform. A local directory is trusted as OpenTofu trusts it (no signature); registry downloads keep their signature and hash checks. `dev_overrides` providers run from their directory, never installed or locked, with OpenTofu's "Provider development overrides are in effect" warning on `init`, `plan`, `apply`, `destroy` and `validate`. `network_mirror` and `oci_mirror` are refused, naming them, when a provider would be installed from one; `plugin_cache_dir` is ignored. A hostless `dev_overrides` source means oxid's default registry (registry.terraform.io), as a hostless provider source does; a hostless pattern (`hashicorp/*`) matches registry.terraform.io and registry.opentofu.org. Mirror paths name the provider's registry host, so a mirror `tofu providers mirror` wrote for a hostless source (under registry.opentofu.org) serves oxid when the source names that host. An unpacked package holding a subdirectory is refused. Problems in the CLI configuration are reported and the rest of it is used, as OpenTofu does. CLI configuration files may now use HCL 1's quoted names (`"hashicorp/null" = "/path"`), which made the whole file unreadable for `credentials` before.
- **`oxid plan -json`, `oxid apply -json` and `oxid destroy -json`** stream OpenTofu's machine-readable UI (version 1.2) on standard output, one JSON object per line, for wrappers that drive `tofu apply -json`: `version`, `planned_change`, `resource_drift`, `change_summary`, `outputs`, `refresh_start`/`refresh_complete`, `apply_start`, `apply_progress`, `apply_complete`, `apply_errored` and `diagnostic`, with OpenTofu's `change` and `hook` objects and messages (`Creating...`, `Destruction complete after 0s`, `Plan: 1 to add, 0 to change, 0 to destroy, 1 to forget.`). A forget is `Plan to remove` with OpenTofu's "Resource going to be removed from the state" warning, a delete-then-create replacement is a `delete` then a `create`, as `tofu apply -json` reports them. Compared with `tofu plan -json` and `tofu apply -json` on `null`, `random` and `terraform_data` configurations (creates, updates, replacements with and without `create_before_destroy`, deletes, moves, forgets, data sources, outputs, a provider error): the same messages once timestamps and ids are normalized, except that oxid does not refresh objects that leave the configuration before destroying them (so they have no `refresh_*` messages), the version message is `"oxid": "<version>"` with `@module` `oxid.ui`, and a diagnostic holds oxid's error text (no source range, and oxid's wording). `apply -json` and `destroy -json` need `-auto-approve` (or a plan file), as in OpenTofu.

### Fixed

- **A `removed` block naming a resource inside a module matched only a module called without `count` or `for_each`**: it now matches the resource in every instance of the module (`module.m["x"]`), as in OpenTofu, so `destroy = false` forgets them all instead of destroying them.
- **`oxid state export` wrote the sensitive paths inside a dynamic attribute** (`terraform_data`'s `input`, azapi's `body`) by the value's type, as OpenTofu does: `get_attr` into an object, `index` into a map. They used to cover the whole attribute.
- **A destroy that only forgets objects** (`removed` blocks, `lifecycle { destroy = false }`) now asks for confirmation, as OpenTofu does, instead of removing their rows at once.
- **`oxid graph` wrote invalid DOT** for instances of a module called with `for_each` (`module.a["x"]`): quotes and backslashes in node names and labels are now escaped, in both graph types.

## v0.7.0 (2026-12-18)

Oxid 0.7.0 runs Terraform modules: registry modules such as terraform-aws-modules' vpc, s3-bucket, security-group and iam, and terraform-google-modules' network, plan unchanged, as `tofu plan` plans them. Applied for real against AWS (vpc, security-group, s3-bucket, iam-role: 27 objects) and Google Cloud (network, cloud-storage), they plan no changes afterwards and destroy cleanly. What's new:

- **Modules.** `module` blocks work as in OpenTofu 1.11.5: local paths, registry modules (registry.opentofu.org by default, or any registry host), `git::` and `https://` sources; `count`, `for_each`, `depends_on` and `providers` on calls; nested modules; provider configurations passed to and inherited by children. `oxid init` installs them into `.terraform/modules` (the same `modules.json` as `tofu init`) and pins each in `.oxid/modules.lock.json`; other commands never download, and refuse a module whose files changed since. Plans, plan JSON, state, `-target=module.x` and `oxid state` commands use module addresses (`module.vpc.aws_subnet.private[0]`).
- **The language modules use.** `dynamic` blocks, template directives, argument expansion, `templatefile`, `count` and `for_each` on data sources (and sized by them), `moved` and `removed` blocks, preconditions and postconditions, `replace_triggered_by`, `ignore_changes` paths, `terraform_data`, and `timestamp()`, `uuid()` and `plantimestamp()`.
- **Plans as OpenTofu shows them.** `oxid plan` and plan JSON follow `tofu plan` and `tofu show -json` line for line on the modules compared (all but eks, whose plan oxid refuses; see below), with OpenTofu's order, reasons and `module_address`.
- **Types and secrets.** Dynamically typed attributes (azapi's `body`, `terraform_data`'s `input`) keep their types end to end, and write-only attributes (`password_wo`, `value_wo`) reach the provider but never a plan or state.

Not supported yet, and refused with an error naming them: `check`, `import` and `ephemeral` blocks, provisioners, override files, `terraform_remote_state`, provider-defined functions, modules in YAML configurations, module sources other than local paths, registries, git and https, and variables or locals in a module's `source` or `version`. A `count` or `for_each` that reads a managed resource's attribute is refused until apply even where the resource's configuration makes it known at plan (terraform-aws-modules/eks's node groups), where OpenTofu plans it.

### Upgrading from 0.6.x

- **State works as is**: no migration. Plans saved by 0.6.x are refused; run `oxid plan -out` again.
- **Ignore `.terraform/`** in git, as for Terraform: `oxid init` now installs modules there.
- **Replacing `count` with `for_each` now deletes and creates** (`x[0]` to `x["0"]`), as OpenTofu does; 0.6.0 moved the object. Add a `moved` block to keep it (see Changed).
- **`terraform.provider_meta`** in modules (most AWS and Google registry modules have one) is accepted and not sent to providers; oxid warns once per run.

### Added

- **Configurations with `module` blocks run** (`init`, `validate`, `plan`, `apply`, `destroy`, `drift`, `graph`, `import`, `state`), as described above; they were refused. `oxid validate` counts resources, data sources and module calls over the whole tree.
- **Write-only attributes** (`write_only` in the provider schema, such as `aws_ssm_parameter.value_wo` or azapi's `sensitive_body`), as in OpenTofu 1.11: oxid tells providers it supports them, sends their configured values to the provider, and never keeps them: their values are null in plans, saved plans, plan JSON's values and state (plan JSON's `configuration` still shows a literal written for one, and `variables` the variables' values, as `tofu show -json` does), and the plan shows `+ value_wo = (write-only attribute)`. A provider that returns a value for one fails with OpenTofu's "Invalid provider response" (at apply, the object is saved without it).
- **`oxid init` installs modules**. Sources, as OpenTofu 1.11.5 reads them: local paths; registry modules (`namespace/name/system` on registry.opentofu.org, OpenTofu's default, or `host/namespace/name/system`, with `version` constraints and `//subdir`); git (`git::https://`, `git::ssh://`, `git@host:path`, the `github.com/owner/repo` shorthand, `?ref=`, `?depth=`, `//subdir`) through the `git` command; and https `.zip`, `.tar.gz` and `.tgz` archives (`?archive=`, `?checksum=sha256:`) or https URLs answering with `X-Terraform-Get`. Child modules are installed recursively. Packages go into `.terraform/modules/<key>` with Terraform's `.terraform/modules/modules.json` manifest, which matches what `tofu init` writes (byte for byte on the modules checked, including the registry modules this release targets). Refused, with a working alternative: `s3::`, `gcs::`, `hg::`, `oci::`, `file::`, Bitbucket shorthand, plain `http://` and `git://`, absolute paths, `sshkey=`, `.tar.bz2`/`.tar.xz`, credentials written in a URL, and subdirectory globs; a registry's download location or an `X-Terraform-Get` header naming one of these is refused the same way. Private registries take a token from `TF_TOKEN_<host>`, `credentials "<host>"` blocks in the CLI configuration (`~/.tofurc`, `~/.terraformrc`, `TF_CLI_CONFIG_FILE`, `*.tfrc` files) or `credentials.tfrc.json`, sent only to that registry's API; archive downloads use `~/.netrc` (or `$NETRC`), and git your own credential helpers and ssh agent. Oxid pins what it installed in `.oxid/modules.lock.json` (owner-only): the version, the git commit or the archive's SHA-256, and a hash of the installed tree. A pinned module is not fetched again while its tree is intact; a module re-fetched without `-upgrade` must match its pin, or init stops; `oxid init -upgrade` selects new registry versions and git commits; a `version` constraint the pinned version no longer meets reinstalls without it, as in OpenTofu. Every other command never downloads: a remote module that is not installed, was installed for another source or version, or whose files changed since `oxid init` is refused with `run oxid init`. Safety: git runs with only the https and ssh transports allowed (also for submodules, whatever the user's git configuration says), no prompts, no hooks, no git-lfs downloads and a 10-minute timeout; a module calling itself is refused as a cycle; refs and hosts that could be read as options are refused; https downloads are capped at 256 MiB and https-only (redirects included); archives are refused if they hold paths outside the package, absolute paths, hard links, devices, FIFOs, duplicate names (ignoring case), symlinks resolving outside the package, more than 100,000 entries or more than 1 GiB; `.git` directories are removed; nothing fetched is ever run. A `.terraform` directory that is a symlink is refused.
- **`dynamic` blocks** run, in `.tf` and `.tf.json`, as in OpenTofu: one block per element of `for_each` (a list, set, map or object), with `iterator` (default: the block's name) bound to `{key, value}`; nested `dynamic` blocks and static blocks of the same name, in source order. A `for_each` not known until apply makes those blocks unknown; a sensitive `for_each` marks the generated blocks' attributes. `labels` stays refused, and so does a `dynamic` block inside a nested block in `.tf.json` (it cannot be told from a map without the provider schema).
- **Template directives** run: `%{ if }`/`%{ else }`/`%{ endif }` and `%{ for k, v in ... }`/`%{ endfor }`, with `~` strip markers, as OpenTofu renders them (checked with `tofu console`).
- **Argument expansion** `f(a, list...)` runs: the last argument's elements (a list, set or tuple) are passed as arguments, as in OpenTofu. Not in `try(...)` or `can(...)`, which refuse it as unsupported.
- **`templatefile(path, vars)` and `templatestring(template, vars)`**, as OpenTofu evaluates them: the template sees only `vars`, which must name everything it refers to; `templatefile` reads its path relative to the working directory (`"${path.module}/x.tpl"`). A template file calling `templatefile` may nest 16 deep (OpenTofu allows 1024); deeper is refused as unsupported.
- **Data sources take `count` and `for_each`**, as in OpenTofu: `data.x.y[0]`, `data.x.y["k"]`, `data.x.y[*].id` and `length(data.x.y)` read their instances; they were refused.
- **`moved` blocks** run, as in OpenTofu: a resource, an instance, a module call or a module instance moves to another address (into or out of a module, `module.x` to `module.x[0]`), relative to the module that declares the block and in every instance of it; chains collapse, explicit moves come before the implied ones (`x` and `x[0]` when `count` is added or removed), and plan shows `# a has moved to b`. Apply moves the rows before anything else: every move within a resource type in one transaction (a module's rows all or none), and each move across types in its own. A `from` still configured ("Moved object still exists") and two moves to one address ("Ambiguous move statements") are refused; a move to an address already in state is skipped with OpenTofu's "Unresolved resource instance address changes" warning. A move to another resource type goes through the destination provider's MoveResourceState (`null_resource` to `terraform_data` works, as in OpenTofu; a provider without it fails with its own error).
- **`removed` blocks** run (a destroy forgets their objects too, never deleting them): `lifecycle { destroy = false }` plans `# x will be removed from the state but will not be destroyed` (`. forget`; JSON action `forget`), and apply removes the rows without calling a provider (`Plan: ... 2 to forget.`, `Resources: ... 2 forgotten.`); `destroy = true` destroys; without a `lifecycle` block it forgets, with OpenTofu's warning. A `from` still configured is refused ("Removed resource block still exists"). The addresses in `moved` and `removed` blocks add no provider to install.
- **`precondition` and `postcondition`** in a resource's or data source's `lifecycle` run, as in OpenTofu: preconditions before the resource is planned (and again at apply), postconditions on the planned object and again on the applied one, with `self` bound to it. A condition not known yet is checked at apply, where it must be known; a postcondition failing at apply fails it after the object is saved. Errors: `x: Resource precondition failed: <message>`.
- **`lifecycle.replace_triggered_by`** runs, as in OpenTofu: the resource is replaced when a referenced resource instance (or any instance of a whole resource) is planned to be created, updated or replaced, or when a referenced attribute changes or is not known yet. Its references are dependencies.
- **`ignore_changes` takes paths** (`scaling_config[0].desired_size`, `tags["k"]`): only that part keeps the stored value.
- **`terraform_data`** runs, in process, as OpenTofu's built-in `terraform.io/builtin/terraform` provider does it: `input`, `output` (`input` once applied), `triggers_replace` (a change replaces it) and a UUID `id`. `terraform_remote_state` stays refused.
- **`timestamp()`, `uuid()`, `bcrypt()` and `plantimestamp()` evaluate**, as in OpenTofu: unknown during plan (`plantimestamp()` is when the plan started) and known at apply, where `plantimestamp()` is still the plan's, from a saved plan too. They were refused as unsupported.

### Changed

- **Plans show nested blocks as blocks** (`+ rule {`, `+ timeouts {`, `+ inline_policy (known after apply)`), from the provider schema, as OpenTofu does, for objects created, read or deleted; an update or replacement still shows them as attributes holding a list of objects. Empty strings inside such objects are left out, as OpenTofu leaves them out.
- **Plan JSON's `configuration`** writes a single nested block as an object (`"timeouts": {...}`), leaves `dynamic` blocks out, gives each provider its `version_constraint`, and writes a module variable's `default` converted to its type, as `tofu show -json` does.
- **`oxid plan` (and `show`, `apply`'s preview) shows changes as OpenTofu 1.11.5 does**, checked line for line against `tofu plan`: in OpenTofu's order (the root first, then by module, data sources before resources, keys by number); the block header names the type and name only (`resource "null_resource" "x"` under `# module.a.null_resource.x will be created`); attributes sorted by name and padded as OpenTofu pads them; an update or replacement shows what changes plus `id`, `name` and `tags`, and counts the rest (`# (2 unchanged attributes hidden)`); `# forces replacement` after the opening brace of a map; why an object is deleted (`# (because null_resource.x is not in configuration)`, `module.a["k"]`, `index [2] is out of range for count`, `key ["b"] is not in for_each map`, `resource does not use count`, `x was moved to y, which is not in configuration`, ...), replaced (`will be replaced due to changes in replace_triggered_by`, `is tainted, so it must be replaced`) or read during apply (`# (config refers to values not yet known)`); a move with a change says `# (moved from x)`, one without shows the object; a forgotten object (`removed`) shows its attributes; strings holding JSON objects or lists show as `jsonencode(...)`, diffed inside; strings are quoted as Go quotes them (`"a\x01b"`); outputs known only in part show their known parts; the legend lists the symbols in OpenTofu's order. Deliberate differences: oxid's name for itself, nested blocks shown as attributes in an update or replacement (see above for creates, reads and deletes), and a change of marks only shows the attribute without OpenTofu's warning comment.
- **`oxid apply` prints `Apply complete!` only once every output evaluated**: an output that fails reports only its error, as in OpenTofu.
- **Plan JSON (`oxid plan --json`, `oxid show --json`) follows `tofu show -json`**: `resource_changes` in OpenTofu's order with `module_address`, `action_reason` (`delete_because_no_resource_config`, `replace_by_triggers`, `read_because_config_unknown`, ...) and `replace_paths`; resources of child modules nested in `planned_values` and the new `prior_state` (`child_modules`; its outputs are the stored ones with the values the plan knows), forgotten objects listed in `planned_values` without values, data sources read during the plan in `prior_state` instead of `resource_changes`; unknown values left out of objects (null in lists) instead of written as null, and `after_unknown` with OpenTofu's shape; outputs with their `type`, their prior value as `before`, and their known parts while partly unknown; `timestamp`; `configuration` with every module's `outputs`, reference lists as OpenTofu writes them (`null_resource.x.id` then `null_resource.x`, `module.c.o` then `module.c`, without `for` and splat variables), constants evaluated (`["a", 1]`) and function calls as `{}`, maps written `a = { ... }` as one expression (only nested blocks as lists of blocks), variables with their `type` and `required`, data sources with their `depends_on`, a root configuration in `provider_config` for every provider the root names or its resources use (inherited by modules), and empty sections left out. Deliberate differences: `applyable` and `complete` (Terraform's) are kept, there is no `relevant_attributes`, objects in `prior_state` have no `depends_on` (oxid keeps no dependencies in state), `schema_version` is 0, an unknown map or object attribute has no `{}` in `after_sensitive`, a mark inside a map or object marks the whole attribute there, `prior_state` holds only the targeted objects under `-target`, and a stored output's type in `prior_state` is guessed from its value (a set reads as a tuple).

- **A `for_each` whose keys are known but whose values are not known until apply plans**, as in OpenTofu (`for_each = { a = random_pet.p.id }`): each instance's `each.value` is read once its dependencies are applied. It was refused as not known until apply.
- **`count` and `for_each` over a resource or data source that has `count` or `for_each` expand by its instances' keys**, as in OpenTofu (`for_each = null_resource.a`, `for_each = data.local_file.f`, `count = length(null_resource.a)`, whose keys are known before its values); they were refused as not known until apply.
- **A null `default` with `nullable = false` is refused** when the configuration loads, as OpenTofu refuses it ("A null default value is not valid when nullable=false.").
- **A configuration without modules planned against state holding rows in modules plans their deletion**, as OpenTofu does for a removed module call (a row whose provider was configured in the removed module fails with "Provider configuration not present", as in OpenTofu). Plan, apply and destroy refused that. A root row that `import tfstate` stored at the address a module's resource of the same type and name now has (as v0.5.1 and earlier collapsed them) is not deleted: plan refuses, naming a `moved` block, `oxid state rm` and a targeted destroy as the ways out.
- **A saved plan is refused when a file a function read during the plan (`file()`, `templatefile()`, `filesha256()`, ...) changed since**, including one a `count` or `for_each` read, before anything is applied; and also when the configuration now expands other instances than the plan holds (it applied the planned ones it still found and skipped the rest).
- **`oxid drift` expands `count` and `for_each` as plan does** (the instances state holds where they wait for a data source): a `for_each` over a resource with no instances has none, where drift reported the whole resource as new.
- **Dynamically typed attributes keep their types** (azapi's `body`, `output`, `response_export_values`; `terraform_data`'s `input`, `output`, `triggers_replace`), as in OpenTofu: `tolist`, `toset` and `tomap` in the configuration reach the provider as such (they were sent as tuples and objects), unknown and null values keep their type, and state keeps every such value with its type. `terraform_data`'s planned `output` is an unknown of `input`'s type, and a change of type alone (`tolist` to `toset`) updates it (or replaces it, in `triggers_replace`); values stored by earlier builds without their type plan no change. `ignore_changes` paths into a dynamic value follow OpenTofu (`body.properties.a` keeps that part; a string index `body["properties"]` into an object keeps the whole object). `oxid query` and `state history --json` show such values as stored, with oxid's type wrapper (`{"\u0000oxid:typed": [type, value]}`). The plan shows maps and objects inside them as objects (unquoted keys, as OpenTofu), plan JSON gives an unknown one its type's `after_sensitive` shape (`[]` or `{}`), and `oxid state export` writes every one in Terraform's `{"value", "type"}` form, also those an earlier version stored without their type. `replace_triggered_by` attributes and `ignore_changes` paths inside a dynamic value (`body.properties`) are found.
- **Replacing `count` with `for_each` deletes `x[0]` and creates `x["0"]`**, as OpenTofu plans it; 0.6.0 moved the object (an implied move meant for rows that oxid before 0.5 imported with unquoted numeric `for_each` keys). Plan warns of the possible move and names `oxid state mv`; add a `moved` block (`from = x[0]`, `to = x["0"]`) to keep the object, as in OpenTofu. An imported row stored as `x[1]` (as oxid before 0.5 imported numeric `for_each` keys) is not deleted while `x["1"]` is configured: plan refuses and names the `moved` block, `oxid state mv` and a targeted apply.
- **`validation` and `precondition` error messages are evaluated** (`error_message = "got ${var.x}"`), as in OpenTofu; they were printed as written. A message that refers to a sensitive value is not shown.

### Fixed

- **A child module variable `validation` that reads a value not known until apply** (security-group's `ingress_rules` over `module.vpc.vpc_cidr_block`) is skipped until the value is known, as OpenTofu skips it; apply refused it before creating anything.
- **`dynamic` blocks that make no blocks for an attribute written as blocks leave it unset**, as in OpenTofu (terraform-aws-modules/vpc's `aws_default_route_table.route` and `aws_default_security_group.ingress`); oxid sent an empty list, which asks the provider to remove every route or rule.
- **`depends_on = [var.x]` and `[local.y]`** wait for what the variable or local reads, as in OpenTofu (terraform-google-modules/network's `routes` module has `depends_on = [var.module_depends_on]`); they were refused as undeclared resources.

- **A root row that may be one an earlier oxid collapsed from a module is deleted only by a `-target` naming exactly its address** (`-target='x[0]'`); `-target=x` deleted it too. As for the `count`-to-`for_each` refusal.
- **`oxid init` shows why a provider could not be installed** (`no available releases match the given constraints`); it printed only the provider's name.
- **Parts `ignore_changes` keeps are sent to the provider as stored**, in the configuration too, as OpenTofu's `processIgnoreChanges` does: a replacement keeps them (it took the configuration's values).
- **`oxid apply` with no changes prints `Apply complete! Resources: 0 added, 0 changed, 0 destroyed.`**, and apply lists outputs by name, as OpenTofu does (they were in configuration order).
- **`oxid state export` and `state show` read the built-in provider's schema**: `terraform_data` rows were exported with a warning that its schema could not be loaded.
- **`~` strip markers in heredocs and `.tf.json` strings trim only the line next to them**, as in OpenTofu (`<<EOT` with `%{ if c ~}` followed by an indented line keeps the indentation); they trimmed every adjacent whitespace character, newlines included, which is right only in quoted strings.

## v0.6.0 (2026-12-17)

Oxid 0.6.0 makes the engine easier to hand to an agent and much closer to OpenTofu in how it evaluates configurations. What's new:

- **For agents.** Each run records the agent that ran it (`OXID_AGENT_ID`, in `runs.agent_id`) and why a failed or refused run stopped (`runs.error_code`: `lock_held`, `plan_stale`, ...). `oxid query --schema` lists the tables and columns a query can read. A stale plan's error gives the exact command to plan again, and a refused apply no longer prints the plan first. Read-only commands (`state list`, `state show`, `query`, `history`) now report a crashed run and the operations it left unsaved.
- **Saved plans and variables.** `oxid plan -out=tfplan`, then `oxid apply tfplan` applies exactly that plan, or refuses if anything it was made from changed. `-var` and `-var-file` work as in Terraform.
- **OpenTofu's functions.** Every OpenTofu 1.11.5 built-in function is recognised, and each is checked against `tofu console` on a committed corpus of 1914 cases. What oxid cannot reproduce yet (`templatefile`, `templatestring`, `timestamp`, `uuid`, `bcrypt`, `plantimestamp`, `base64gzip` and a few argument forms) is refused as unsupported, never computed differently.
- **Typed values.** Configuration values, expressions, functions and everything sent to and read from providers now use cty's types, as OpenTofu does: numbers keep their precision, sets are sets, a value of the wrong type is refused with OpenTofu's message, and whether a value is sensitive is decided by the marks it carries.
- **Moving back.** `oxid state export -out=terraform.tfstate` writes the state as a Terraform state file that OpenTofu then plans with no changes (checked with OpenTofu 1.11.5).
- **Security.** Many ways a secret could show in an error, a provider message, a log line, an output, state or `oxid query` are closed; PostgreSQL TLS is verified by default; official HashiCorp providers must be signed with HashiCorp's own key; state and log files are created owner-only.

Modules are not supported yet: they are coming in 0.7. This release parses them and keeps resources imported from a modular Terraform state at their module addresses, but a configuration with `module` blocks is still refused.

### Upgrading from 0.5.x

- **Existing state works as is.** The state migration (8: `runs.agent_id`, `runs.error_code`, `resource_history.stored_masked`) runs automatically the first time 0.6.0 opens a SQLite or PostgreSQL state. Upgrade every oxid that uses a state together: an older version refuses the migrated database.
- **State imported by 0.5.x from a Terraform state with modules** collapsed copies of one resource in several modules into one root row, and cannot be repaired in place: re-import it into a new workspace (`oxid workspace new <name>`, then `oxid import tfstate`).
- **Plans saved by 0.5.x are refused.** Run `oxid plan -out` again.
- **Sensitivity records are refreshed.** For some resources saved by earlier versions, `oxid plan` prints one note that their saved sensitivity records will be refreshed on the next apply (no change to infrastructure); the plan still says "No changes". A value that the leak fixes now find sensitive is shown as an in-place update of its saved marks: applying it saves only the marks, with no change to infrastructure.
- **Run `oxid plan` and `oxid apply` once after upgrading**, so state saved before the leak fixes gets precise marks. Until then, `oxid query` redacts those rows by the marks they were saved with, so a value only 0.6.0 finds sensitive still reads in plain text there (and in their history rows). `oxid state export` works out the marks from the configuration and the provider schemas itself, so it does not need that apply first.
- **Stricter value checks.** Values are converted to the type the provider schema or a variable declares, as OpenTofu converts them, so a configuration that worked only because earlier versions converted values silently now fails before any provider call, with OpenTofu's message: a bool where a number is required (`Inappropriate value for attribute "port": a number is required.`), a single value for a list, an object missing attributes its type requires, a list used as a `for_each` (wrap it in `toset(...)`), a map attribute written as a block (`tags { Name = "x" }`). Also refused now: input values (`.tfvars`, `TF_VAR_*`, `-var`) that are not constants (function calls, references), `sensitive` set to anything but a constant bool (it was taken as false), duplicate declarations and override files (`override.tf`). `plan -out` now needs `.terraform.lock.hcl` (run `oxid init`). See Changed and Fixed for the full list.
- **PostgreSQL:** a server that is not local is now connected with `sslmode=verify-full`, unless the URL or `PGSSLMODE` sets `sslmode`. A server without TLS, or with a certificate not signed by a public CA (such as Amazon RDS, Cloud SQL or a self-signed one), needs `sslrootcert=<CA bundle file>` in the URL, or `sslmode=require`. If you use `oxid state setup-query-role`, re-run it: `oxid query` refuses to run until it has.
- **Providers:** official `hashicorp/*` providers already in the cache are downloaded and verified again once, so the first run after upgrading needs network access.
- **Scripts:** `oxid output -json NAME` now prints only the value, as Terraform does.

### Added

- **`oxid query --schema`** lists the tables a query can read and their columns (`-f json`: `{table: [column, ...]}`), on SQLite and PostgreSQL (there, once `oxid state setup-query-role` has run). A query naming a column that does not exist now gets the columns of the tables it names, and one naming a missing table the list of tables. On SQLite, `SELECT name FROM sqlite_master` lists every table (it returned "No results."). docs/state-and-safety.md gains a reference of the state schema, including what `resources.version` means (a row version that starts at the workspace's `serial + 1`, not a count of changes).
- **`runs` records the agent and why a run stopped** (state migration 8, both backends): `runs.agent_id` holds `OXID_AGENT_ID` whenever it is set, and `runs.error_code` the reason a run failed or was refused. An `apply` refused before it changed anything (a held lock, a busy SQLite database, a stale plan, a saved plan made from something that changed, journaled operations at an address it creates) is now recorded as a run with status `refused` and its code (`lock_held`, `state_busy`, `plan_stale`, `saved_plan_mismatch`, `pending_operations`). Refused runs never count as runs where oxid asks whether a workspace has run. **Upgrade every oxid that uses a state together**: an older version refuses the migrated database. On PostgreSQL the migration adds the new columns to the `oxid query` views, keeping the query role's grants.
- **A targeted plan names the dependents it leaves stale.** When `-target` updates or replaces a resource that resources outside the targets read (`triggers = { a = x.id }`), `plan` and `apply` list them: they keep values computed from the old object until they are planned too.
- **`oxid init` hints at `.gitignore`.** In a git repository that does not ignore `.oxid/`, it prints one line saying to add `.oxid/`, `tfplan` and `*.tfplan` to `.gitignore` (the state and saved plans hold secrets). It writes nothing.
- **`oxid state export [-out=FILE]` writes the workspace's state as a Terraform state file** (format version 4), so Terraform or OpenTofu can take it over: `oxid state export -out=terraform.tfstate`, then `tofu init` and `tofu plan` show no changes (checked with OpenTofu 1.11.5; Terraform 1.5.7 plans marks-only updates, see Fixed). It carries the workspace's lineage and serial, resources with their full provider address (aliases included), `count`/`for_each` keys, schema version, attributes, provider private data and `"status": "tainted"`, the configuration's sensitive marks as cty paths, and root outputs with their type. Like Terraform state, the file holds sensitive values in plain text (on PostgreSQL, sensitive outputs are decrypted with `OXID_STATE_ENCRYPTION_KEY`); `-out` writes it owner-only (0600). It reads under the workspace lock (no apply that changes resources writes in between) and refuses, writing nothing, while operations were started but never saved, for a sensitive output it cannot decrypt, and for rows it cannot write faithfully (without a provider or recorded schema version, in another status than created or tainted, or whose address disagrees with the row's module, mode, type or name); it warns about `.oxid/errored-*.json` files. `sensitive_attributes` holds the marks the configuration gives, worked out from the configuration as plan does, and those the resource's own provider schema gives, as OpenTofu 1.11 saves them, each as the cty path the schema gives it (blocks, list block elements, map keys); outputs are sensitive as the configuration declares them. It loads the schemas from the provider versions locked in `.terraform.lock.hcl`, never downloading. `-out` never replaces an existing file (it may be the Terraform state oxid imported from). Not written: `dependencies` and `create_before_destroy` (oxid does not store them; Terraform writes them at its next apply). Output types are not stored: list and map outputs get the tuple and object types of expressions, so an output that is a list or map attribute is planned as an output change; export names such outputs in a warning. See "Moving back to Terraform or OpenTofu" in docs/commands.md.
- **`oxid apply <planfile>` applies a plan saved by `oxid plan -out`**, exactly as saved: no new plan and no prompt, as in Terraform. It is refused, changing nothing, if anything the plan was made from has changed since: the state rows of what it changes or reads (applying a plan that changes resources twice is refused), the configuration files, any variable value, `.terraform.lock.hcl`, the selected workspace or the oxid version. Unlike Terraform, the file does not carry the configuration and variable values: run apply from the same checkout with the same variables. `plan -out` now needs `.terraform.lock.hcl` (run `oxid init`). Values unknown at plan time are filled in by the provider, and each apply-time provider plan must agree with the saved one. The file carries a SHA-256 of its contents, so a damaged or edited file is refused by `apply` and `show` (integrity only: whoever can write the file can recompute it). `-target` with a saved plan, and saved destroy plans, are refused. See "Saved plans" in docs/commands.md.

- **State keeps resources in modules at their module addresses** (`module.a.aws_s3_bucket.b`, `module.a[0]…`, `module.a["k"].module.b…`, data sources too), as the first step of module support. `import tfstate`, `init` (importing `terraform.tfstate`) and `sync` store each module instance's copy as its own row with its module path (up to v0.5.1 they collapsed copies in several modules into one root row); `sync` removes module rows the file no longer has; `state export` writes them back with their `module`, and OpenTofu 1.11.5 plans no changes with the result (Terraform 1.5.7 plans marks-only updates of resources with sensitive attributes, see Fixed). A provider configured in a child module (`module.x.provider["…"]`) is stored and exported as written. `oxid state mv` and `oxid state rm` take module addresses, and a module instance (`oxid state mv module.a module.b`, `oxid state rm module.a[0]`) covers every row in it, including the modules it calls (`module.a` is the instance without a key, not `module.a[0]`; the error names the instances there are): every source and destination row is locked (waiting up to `-lock-timeout`), and a move or removal is one transaction, so it changes all rows or none; both refuse while operations started at a source address were never saved. `state list --filter module=PATH` now finds them (it matches the path exactly, not the modules inside it). Configurations with `module` blocks are still refused, so these rows cannot be planned yet: `plan`, `apply` and `destroy` refuse, changing nothing, when they would delete a row in a module (a configuration without modules planned against such state), and name those rows; `oxid state rm` stops tracking them. **State imported from a modular Terraform state by v0.5.1 or earlier cannot be repaired in place** (copies of one name in several modules collapsed into one root row): `import tfstate` of such a state into that workspace is refused when a root row holds the same type and `id` as a module resource, since both would track one object; re-import into a new workspace (`oxid workspace new <name>`, then `oxid import tfstate`). `sync` replaces such a root row with the file's own and adds the module rows.
- **The configuration language modules use is parsed**, as the next step of module support. Module calls with local sources (`./x`, `../x`) load into a tree, recursively, with `count`, `for_each`, `depends_on`, `providers` and inputs; a cycle between modules, nesting deeper than 64, a missing directory and a `version` on a local path are errors naming the call (`module.a.module.b: ...`), and only the root reads `.tfvars`, `TF_VAR_*` and `-var`. Configurations with `module` blocks are still refused. `dynamic` blocks, template directives (`%{ if }`, `%{ for }`), argument expansion (`f(list...)`), `moved` and `removed` blocks, `precondition`/`postcondition` and `replace_triggered_by` in `lifecycle`, and nested `ignore_changes` paths (`a[0].b`) now parse in `.tf` and `.tf.json`, and are still refused ("not supported yet") when the configuration is loaded, until oxid runs them. `terraform { provider_meta "..." {} }` is now accepted (its values are not sent to providers; they only feed a provider's User-Agent), with a warning that it is ignored, and `configuration_aliases` is read. Not supported and named in the error: variables or locals in a module's `source` or `version` (OpenTofu 1.8's early evaluation), `lifecycle` and `_` blocks in module calls, `labels` in a `dynamic` block, and `dynamic` blocks generating `lifecycle`, `provisioner` or `connection`. Two module calls with one name are refused ("Duplicate module call"), and so are a block and an argument of one name in one body (one silently replaced the other; in `.tf.json`, write same-named static blocks under `dynamic` too) and a second `lifecycle` block in a resource (it replaced the first). In `.tf.json`, a `dynamic` block inside a nested block (`"features": {"dynamic": {"x": {"for_each": ..., "content": {...}}}}`) is refused: without the provider schema it was sent as an argument, and dropped for providers. Other `dynamic` keys (`"dynamic": "strict"`) are ordinary map keys. In `.tf` files, `depends_on = [aws_instance.x.0]` (the legacy index form) now means instance 0, like `aws_instance.x[0]` (it meant the whole resource); either form waits for the whole resource when it has no such instance, where before an index naming no instance waited for nothing. Map keys in `.tfvars.json` are taken literally (a key holding `${` or `%{` was read as a template).
- **Every OpenTofu 1.11.5 built-in function** (121, each also as `core::<name>`), as the next step of module support. New: `abs`, `abspath`, `base64decode`, `base64encode`, `base64gunzip`, `base64sha256`, `base64sha512`, `basename`, `bcrypt`, `ceil`, `chomp`, `chunklist`, `cidrcontains`, `cidrsubnets`, `coalescelist`, `csvdecode`, `dirname`, `ephemeralasnull`, `file`, `filebase64`, `filebase64sha256`, `filebase64sha512`, `fileexists`, `filemd5`, `fileset`, `filesha1`, `filesha256`, `filesha512`, `floor`, `formatdate`, `formatlist`, `indent`, `index`, `log`, `matchkeys`, `md5`, `parseint`, `pathexpand`, `plantimestamp`, `pow`, `range`, `rsadecrypt`, `setintersection`, `setproduct`, `setsubtract`, `setunion`, `sha1`, `sha256`, `sha512`, `signum`, `sort`, `strrev`, `textdecodebase64`, `textencodebase64`, `timeadd`, `timecmp`, `timestamp`, `title`, `transpose`, `trimprefix`, `trimsuffix`, `urldecode`, `urlencode`, `uuid`, `uuidv5`, `yamldecode` and `yamlencode`; `format` gains flags, width, precision, `[n]` argument indexes and `%b %o %x %X %e %E %g %G`; `cidrhost`, `cidrsubnet` and `cidrnetmask` take IPv6 (and OpenTofu's negative and zero-padded numbers). File functions read paths relative to the working directory, as OpenTofu does. Each is checked against `tofu console` on a committed corpus of 1914 cases (`tests/fixtures/functions/`, regenerated by `scripts/gen-function-corpus.py`). Refused as unsupported (never a different value): `base64gzip` (Go's gzip bytes cannot be reproduced), `textencodebase64`/`textdecodebase64` encodings other than UTF-8, UTF-16(BE/LE) and ISO-8859-1, `rsadecrypt` with an OpenSSH-format key, `yamlencode` of characters past U+FFFF, `log` other than `log(1, b)` and `log(b, b)` and `pow` other than whole and half powers, and whole powers whose result is infinite or subnormal or whose base is 0, infinite or subnormal with a negative power (Go's float routines are not reproduced), `templatefile` and `templatestring` (module evaluation, next), and `timestamp`, `uuid`, `bcrypt` and `plantimestamp` until the engine supplies the plan/apply phase (then the first three are unknown during plan and `plantimestamp` is the plan's start time, as in OpenTofu).
- **`-var NAME=VALUE` and `-var-file FILE`** (both repeatable, with one dash or two). They override `terraform.tfvars`, `*.auto.tfvars` and `TF_VAR_*`, and a later one overrides an earlier one, as in Terraform. A list, map, object, tuple or `any` variable takes an HCL value (`-var 'ids=["a","b"]'`); a `-var` for an undeclared variable is an error.
- **CI runs the PostgreSQL tests.** The test job starts a `postgres:16` service and runs `cargo test --all-features` against it. Before, CI had no Postgres and those tests returned early and reported "ok". Under CI (`CI` set) an unset `OXID_TEST_PG_URL` now fails them; locally they still skip, printing `skipped: OXID_TEST_PG_URL unset`. The Docker test gives `docker info` 10 seconds instead of hanging while the daemon is down.

### Security

- **`plan --json` wrote input values of variables, secrets included, as their defaults.** `configuration.root_module.variables.<name>.default` held the value given by `-var`, `.tfvars` or `TF_VAR_*` (`"db_password": {"default": "<secret>", "sensitive": true}`) instead of the default the configuration declares. It now holds the declared default only, and nothing for a variable without one, as in Terraform and OpenTofu. Also in 0.5.x; plans saved with `-out` by earlier versions (and `show --json` of them) still hold the value. `variables.<name>.value` keeps the values given, as Terraform's plan JSON does.
- **Secrets no longer show in errors, provider messages or log lines** (the `--log-file` file included). Each of these quoted a secret, or a value derived from one:
  - an evaluation error from an expression reading a sensitive variable, `sensitive(...)`, a local built from one, a sensitive data source attribute, or a resource attribute holding a secret (`tonumber(strrev(var.pw))`, `file(upper(var.pw))`, `{a = 1}[upper(var.pw)]`, `tonumber(null_resource.a.triggers.y)` where `y = sensitive(...)` or `upper(var.pw)`), and of `each.value` / `count.index` of a sensitive `for_each` / `count`. Such errors now say only that a sensitive value is involved; whether one is involved is decided by the same marks that mask the plan;
  - an error quoting a secret through a map key written as an expression (`keys({(lower(var.pw)) = 1})`), a validation or precondition `condition` that is not a bool, or the map key path of a sensitive variable from `.tfvars`, `TF_VAR_*` or `-var` that does not convert to its type ("The given value is not suitable for var.pw, which is sensitive: a number is required"). Input values must now be constants, as in OpenTofu ("Function calls not allowed", "Variables not allowed"), and a sensitive one that fails to parse or evaluate is not echoed ("source code not available");
  - `count` and `for_each` errors: they are now OpenTofu's for each kind of unsuitable value (a negative or fractional `count`, a null or wrongly typed `for_each`, ""for_each" sets must not contain null values"), and none shows the value;
  - a provider message quoting a configuration value derived from a secret (`file_permission = upper(var.pw)`, in the local provider's "bad mode for file") while validating or planning a new object, which became a run secret only once the object was planned;
  - an error reading a value derived from a provider-sensitive attribute and stored in another resource (`triggers = { a = upper(random_password.p.result) }`, or a sensitive data source's content), at plan and apply;
  - a provider-sensitive attribute created by the same apply (`random_password.p.result`), shown by an error reading it, in an output or through a local, since only values stored before the run were known as secrets.

  Provider diagnostics and forwarded provider log lines are now masked with the marked values of every resource, data source, provider configuration and state read, the values of untyped sensitive variables and `sensitive("...")`, and the sensitive attributes the apply creates; the values are known as secrets before any provider sees them. Schema-sensitive attributes spread through the configuration's marks as they do for the plan display.
- **Sensitive marks are no longer dropped on the way to outputs, state and addresses.** Each of these let a secret print in plans, outputs or state, or become part of a resource address:
  - `sensitive` other than a literal `true` (`sensitive = "true"`, `(true)`, `!false`, `1 == 1`, `"sensitive": "true"` in `.tf.json`) left a variable or output unmarked. It is now a constant expression converted to bool, as in OpenTofu, and anything else (a reference, a function call, a value that is not a bool) is an error;
  - `nonsensitive({a = var.pw})` unmarked the nested secret; as in OpenTofu it now removes only the mark on the value itself, and such an output is refused ("Output refers to sensitive values"). `nonsensitive()` of a value `ignore_changes` keeps read its inner marks from the configuration instead of state, and `nonsensitive(resource.attr)` dropped the marks the attribute's configuration gives when the provider schema also marked it; both now stay marked;
  - `ignore_changes` dropped the marks of the sensitive value it kept from the prior object, so its dependents and outputs showed the secret at plan and in every command after apply. The stored marks now stay: the plan shows "No changes", dependents are masked, and an output of it must be declared sensitive;
  - `for` expressions: a condition on the key (`[for k, v in merge({a = var.pw}, var.extra) : var.pw if k == "z"]`) was taken to leave out every entry; a `for` variable named `var` (`[for var in ... : nonsensitive(var)]`) was read as the variables' root; a `for` variable shadowed the roots of another resource's configuration (`nonsensitive(null_resource.q.triggers)` printed the `var.pw` in `q`'s `sensitive({...})` triggers); and a grouping `for` (`{ for k in l : "g" => ["x", var.pw]... }`) was marked as a map of values, so `local.g["g"][0]` printed the secret;
  - `element` and `reverse` used the length of a list known only from a saved mark, so they could read an unmarked position; `one(...)` now marks its whole result, as OpenTofu does;
  - splats: over values that are a list in one case and an object in another (through an index by a variable, `element`, `try` or a `for`), over a map from `zipmap`, over a map whose keys are not known (built by a `for`, with a computed key, or a `for_each` resource's instances), and over a resource without `count`/`for_each` (`null_resource.a[*].triggers.v`, `.*.`, `one(...)`) each read marks at the wrong level and printed a sensitive value. As in OpenTofu, a splat over a value that is not a list (a map, a single resource) now takes the value itself as its only element, `zipmap` gives a map, and marks of a list beside an object or map mark the whole value;
  - `oxid drift` expanded `for_each` itself and accepted a list (`for_each = [var.pw]`, which `plan` refuses), printing `null_resource.a["<secret>"]`. It now expands `for_each` as `plan` does;
  - `state export` with a configuration wrote only the marks the configuration gives, dropping stored ones (a value `ignore_changes` kept, and what was made from it), so OpenTofu then showed the value. Stored marks are now always written, plus the configuration's.
- **`oxid query` showed secrets.** It returned what is stored: passwords and keys in `resources.attributes_json`, unmasked history rows written before 0.5.0, the intent journal's planned objects, provider private data and (on SQLite) sensitive outputs; on PostgreSQL the "read-only" query role could read all of them. It now reads redacted copies under the same table names, on both backends: each top-level attribute a `sensitive_attrs` mark points into (the whole attribute, so all of `tags` when only `tags["token"]` is sensitive) and each sensitive output reads `"(sensitive value)"`, and `resources.private` and `pending_ops.planned_json` read NULL. A history row of a resource no longer in state shows only its `id` (rows written before 0.5.0 were not masked). On SQLite the query runs on a separate in-memory database holding redacted copies of the tables it names (made per query, from one snapshot), so the state file is out of its reach. On PostgreSQL naming the real tables (`<schema>.resources`) is refused. On PostgreSQL `oxid state setup-query-role` now creates views in a `<schema>_redacted` schema, grants the role those and revokes its access to the tables; **re-run it after upgrading**: until then `oxid query` refuses to run. A resource added with `oxid import resource` is now saved with the provider schema's sensitive marks (it had none, so its secrets showed in `oxid query` and its history); one imported by an earlier version gets them at its next `apply`. Out of scope: anyone who can read `.oxid/oxid.db`, log in as oxid's database user, or read the server's backups still sees the plain values, as with Terraform state.
- **PostgreSQL TLS was not verified.** oxid connected with sqlx's default `sslmode=prefer`, which falls back to plain text and accepts any certificate, so anyone on the network path could read the state, the login and `OXID_STATE_ENCRYPTION_KEY`. For a server that is not local, oxid now uses `sslmode=verify-full` unless the URL (or a valid `PGSSLMODE`) sets `sslmode`. **This can stop a connection that worked**: a server without TLS, or one whose certificate is not signed by a public CA (Amazon RDS, Cloud SQL, Azure, self-signed). Add `sslrootcert=<CA bundle file>` to the URL (preferred), or set `sslmode=require` (encrypted, unverified) explicitly. `localhost`, loopback addresses and unix sockets are unchanged. An explicit `sslmode` weaker than `verify-full` is honoured, with a warning for any server that is not local, saying whether the mode came from the URL or `PGSSLMODE`. `OXID_QUERY_DATABASE_URL` gets the same default.
- **Provider downloads trusted the registry too far.** Signatures were checked against keys from the registry being checked, so a compromised registry could send its own key with a matching signature. Official `hashicorp/*` providers from registry.terraform.io must now be signed with HashiCorp's release key built into oxid (`C874 011F 0AB4 0511 0D02 1055 3436 5D94 72D7 468F`, from hashicorp.com/security), as Terraform does. Other providers keep the old check against the keys their registry sends, and oxid now prints a note saying so when it installs one. If HashiCorp ever signs with a different key, installing new `hashicorp/*` providers fails until oxid is updated (already-locked versions keep working). Only the key's current signing subkey (`374E C75B 4859 1360 4A83 1CC7 C820 C6D5 CD27 AB87`) is accepted, not its expired or encryption-only subkeys. An official provider already in the cache from an earlier version (verified against the registry's key) is downloaded and verified again once, so the first run after upgrading needs network access. A registry could also install a different provider archive than the one asked for: the archive was matched to its signed `SHA256SUMS` line by the file name the registry gave, so a hostile registry could serve another version or platform of a genuinely signed provider. The file name must now be `terraform-provider-<type>_<version>_<os>_<arch>.zip` (any case) for the requested version and this machine's platform. Terraform does not check this name: a private registry that serves archives under other names is now refused.
- **State and log files were created readable by other users.** `.oxid/oxid.db` (and its `-wal`/`-shm` files), the `--log-file` file and the directories oxid creates for them followed the umask, usually 0644/0755, so another user on a shared host or CI runner could read the state's secrets. On Unix they are now created owner-only: files 0600, directories (`.oxid`, `.oxid/providers`, a missing log directory) 0700. Existing files and directories are left as they are; oxid warns when the state database or log file is readable by others (`chmod 600` it). Saved plans (`-out`) and errored-objects files were already 0600.

### Changed

- **Sensitivity is decided from values, as in OpenTofu** (design 0003, step 5). The analysis that predicted it from the configuration is gone: refusing an output, refusing a `for_each`, the marks saved with an object and written by `state export`, the errors that hide their text and the values that mask provider messages all read the marks values carry. Differences, each now OpenTofu's:
  - `tostring`, `tonumber`, `tobool`, `tolist`, `toset` and `tomap` of a sensitive value not known yet are not sensitive during plan, so an output of `tostring(random_password.p.result)` for a new password is refused by `apply` instead of by `plan`. `apply` evaluates every output before it shows or stores any, so a refused or failing output leaves the others as they were. The marks saved with an object are those of the values `apply` applies, so such a value is still saved marked;
  - marks inside a sensitive value are saved too (`sensitive(["p", var.pw])` saves `input` and `input[1]`, as OpenTofu's `sensitive_attributes` does), so `nonsensitive` of it keeps the inner mark. An unchanged object saved by an earlier version with marks in a less precise form (only the outer mark, or a whole attribute where only part is sensitive, as a `for` over `{ a = var.pw, b = "z" }` saved it) plans "No changes" (`--detailed-exitcode` exits 0), with a note that its saved sensitivity records will be refreshed; the next `apply` saves the precise marks without a provider call. Marks are only made precise this way (each stored mark covers or lies inside a new one, and each new one a stored one): a value that becomes sensitive, or an attribute no longer marked at all, is still shown as an in-place update, as in OpenTofu. This applies also to rows 0.5.0 pre-releases saved with whole-attribute marks, which planned one such update before. A value `ignore_changes` keeps marked whole keeps every part marked under `nonsensitive` (an earlier version may have folded marks inside it into the whole one), as before;
  - a `for_each` over a sensitive resource attribute is refused as not known until apply, as any `for_each` over a resource attribute is (it was named sensitive first);
  - an error is hidden whenever its expression read a value holding a sensitive part, also an object or list holding one (an "Unsupported attribute" read through a resource object that holds a sensitive value), and inside `sensitive(...)`;
  - `oxid state export` evaluates each instance's configuration against the state to find the marks it gives, and writes nothing when one fails to evaluate.
- **A stale plan's error names the exact command to plan again**, with the same `-target`s and plan file: `oxid plan -target=time_sleep.gateway -out=gateway.plan`, then `oxid apply gateway.plan`, or the same `oxid apply ... -auto-approve` line, to run with the same `-var`, `-var-file`, `-c` and `-w` options (it said "Run `oxid plan -out` again", which for `apply -auto-approve` made a plan file and applied nothing, and dropped the targets). It also says to pull first: a plan made from a checkout older than the change that made the plan stale would revert that change. Saved plans record their targets for this.
- **A refused apply no longer prints the plan first.** `apply -auto-approve` and `apply <planfile>` show the plan once the locks are taken and the row versions are checked; a lock refusal, or a plan whose resources changed since, prints only the refusal (a change found later, in a resource the plan only reads, is still reported after the plan). `apply` with a prompt still shows the plan before asking.
- **The `-target` warning is one line** ("only the targeted resources and what they depend on are planned"), unless it lists left-out dependents. It no longer calls targeting exceptional: per-resource targeting is how several runs or agents work on one state.
- **A crashed run keeps `completed_at` empty.** It was set to when the next command noticed the dead process, which made durations wrong.
- **`install.sh` installs without sudo where it can**: to `INSTALL_DIR` when set, else `/usr/local/bin` when writable, else `~/.local/bin` (created if missing), saying so when that directory is not on `PATH`. sudo is used only for an `INSTALL_DIR` the user cannot write.
- **State addresses are parsed strictly.** `state mv`, `apply`'s implied moves (`x` to `x[0]` when `count` is added) and `state export` now need an address oxid reads back: a resource whose name is not an identifier (possible only from YAML configurations) or whose key holds `"]` is refused there instead of being written wrongly. `state rm` writes a `delete` history row for each row it removes.
- **`oxid output -json NAME` prints only the value**, as `terraform output -json NAME` does (before, `{"sensitive", "type", "value"}`). `oxid output -json` without a name still lists every output with its sensitivity, type and value. Scripts that read `.value` from the single-output form must read the whole document instead.
- **Saved plans now hold sensitive values**, as Terraform's do, since `oxid apply <planfile>` needs them; before, `plan -out` left them out. The file is still written owner-only (0600); treat it as a secret. `oxid show` masks them; `oxid show -json`, like `plan -json`, includes them. Plan files written by earlier versions are refused by `show` and `apply` (re-run `oxid plan -out`).

- **Resource, data source and provider arguments are converted to the provider schema's types as OpenTofu converts them, and a value that does not convert is an error before any provider call.** The error is OpenTofu's: `aws_x.y: invalid configuration: Inappropriate value for attribute "port": a number is required.` (an attribute inside a nested block is named by its dotted path, `rule.port`). Before, oxid converted leniently and sent the rest as it was, so the provider failed with its own message, or accepted a value OpenTofu refuses. Configurations that relied on that leniency now fail, as they do in OpenTofu:
  - a bool for a number or a number for a bool (`true` was sent as `1`, `0` as `false`), a string that is not a number for a number, and a single value for a list (`42` was sent as `"42"`);
  - an object written with attribute syntax (`ingress = [{ from_port = 80 }]`) must give every attribute of its type (`element 0: attribute "to_port" is required`); unset ones were sent as null. Blocks written for such an attribute (`ingress { from_port = 80 }`) still leave the rest null, as OpenTofu's "blocktoattr" does, unless the schema has a type the old provider SDK could not make (a nested attribute, an object, a tuple, a map of objects, a collection of collections of non-primitive types), where OpenTofu refuses them too. An argument such a block's element type lacks is "Unsupported argument". Any other block written for an attribute (`tags { Name = "x" }`) is "Unsupported block type", and a block type set with `=` (`timeouts = { ... }`) is "Unsupported argument"; a single block written twice is "Duplicate timeouts block". A labelled nested block (`rule "k" { ... }`, for map-nested blocks) is refused as not supported yet; it was sent without its label, and a map-nested block written without one is OpenTofu's "Missing key for rule". Provider blocks are decoded the same way, as OpenTofu decodes them;
  - in `.tf.json` an attribute's value is always the value, as OpenTofu reads it there: one object for a list of objects is "list of object required" (it was taken as a block), and a list of objects must give every attribute. A single nested block may be given as a list of none or one, a map block's label may hold a list of one body, a null single, list or set block is no block, a null body under a map block's label is no block, a null in a list of bodies is an empty block, and `{}`, `[]` or null for a map block is "Missing block label";
  - a protocol 6 nested attribute must give its required attributes (`attribute "value" is required`); optional and computed ones may be left out;
  - a set-typed argument is sent as a set: duplicates removed and in cty's order. A string converted to a number keeps every digit (`"123456789012345678901234567890"` was rounded to a float). An unset `GROUP` nested block is sent as an empty block, not null.

- **Expressions are evaluated with types, as OpenTofu evaluates them** (design 0003, step 3). Values that differ from before, each now OpenTofu's:
  - a conditional converts both results to one type: `true ? 1 : "a"` is `"1"`, `true ? [1] : ["a"]` is `["1"]`, and a literal `null` takes the other result's type; an ordinary error in the result not chosen is no longer an error (`length(var.l) > 0 ? var.l[0] : "none"`), while an invalid or undeclared reference there still is (as in OpenTofu);
  - a set is a set: `for` over a set binds the element as both key and value (`[for k, v in toset(["b", "a"]) : k]` is `["a", "b"]`, not `[0, 1]`), indexing a set (`var.set[0]`) is an error, and a set or `list(...)` variable never equals a tuple literal (`var.ln == [1, 2]` is false, as `list` and `tuple` differ);
  - a conditional or `coalesce()` of a list and a set is a list (OpenTofu unifies them so), so as a `for_each` it is refused as a list now, where before it was taken as a set; the `for_each` error names the type as OpenTofu does (`list of string`, `set containing type number`), and an empty set of unknown element type (`toset([])`) is an empty `for_each`;
  - a splat on any expression (`[x][*]`, `local.l[*].a`), and over a null `list(...)` value is the error "Splat of null value"; a splat over a `for_each` resource (`null_resource.fe[*].id`) is an error, since its value is an object of instances;
  - `try()` whose first successful argument is not wholly known is unknown, as in OpenTofu; `coalesce()` of arguments whose types unify only to dynamic (a `null` beside a list) returns the first non-null one with its own type;
  - variable type errors use OpenTofu's messages (`bool required, but have number`, `attribute "name" is required`).
- **Numbers keep their precision instead of being refused.** `1 / 3`, `0.3 - 0.1`, `length(x) / 3`, `ceil(length(x) / 3)`, `18446744073709551615 + 1`, `1e21 + 1`, `0 * -1` (`-0`) and `tonumber("1e-400")` now give OpenTofu's values (512-bit numbers for literals, 64-bit for `length()` and `count.index`, as go-cty). A number a JSON number cannot hold is written as the string of its digits where oxid keeps JSON (plans, configuration sent to the provider), and read back as that number where a number is expected. `1 / 0` is `+Inf` (as in OpenTofu) rather than an error. A number passed through a function keeps its precision (`element([length(x)], 0) / 3`); `format`, `formatlist` and `yamlencode` refuse such a number, and `-0`, as an argument ("not supported yet"), where they would print it differently.
- **Built-in functions run on typed values, as OpenTofu's do** (design 0003, step 4). Each applies OpenTofu's rules for unknown, null and sensitive arguments per parameter. Values that differ from before, each now OpenTofu's:
  - a function keeps what is known of a partly unknown argument: `length([aws_x.y.id, 1])` is `2` (so it can be a `count`), and `keys`, `values`, `lookup`, `element`, `index`, `contains`, `coalesce`, `concat`, `merge`, `zipmap`, `reverse`, `chunklist`, `setproduct`, `setunion`, `sort`, `anytrue`, `startswith(x, "")` and `formatlist` give their known parts or a known answer where OpenTofu does, instead of a wholly unknown value;
  - a result is sensitive only where OpenTofu marks it: `concat([var.secret], ["a"])` marks only its first element, `merge`, `values`, `zipmap`, `flatten`, `reverse`, `chunklist` and `setproduct` keep each element's own mark, and `length`, `keys`, `element` and `lookup` of a value holding a secret are not sensitive unless the collection itself is (before, the whole result was marked whenever any argument held a mark);
  - results have OpenTofu's types: `keys` and `values` of a map are lists, `concat` of lists a list, `setproduct` a list or set, `regex` and `regexall` give typed strings (a group that did not take part is a null string), `csvdecode` a list of objects, `matchkeys`, `distinct`, `setintersection` and `setsubtract` keep the element type;
  - numbers keep their precision through functions: `pow(3, 40)`, `pow(0.1, 1)`, `parseint` of more than 64 bits, `jsondecode` of numbers past f64 (`"123456789012345678901"`, `"1e400"`, `"-0"`), `range(0, 1, 0.1)`, and sets of such numbers in `setproduct`, `toset` and `contains` now give OpenTofu's values instead of "not supported";
  - `issensitive()` is implemented; `jsondecode` of a lone UTF-16 surrogate escape gives U+FFFD, and text equal to oxid's internal unknown marker (from `base64decode`, `urldecode`, `jsondecode`) is an ordinary string in expressions, as in OpenTofu (it is still refused where it would be written into a plan or state). `jsondecode` of JSON nested more than 100 levels deep is refused as not supported, so `try()` and `can()` no longer take it for an ordinary error (OpenTofu has no such limit); such text is refused even when it is not valid JSON, where OpenTofu's `try()` would fall back.
- **A provider's dynamically typed values keep their types.** A list, set or map a provider returns for a `dynamic` attribute (azapi's `body`, `kubernetes_manifest`'s `object`), or a number JSON cannot hold, is kept in plans and state with its type, so it is sent back to the provider with its type instead of as a tuple or object (and such a number no longer fails the apply as an undecodable state); references and outputs read it with its type. Rows an earlier version stored with a `[type, value]` pair keep their type. Plans, plan JSON and `state show` show the plain value, as Terraform does, and `state export` writes it in Terraform's `{"value", "type"}` form; `history` and `oxid query` show what is stored (the value beside its type under a `\u0000oxid:typed` key). A row saved by the previous version holds such a value plain and plans no change, with or without refresh.
- **Outputs after apply are evaluated with the provider schemas' types and marks**, as at plan (before, from the stored JSON alone), so a list attribute compares as a list (`aws_x.y.list_attr == ["a"]` is false, as in OpenTofu, at plan and after apply alike).
- **`||` and `&&` short-circuit as in OpenTofu:** a deciding operand gives the result even when the other is not known yet or fails (`aws_x.y.id == "" || true` is `true` during plan, `false && local.missing_key` is `false`). A non-bool operand is still an error.
- **`for_each` is judged by its value's type.** A reference, attribute or index whose value is a list or tuple (`for_each = local.cfg["names"]` holding `["a", "b"]`) was taken as a set before; it is refused now, as in OpenTofu. Wrap it in `toset(...)`.
- **A plan saved by the previous version is refused** ("configuration changed"): the configuration digest now includes each variable's type. Plan again.

### Fixed

- **`oxid drift` reported drift that apply had already seen, forever.** Apply did not save the refreshed state of resources it left unchanged, so a change made outside oxid or by another resource (`aws_s3_bucket_versioning` changing `aws_s3_bucket`) stayed in state as it was, and no command cleared it. Apply now saves a refreshed state that differs from the stored one, as Terraform does, without listing the resource as changed; the write takes the resource's lock for a moment and is skipped when another run holds it or its row changed since the plan. A run whose change reads such a resource is not stopped by that save when the saved values are the ones it refreshed. oxid has no `refresh` command or `apply -refresh-only` yet.
- **`ignore_changes` marked too much.** The marks of a value it keeps were joined across the instances of a resource (a sensitive value kept in `a["s"]` marked `a["p"]` too, which then planned an update only to save marks), a `sensitive()` added to the configuration under `ignore_changes` marked the kept value, and a `create_before_destroy` replacement saved the new object with the old one's kept marks. Each instance now keeps its own stored marks, and a replacement takes its configuration's, as in OpenTofu.
- **`for_each = nonsensitive(toset(var.l))` was refused as sensitive**, and an output of a `for` whose condition leaves out the sensitive entries of a value whose keys the configuration does not show (`[for k, v in try({a = var.pw}, var.extra) : v if k == "z"]`) was refused as referring to sensitive values. Both are taken, as in OpenTofu.
- **Read-only commands now report crashes.** `state list`, `state show`, `query` and `history` print, without changing anything, a run still marked `running` whose process on this host is gone, and the operations it journaled but never saved (before, only the next `plan`, `apply` or `destroy` said so).
- **`oxid query` redacted every history attribute but `id` mid-replace.** A history row of a resource with no row in state (being replaced, or deleted) showed even non-secret attributes such as `triggers` as `(sensitive value)`. History rows are stored masked, and rows written from now on are marked so (`resource_history.stored_masked`) and shown as stored; older rows keep the earlier rule. A row keeps the marks its resource had when it was written: an attribute marked sensitive later still shows in rows written before.
- **An apply stopped by an error before its first change stayed `running`** until a later command marked it crashed. It is now `failed` (`error_code` `apply_failed`), or `refused` when the state changed under it after it was planned.
- **`oxid validate` passed configurations that `plan` refuses**: a resource or data source of the built-in `terraform` provider (`terraform_data`, `terraform_remote_state`) is now refused by `validate` too, naming it.
- **A map of lists for a map of strings failed inside the provider with `msgpack: invalid code=92`.** `triggers = { x = ["a", "b"] }` is now OpenTofu's error, `Inappropriate value for attribute "triggers": element "x": string required, but have tuple.`, before any provider call.
- **A stored state holding an attribute the provider has since removed (without a schema version change) failed to plan.** Once values were encoded with the schema type, one left inside an object attribute, a nested attribute or a block made every plan fail with "unsupported attribute". Such attributes are now removed at any depth when the state is read, as OpenTofu removes them. Stored map-nested blocks are also padded block by block (they were padded as if the map were one block).
- **A value that could not be encoded for a provider was sent as empty msgpack.** The provider then failed with an unrelated message, or read the empty value as something else. Every value sent (configuration, prior, proposed and planned states, the provider configuration) is now encoded with the schema's type, and one that does not fit it fails the command with what did not fit (`encoding the prior state for the provider failed: .n: number is required`), masked like provider errors.
- **Attributes of dynamic type (`azapi`'s `body`, `kubernetes_manifest`'s `manifest`) were sent as plain values** instead of cty's dynamic form (the type with the value), so providers misread them. Provider values of dynamic type are also read in that form now; before, the type was read as a value. A state saved by an earlier version for such an attribute (the type as base64 text beside the value) is read back as its value converted to that type (as is cty's `{"value", "type"}` form in rows imported from Terraform state, which it keeps), and after a provider schema version change stored dynamic values are sent to UpgradeResourceState with their type, as OpenTofu's state holds them.
- **Provider values were decoded without their schema.** They are now read as OpenTofu reads them: a number keeps every digit (one a JSON number cannot hold is kept as its text, not rounded to a float), strings are NFC-normalized as cty's are, binary strings are read as text (they were base64), and a value of the wrong type, or an unknown in an extension cty does not define, is an error naming the attribute instead of being passed on.
- **The legacy splat `.*` applied a following index to each element.** `local.l.*.a[0]` gave the first `a` of every element; as in OpenTofu, only attribute steps (and `.0`-style indexes) after `.*` apply to each element, and an index applies to the resulting list.
- **Smaller differences from OpenTofu in conversions, regular expressions and object keys.** The strings `"1"` and `"0"` now convert to `true` and `false` (in `tobool`, conditions, `!`, `alltrue` and `anytrue`), as in OpenTofu. In regular expressions, a repeat count with a leading zero (`a{01}`) is literal text, a backslash before a non-ASCII character is an error, and nested repeats of more than 1000 copies (`(a{2}){501}`) are rejected, all as in Go. `{local.k = 1}` is now the "Ambiguous attribute key" error. `format` reads a huge argument index (`%[18446744073709551617]d`) as Go does. Text holding oxid's internal unknown-value marker is refused as unsupported instead of being read as unknown.
- **Arithmetic and functions gave values that differ from OpenTofu.** Numbers are now computed as OpenTofu computes them, with 512-bit binary numbers: `0.1 + 0.2` is `0.3` (it was `0.30000000000000004`), and numbers keep the precision OpenTofu gives them (see "Numbers keep their precision" and "Built-in functions run on typed values" above). `" 5" + 1`, `tonumber(" 5")` and hex strings are errors, as in OpenTofu; `5 % 0` is `5`. Functions now convert arguments as OpenTofu does (`upper(1)` is `"1"`, `join(",", ["a", 1])` works, `join` takes several lists), count and cut strings in grapheme clusters (`length`, `substr`, `format` widths), map case one character to one (`upper("ß")` is `ß`), and hold strings in Unicode NFC. `jsonencode` escapes `<`, `>`, `&`, U+2028 and U+2029 as OpenTofu does. `element` takes a negative index, `split("", s)` splits into characters, `{a = 1}[true]` reads key `"true"`, `distinct` and set functions convert mixed elements to strings, and sets of lists or objects are ordered as OpenTofu orders them. `regex`, `regexall` and `replace` follow Go's syntax: `\d`, `\w`, `\s` and `\b` are ASCII-only, `\Q…\E` quotes, `[` in a class is a literal, and what Go rejects (`a**`, `(?x)`, counts over 1000) is an error; class operators Go reads literally (`[a&&b]`) are refused as unsupported.
- **`try()` and `can()` hid features oxid does not support.** A function feature oxid lacks (`format` flags, width and precision such as `%02d`, and `%x`/`%o`/`%b`/`%e`/`%g`; IPv6 in `cidrhost`/`cidrsubnet`), a `module.*` or `self.*` reference, `count.index` without `count`, `each` without `for_each`, `terraform.<x>` other than `workspace`, or a variable with no value, failed inside `try`/`can` and silently gave the fallback (`try(format("web-%02d", count.index), "web")` gave `web` for every instance, where OpenTofu gives `web-00`, `web-01`, ...). So did a bare name (`try(foo, "fb")`, `try(var, "fb")`) and a cycle between locals through `try`. These now fail the plan with the reason; `try` and `can` still catch genuine evaluation failures. `path.module.x` and `terraform.workspace[0]` now traverse the string, failing as in OpenTofu instead of returning the path or being refused.
- **A `depends_on` entry with an attribute or a computed key added no ordering.** `depends_on = [aws_s3_bucket.a[0].id]` or `[aws_s3_bucket.a[local.l[0]]]` was accepted and waited for nothing; as in OpenTofu, an entry must now name a resource or data source, or one instance with a literal key.
- **`.tf.json` object keys holding `${...}` were sent literally.** `"tags": {"${var.env}": "x"}` sent the key `${var.env}`; as in OpenTofu, such a key is now a template (`$${` escapes it). A variable's `default` in `.tf.json` is now taken literally, strings and keys alike, as OpenTofu takes it (its strings were read as templates).
- **`~` strip markers in interpolations were ignored.** `"a ${~ var.x ~} b"` kept the spaces (and newlines) around the value; as in OpenTofu, a `~` now removes all whitespace, newlines included, from the literal text next to it. A configuration using them can plan an update for values that now render without that whitespace.
- **A secret placed in a set could show while another element was masked.** Marks were saved by position (`excludes[1]` for `excludes = ["~plain", random_password.p.result]`), but a provider stores a set in its own order, so plans, `state show`, `history` (rows written so) and `drift` masked the wrong element. A mark into a set (a set attribute or a set-nested block) now covers the whole set; marks saved by earlier versions are shown so too, and the next plan updates them in place without calling the provider. Without the provider schema (`state show` and `history` load it from the cache only), a mark ends before any list position.
- **`plan --json` did not mark sensitive values in `planned_values`.** Its `sensitive_values` there were all `false`; they now mark what `resource_changes` marks (`after_sensitive`), so a tool reading planned values knows which hold secrets.
- **`state show` and `history` showed the secrets of resources imported from Terraform 1.5 state.** Terraform 1.5 saves no marks for attributes the provider schema marks sensitive, so a `random_password`'s `result` imported with `import tfstate`, `init` or `sync` printed in plain text until the next apply. Both commands now add the provider schema's marks, loaded from the locked, cached provider only (never downloaded; without it they cannot, see Known limits).
- **Creates failed on the Google provider with "null value is not allowed".** Oxid sent `provider_meta` as an object of null attributes; it now sends a null value, as Terraform does when there is no `provider_meta` block. Found by the live GCP tests.
- **A plain value copied into a sensitive attribute was masked everywhere it showed, and failed PostgreSQL applies.** Passing a bucket name into `aws_ssm_parameter.value` (schema-sensitive) masked the bucket's own `bucket`, every value containing it (the parameter's `name`) and an output of the bucket name, which was then stored as a sensitive output: on PostgreSQL without `OXID_STATE_ENCRYPTION_KEY` the apply failed. Values of schema-sensitive attributes were matched by value as a display safety net, from before marks followed references. Sensitivity now flows only from a sensitive source through the expressions that use it, as in Terraform: plans, `state show` and `drift` mask by marks, and an output is sensitive only as declared (one that references a marked value without `sensitive = true` is still an error). An output already stored as sensitive stays sensitive (masked, and encrypted on PostgreSQL), and apply prints a note: add `sensitive = true`, or, to store it plain, remove the output, apply, and add it back. Kept as safety nets that only hide text: a `sensitive` variable's value is still masked wherever it shows in resource attributes in plans and `drift`, evaluation errors still mask stored secrets, and `oxid history` of a resource no longer in state still masks, in rows written before 0.5.0, values that resources still in state hold under their marks. Found by the live AWS tests.
- **A nested block holding a sensitive attribute was shown whole as `(sensitive value)`.** On GCP, moving a VM's `attached_disk` to a new disk showed only `~ attached_disk = (sensitive value)`, because the block holds `disk_encryption_key_raw`. Plans now mask only the sensitive attributes inside such blocks and nested attributes, in each element, as Terraform does (what the configuration marks in such a block by referencing a secret stays masked, the whole block if it is marked whole), and a changed list of blocks of the same length shows the attributes that change in each changed block instead of `[...1 items] -> [...1 items]`. Adding or removing such a block, or one not known until apply, no longer masks the other side whole. Saved marks, `state show`, `drift` and the marks of what references the block are unchanged: those still count such a block whole, so an output reading a non-sensitive attribute inside it (`attached_disk[0].source`) still needs `sensitive = true`, which Terraform does not ask for. A removed resource's block stays masked whole. Found by the live GCP tests.
- **OpenTofu planned updates after `state export` with `-refresh=false`.** The export left out the marks the provider schema gives (as Terraform 1.5 saves state), so OpenTofu 1.11.5's `plan -refresh=false` planned an in-place update of each resource with a sensitive attribute (`random_password`, a GCP VM's `attached_disk`), with no value changing. The export now writes them, a block's sensitive attributes each by its own path, as OpenTofu saves them: OpenTofu plans no changes with or without refresh. No one format satisfies both tools: Terraform 1.5.7 now plans such a marks-only update instead (applying it changes nothing else). Without a configuration, the stored marks inside such blocks (a secret the configuration put there) are kept too; only the schema's whole-block marks are replaced by their attributes' paths. Found by the live GCP tests.
- **Unchanged map entries showed with `+`.** `oxid state show`, and an in-place update or replacement in a plan, printed a map that does not change (`tags_all`) as `{ + "owner" = "oxid-qa" … }`, as if its entries were being added. They now show without a marker, as in Terraform. Found by the live AWS tests.
- **Docs: `oxid drift` reports computed attributes that changed as a side effect** (an IAM policy's `attachment_count` 0 → 1 after its attachment was created), as `terraform plan -refresh-only` does. docs/commands.md now says so, and that oxid has no relevance filter like the "Objects have changed outside of Terraform" note of Terraform's ordinary plan. Found by the live AWS tests.
- **Provider warnings were printed as raw JSON** (`WARN {"@caller":…,"@level":"warn","@message":"unable to require attribute replacement",…}` on every Google VM plan). A provider's warn, error and fatal log lines now read like oxid's own: the message, then the provider's fields as `key="value"`, with newlines and terminal control characters escaped (`-v` shows its other lines as the provider wrote them, control characters escaped too). Found by the live GCP tests.
- **Apply progress counters did not start at 1.** `[n/N]` counted unchanged resources too, so the first completion could read `[5/10]` and a single create `[3/3]`. They now count only the resources the run changes (or reads), from `[1/N]`. Found by the live GCP tests.
- **`-target` gave no warning.** `plan`, `apply` and `destroy` with `-target` now warn that resource targeting is in effect and that the run may leave changes out, as Terraform and OpenTofu do. Found by the live GCP tests.
- **A saved plan made stale by another run said "Re-run apply."** Applying the file again is refused the same way. The error now says to plan again (`oxid plan -out` for a saved plan; `oxid apply` plans anew). Found by the live GCP tests.
- **`import tfstate`, `init` and `sync` imported a tainted object as healthy.** An instance with `"status": "tainted"` was stored as created, so the next plan kept it instead of replacing it. It is now stored as tainted, as Terraform keeps it.
- **`oxid output -json` gave a list the type `list(<type of its first element>)`**, wrong for mixed elements. Lists now get the tuple type an expression gives (`["tuple", ["string", "number"]]`), as Terraform shows for `[a, b]` or `[for ...]`.
- **An unknown in one list element let the other elements change at apply.** Apply compares each resource's apply-time provider plan with the approved one, but a list holding any value unknown at plan time matched anything: an approved `ingress = [{ cidr = "10.0.0.0/8", sg = (known after apply) }]` accepted `cidr = "0.0.0.0/0"` at apply. Using the provider schema, as Terraform does: lists and tuples (attributes and nested blocks) are now compared element by element, and sets both ways (each approved element must match an element at apply, and each element at apply an approved one, in any order), so a changed known element is refused; a list holding an unknown no longer matches null either. As in Terraform, a null or unknown list, set or map nested block is not compared. This applies to every apply, and matters most for saved plans.
- **A duplicate declaration created the object twice.** Two `resource` blocks with the same address (in one file or two) planned and created two real objects, of which only one reached state. Duplicate `resource`, `data`, `variable`, `output` and local value names, and `provider` blocks with the same alias, are now refused when the configuration is loaded (`validate`, `plan`, `apply`), as in Terraform (`Duplicate resource "type" configuration ... was already declared at <file>:<line>`). Before, a later `locals`/`variable`/`output` silently won.
- **Override files were loaded as ordinary files.** Terraform merges `override.tf`, `*_override.tf` (and their `.tf.json` forms) into the other files; oxid declared their blocks a second time. They are now refused with an error naming the file ("override files are not supported yet").
- **`for_each` over a list created the same instance twice** when the list held a duplicate (`for_each = ["x", "x"]`). As in Terraform, `for_each` takes a map or a set of strings: a list or tuple is refused (`... must be a map, or set of strings, and you have provided a value of type tuple`); use `toset(...)`, which removes duplicates. The graph builder also refuses any two instances at one address.
- **`prevent_destroy` did not protect instances removed by lowering `count` or shrinking `for_each`** (including `count = 0`): `plan`, `apply` and `destroy` deleted them. As in Terraform, they are protected while the resource block is still configured (`Instance cannot be destroyed`); only removing the block lifts the protection.
- **`import tfstate`, `init` and `sync` misread some Terraform states.** A resource in a module was stored at its root address, so `module.m.random_id.x` and `random_id.x` collapsed into one row (sync kept whichever came last, import dropped the other); a deposed object (the old object of a create_before_destroy replacement Terraform did not finish) replaced the current one; and a pre-0.12 state (format version 3) imported nothing without an error. Module resources now keep their module addresses (see Added). States with deposed objects, a module path oxid cannot read, an instance key holding `"` or `\` (oxid stores keys unescaped, so they would not read back), or another format version are refused, writing nothing, with an error naming the deposed objects (finish the Terraform apply first), the module path, or the format version (only version 4 is read). State already imported from a modular tfstate cannot be repaired in place: re-import it into a new workspace.
- **`sync` and `import tfstate` could lose rows silently.** `sync` took no lock, so next to a running apply it could delete or overwrite a row the apply had just written (leaving the object untracked); a row it failed to write was only logged and the sync reported success (the next apply then created a duplicate); and on PostgreSQL it wrote row by row, so a crash left it half done. `import tfstate` and `init`'s import likewise turned a failed row into a warning and still recorded the import. Both now take the workspace lock (waiting up to `-lock-timeout` for running applies), write everything in one transaction (history rows included), and fail with a non-zero exit, writing nothing, if any row or output fails (on PostgreSQL that includes a sensitive output that cannot be stored encrypted: set `OXID_STATE_ENCRYPTION_KEY` first).
- **A run that had lost its locks could still write state.** Locks decided who could start, not who could save: after `oxid state unlock` (or a lease that expired) another run could take an address over while the first one still saved its results there, and still sent new creates and deletes. Every outcome an apply or destroy saves to a resource row (with its history row, including new marks or an upgraded schema saved without a provider call) and every intent-journal entry it adds now checks, in the same transaction, that the run still holds an unexpired lock on the address (or the workspace); otherwise nothing is written, the run stops, and the object goes to the errored file for `oxid state recover`. Apply's output writes check that the run still holds one of its locks, and fail the command otherwise. On PostgreSQL the lock row is held (`FOR KEY SHARE`) until the write commits, so an unlock waits for it. An expired lock can no longer be renewed back, and a renewal that would set no expiry is refused.
- **A failing lock renewal went unnoticed.** A renewal that failed with anything but "locks lost" (the database unreachable) was only logged, and one that hung was never timed out, while the 10-minute leases ran out under a running apply. Renewal is now retried only until the next one is due; then the run stops starting new operations, lets those in flight finish, and fails with an error saying state may need reconciling (`oxid plan`).
- **PostgreSQL: lock expiry used each client's clock.** A host whose clock ran minutes behind wrote locks that other hosts already saw as expired and took over while its run was still working. Lock expiry is now set, renewed and judged by the database's clock (`clock_timestamp()`), whatever the clients' clocks say. oxid's PostgreSQL sessions also get a 5-minute `statement_timeout` and server-side TCP keepalives (set with `SET` after connecting, unless the connection URL sets them), so a client that vanished without closing its connection does not hold its row locks for long.
- **`oxid import resource <address> <id>` could clear a running apply's intent journal** for that address. It now takes the address's lock first (waiting up to `-lock-timeout`).
- **An in-place update interrupted by a crash went unreported.** Creates and deletes were journaled before the provider call, updates were not: killed after the provider applied an update but before saving it, oxid kept the old attributes with no warning. Updates are now journaled too; the next `plan`, `apply` or `destroy` lists such an update (`update, run ...`) until `oxid state pending clear <address>`. It does not block the next apply.
- **Apply stored outputs after releasing its locks.** Another run could change the resources this apply locked in between, so outputs were computed from a state no longer current. Apply now stores outputs before it releases its locks (fenced on them, see above), and not at all once the run was stopped (an interrupt, or locks that could not be renewed). Two concurrent applies on different resources can still overwrite each other's outputs: see Known limits.
- **SQLite: "database is locked" failed lock acquisition at once.** When another oxid process held the database's write lock past SQLite's busy timeout, taking the run's locks failed immediately instead of waiting like for a lock another run holds. It is now retried with the same backoff for at least 5 seconds, or up to `-lock-timeout` if that is longer.
- **`workspace delete` could delete a workspace under a running apply**, even without `-force`, when the apply's first creates were still in flight (no rows yet, and its journal counted as live): its locks and journal went with the workspace while it created objects. `workspace delete` now takes the workspace lock first and is refused, even with `-force`, while any run holds a live lock there; expired locks and those of dead processes on this host do not count.
- **`create_before_destroy` destroyed the old object while dependents still used it.** The old object was destroyed right after its replacement was created, before the resources that reference it were moved to the new one, and the setting did not reach the resources a `create_before_destroy` resource depends on. As in Terraform, a resource that a `create_before_destroy` resource depends on (directly or not) is now `create_before_destroy` too, and an old object is destroyed only once its replacement and every changed resource that depends on it (directly or not) have been applied, dependents' old objects before their dependencies' (create new, update dependents, destroy old). Progress shows them as `<address> (deposed object): Destroying...`. When the replacement was saved but it or a resource depending on it then failed, or the run was stopped first, the old object is kept (`Kept`, with the reason): it is recorded in history as `deposed`, the next plan lists it as a pending `replace-destroy`, and it must be removed by hand, as when its destroy fails. The replacement still counts as added.
- **Creates, updates and deletes were cut off after 10 minutes** whatever the resource's `timeouts` block said, so a slow create (RDS, EKS) failed in oxid while the provider kept creating the object. oxid now waits for the operation's configured `timeouts` value (`create`, `update`, `delete`, or `default`; the provider enforces it) plus 10 minutes, or 24 hours when none is set. If that deadline is ever reached, the operation stays in the intent journal and the next `plan` reports it; for a create, `apply` also refuses to create the object again until it is imported or cleared (a timed-out update or delete is only reported).
- **`create_before_destroy` replacements were shown as destroy-then-create.** The plan showed them as `-/+` and `oxid plan --json` gave `"actions": ["delete", "create"]`, so a reviewer or policy tool saw the wrong order. They are now shown as Terraform shows them: `+/-` ("create replacement and then destroy") and `["create", "delete"]`, including resources that are `create_before_destroy` only because a dependent is.
- **Provider processes outlived a killed oxid, and a wedged provider could hang exit.** An oxid ended by `kill -9`, an OOM kill or a CI runner that kills only its pid left its providers (which hold cloud credentials) running, and a provider that never answered the `Stop` call kept oxid from exiting. Each provider now runs in its own process group, watched by a small `/bin/sh` process that kills that group as soon as oxid is gone, however it ended; and a provider gets 5 seconds to answer `Stop` before it is killed. Providers also no longer receive the terminal's Ctrl-C directly (oxid still stops them).
- **`for_each = try(...)` was taken as a set when any argument was one.** As in Terraform, `try()` now has the type of its first argument that evaluates without error: `try(var.list, toset([]))` with a list is refused like the list itself, and `try(var.maybe_missing, toset([...]))` is a set when the first argument fails. (A conditional or `coalesce()` of a list and a set is a list, as in OpenTofu: see Changed.)
- **`plan --destroy` reported `prevent_destroy` differently from `destroy`.** It planned every instance first and reported whichever protected instance came first in dependency order, as one of several planning failures (`plan failed (N more resource(s) failed too)`). It now refuses up front with the same check and the same error as `destroy`.
- **A create or update answered with no object was taken as success.** A provider that returned a null object and no error for a create or update had its journal entry cleared and nothing saved; for a `create_before_destroy` replacement the old object was then destroyed with no replacement in its place. As in Terraform, this is now an error ("Provider produced invalid object"), and the old object stays the one in state. A create's journal entry is kept (the provider may have made an object it did not return), so the next run reports the address; an update's is cleared, since its object is still the one in state.
- **The first Ctrl-C (or SIGTERM) did not tell providers to stop.** oxid waited for calls in flight to finish on their own, which could take as long as the resource's timeouts. As Terraform does, it now sends each running provider `Stop` (`StopProvider`) on the first interrupt, so providers that support it cancel what they are doing; whatever answer comes back is saved or stays journaled as usual. The interrupt message and docs/state-and-safety.md still said operations in progress were left to finish; they now say providers are asked to stop them, and that an object a create left half-made is kept as `tainted` (found by the live AWS tests). The interrupt message says so. As in Terraform, a replacement that is not `create_before_destroy` and is interrupted between its destroy and its create can be left with no object (nothing untracked; the next apply creates it).

### Known limits

- `plan --destroy -v` (debug logging) can show a `for_each` key made from a sensitive value in a log line: destroy takes such a `for_each` (to remove what it created) and the walker logs each address. Not at the default level, nor in `--log-file`.
- Built-in functions: `timestamp`, `uuid`, `bcrypt` and `plantimestamp` always raise "not supported" until the engine passes the plan/apply phase to functions. A fractional number literal of 17 or more significant digits (`1.0000000000000001`) rounds to an f64, and a literal `-0` is read as `0`; OpenTofu keeps both exactly.
- `oxid query` redacts by the marks stored with each row. A row imported from Terraform 1.5 state has no marks for attributes the provider schema marks sensitive, so its values (and its history rows) read in plain text in `oxid query` until the next `apply` saves them; `state show` and `history` add the schema's marks when the provider is installed and locked locally (`oxid init`), and show them in plain text otherwise.

- A module instance key holding `${` (or another template sequence Terraform escapes in addresses) is stored as the state file writes it, not unescaped; keys holding `"` or `\` are refused at import.
- Output types are not stored, so `output -json`, and `state export`, type them from the value: a list is a tuple and a map an object, as an expression (`[a, b]`, `{ k = v }`, `for`) gives. An output that is a `list(...)` variable or attribute (typed `list` before this release when its elements shared a type), a set (`set(...)`) or a map attribute gets the wrong type, and Terraform plans an output change for it after `state export`. The fix is to store each output's type with it.
- `oxid query` does not redact error messages (`runs.error_message`, `run_resources.error_message`): a provider error that quotes a sensitive value shows it.
- `plan` (and the plan `apply` makes before taking its locks) does not handle Ctrl-C: oxid simply ends, and its providers are killed by their watchdogs rather than sent `Stop`. Planning changes nothing, so nothing is left untracked.
- A `create_before_destroy` old object is destroyed with the new configuration's `timeouts` values (Terraform uses those stored with the old object).
- A `create_before_destroy` replacement made at apply without a matching planned replacement (not possible today: apply re-plans from the same graph) would register an old object that no node destroys; it stays journaled as a pending `replace-destroy`.
- Test suite: `tests/lifecycle_test.rs`, like the other provider tests, downloads the null, random and time providers on first use, so it needs network access.
- A `create_before_destroy` old object that was kept (see Fixed) is not destroyed by the next apply, as Terraform does with deposed objects: oxid has no deposed state yet, so it must be removed by hand and its pending `replace-destroy` cleared with `oxid state pending clear`.
- Two applies on different resources lock different addresses, but outputs belong to the whole workspace: running concurrently, the last one to finish stores its outputs, which may not reflect the other's changes. The next apply corrects them. An apply that changes no resource takes no locks, so the outputs it stores are not fenced either.
- Two `oxid init` runs at the same time on a fresh workspace can both decide to import the Terraform state; the second import then skips every row as already present.
- `init` and `import tfstate` record the import (the run that turns off the empty-workspace guard) in its own write after the import transaction: if only that write fails, the rows stay without the record.
- `sync` and `import tfstate` hold the workspace lock but do not re-check it inside their transaction, as a run's writes do.
- PostgreSQL: the session `statement_timeout` (5 minutes) and keepalives are set with `SET` per connection, which behind PgBouncer in transaction pooling mode applies to whichever server connection runs it; the timeout also limits long `oxid query` runs and migration waits. Set them in the URL (`options=-c statement_timeout=...`) to choose your own.
- Not fenced, though written while the run holds its locks: the implied `x` <-> `x[0]` move (done right after locking, before any provider call), the best-effort save of upgraded schemas for unchanged resources, the removal of a run's own journal entries, and `state recover`'s journal writes. Each is still version-checked or touches only the run's own rows.
- Apply records the run as succeeded before storing outputs, and stores them one write at a time: if its locks are lost meanwhile, the command fails with some outputs already written, and the run still reads succeeded.
- PostgreSQL: an older oxid running against the same database keeps judging lock expiry by its own clock and does not fence its writes; upgrade every client together.
- Saved plans: the SHA-256 in a plan file gives integrity, not authenticity. Whoever can write the file can rewrite it and recompute the hash; data-source values are taken from the file as saved (not read again), so a rewritten file can change them, and with them what dependent resources are given. Keep plan files where only those allowed to apply can write them.
- Saved plans: the workspace check compares workspace ids, and a copy of the state database keeps them, so a plan made against one copy is accepted by another (row versions are still checked).

## v0.5.1 (2026-12-14)

### Fixed

- **`prevent_destroy` was skipped after `count` was added or removed.** `plan` moves a stored `x` to `x[0]` (and back) when `count` is added or removed, but `destroy` did not: it destroyed `x` as a resource no longer in the configuration, without its `prevent_destroy`, and its preview differed from `plan --destroy`. Destroy and its preview now apply the same moves (a targeted destroy locks both addresses).
- **Linux: a run could die silently with SIGPIPE.** oxid set SIGPIPE to its default action (so `oxid graph | head` would end quietly), and on Linux a write to a provider's unix socket that the provider had already closed then killed oxid mid-run with no message. SIGPIPE is ignored again; a closed stdout still ends oxid quietly (exit status 141).
- **`terraform.workspace`** evaluates to the selected workspace's name (`default`, or the one chosen with `workspace select`, `OXID_WORKSPACE` or `TF_WORKSPACE`). It was refused as unsupported. Thanks to @SulimanAbdulrazzaq (#9) and @so0k (#5).
- **`oxid validate`** refuses what `plan` refuses without values: calls to unknown functions and references to undeclared variables, locals, resources and data sources. It reported such configurations as valid.
- **Unnecessary destroy-and-recreate.** A resource was replaced whenever the provider listed any attribute as forcing replacement, even one whose value had not changed. The AWS provider lists `region` that way, so editing only the `tags` of an `aws_vpc_security_group_ingress_rule` or `_egress_rule` destroyed and re-created the rule. As in Terraform, only an attribute whose value changes (or is not known until apply) forces a replacement now, and only those are marked `# forces replacement` in the plan.

### Changed

- **`destroy` refreshes first, as in Terraform and OpenTofu.** It reads every object it will destroy from its provider (ReadResource, `--parallelism` at a time) before the confirmation prompt, and deletes each from its current state, not the stored one. An object already deleted outside oxid is not destroyed: its row is removed from state (history action `forget`), and destroy's preview lists it apart. A refresh that fails stops the destroy before anything is deleted. `plan --destroy` refreshes the same way (orphans included) and leaves such objects out, so its deletes match what `destroy` deletes. `-refresh=false` (`--refresh=false`) skips the refresh and destroys from stored state, as before. When everything left is already gone, destroy says so and only removes the rows, without a prompt.

- The vendored `hcl-primitives` patch is gone: upstream 0.1.13 keeps whole numbers beyond 64 bits exact, as the patch did.

## v0.5.0 (2026-12-13)

Oxid 0.5 makes state a real database, checks everything it downloads, refuses to guess, and plans in parallel.

### Breaking changes

- **Oxid fails closed.** Configs that 0.4 planned with silent nulls now stop with an error naming the cause: unknown functions, undeclared variables, locals, resources and data sources (also inside `try()` and `can()`, which only catch errors that depend on values), `depends_on` naming something undeclared, unsupported blocks (`moved`, `removed`, `import`, `check`, `dynamic`, provisioners, `replace_triggered_by`), template directives, failed provider plan, refresh or data source calls, and modules.
- **Variables are checked.** `type` constraints are enforced and values converted (`string`, `number`, `bool`, `list`/`set`/`map`/`object`/`tuple` of these, `optional(...)` attributes with defaults, `any`); `nullable = false` refuses null (an explicit null in a `.tfvars` file takes the variable's default, as in Terraform); `set(string)` and `set(number)` values are sorted, as Terraform orders them; `validation` blocks run and fail with their `error_message`. `TF_VAR_*` values of a collection, structural or `any` type are parsed as HCL, as in Terraform.
- **Removed resources are destroyed.** Instances in state that the configuration no longer declares (a lowered `count`, a removed block or `for_each` key) are planned as deletions by `plan` and `apply` and included in a full `destroy`, as in Terraform. They are locked and version-checked like other changes, use the provider recorded in state (an aliased provider still needs its `provider` block), ignore `prevent_destroy` (their configuration is gone), and are destroyed in the same walk as the configured changes. State keeps no dependencies, so their order is inferred from the IDs they hold: an orphan is destroyed before another orphan, or a configured resource being replaced, whose ID it holds (a removed subnet before its VPC is replaced), and after a changed configured resource that holds its ID. The plan shows each one's attributes. Not refreshed during plan.
- **PostgreSQL: sensitive outputs need `OXID_STATE_ENCRYPTION_KEY`.** They are encrypted with that passphrase (pgcrypto, AES-256) instead of a key derived from the database URL; without it they are not stored and the apply fails after saving its resources. Values earlier versions encrypted with the URL-derived key still decrypt and are re-encrypted when next written. A missing pgcrypto, or a key that does not decrypt, never shows the ciphertext: `oxid output --json` fails if it would include such a value, while `oxid output` warns and still shows the other outputs.
- **`lifecycle.ignore_changes` must name attributes the resource has.**
- **`path.module` and `path.root`** are the configuration directory (`-c`), not `.`.
- **Provider downloads are verified.** Downloads must match the registry SHA-256, the signed `SHA256SUMS` and `.terraform.lock.hcl`. `OXID_INSECURE_SKIP_PROVIDER_SIGNATURE=1` is the only bypass and prints a warning.
- **Cached providers are re-verified on every run.** The extracted package is hashed (Terraform `h1:`) and must match a hash in `.terraform.lock.hcl` (read from the directory oxid runs in), so a binary planted in `.oxid/providers` never runs. Without locked hashes for it, a cached package is not used: it is downloaded and verified again, which records them. Packages cached by earlier versions are downloaded once more.
- **Locked provider versions stick.** A configuration that needs a provider version other than the one in `.terraform.lock.hcl` fails with an error until you run `oxid init -upgrade` (`--upgrade` works too), as in Terraform.
- **Modules fail loudly.** A configuration with `module` blocks fails at load (`validate`, `init`, `plan`, `apply`, `destroy`) instead of planning without them.
- **Unknown arguments are errors.** Resource and data source arguments or nested blocks the provider schema does not define fail the plan with OpenTofu's wording: `<address>: Unsupported argument: An argument named "<name>" is not expected here.` for `name = ...` (an object value such as `trigers = { a = "1" }` included) and `<address>: Unsupported block type: Blocks of type "<name>" are not expected here.` for `name { ... }`; a nested name is dotted (`rule.nope`). In `.tf.json`, where OpenTofu says `Extraneous JSON object property`, oxid reports `Unsupported argument`.
- **Variable precedence matches Terraform.** Lowest to highest: defaults, `TF_VAR_*`, `terraform.tfvars`, `terraform.tfvars.json`, then `*.auto.tfvars` and `*.auto.tfvars.json` together in lexical order. `TF_VAR_*` used to override every file; now any file wins over it. `terraform.tfvars.json` and `*.auto.tfvars.json` are read (their strings are literal, not templates). Oxid has no `-var` or `-var-file` flags.
- **Plans run provider validation.** `plan` and `apply` call the provider's ValidateResourceConfig, as Terraform does, for every managed resource the plan creates, updates or replaces (not for unchanged ones: their configuration was valid when applied, and validating them cost ~15% of a 1000-resource no-op plan), so attribute validators fail the plan: `random_password.p: invalid configuration` caused by `Invalid Attribute Value: Attribute length value must be at least 1, got: 0`. Data sources and `oxid validate` (which starts no providers) are not validated by the provider yet.
- **Provider config is stricter.** Two `provider` blocks with the same name and no distinct `alias`, a resource using an undeclared alias, and unknown provider arguments are errors.
- **Lifecycle rules are enforced.** `prevent_destroy` blocks `destroy`, `plan --destroy` and replacements; `ignore_changes` and `create_before_destroy` behave as in Terraform.
- **Exit codes.** Declining the `apply` or `destroy` prompt (any answer but `yes`, or no input) now fails with "Apply cancelled." or "Destroy cancelled." and exit status 1, as in OpenTofu, instead of exiting 0. `oxid drift` exits 2 when it finds drift (0 none, 1 error), like `plan -detailed-exitcode`. New `oxid plan --detailed-exitcode`: 0 no changes, 1 error, 2 changes (resources or outputs).
- **Output `precondition` blocks are checked**, as in OpenTofu, before the output's value is evaluated: a false condition fails `plan` and `apply` with `Module output value precondition failed: <error_message>` (also when the value itself could not be evaluated, e.g. `var.l[0]` guarded by `length(var.l) > 0`); one not known until apply is checked after apply. Other blocks inside `output` are errors, and `.tf.json` files with top-level `check`, `moved`, `removed` or `import` blocks are refused like `.tf` files instead of silently ignored.
- **`OXID_WORKSPACE` and `TF_WORKSPACE`** select the workspace for one process, overriding `.oxid/.workspace` (`OXID_WORKSPACE` first, then `TF_WORKSPACE`, then the file, then `default`; an empty variable is unset). Names are checked as `workspace select` checks them ("Invalid workspace name set using TF_WORKSPACE"). While one is set, `workspace select` and `workspace new` (of another name) refuse, and `workspace list` marks it and says it is overridden, as in OpenTofu.
- **`-lock-timeout=<duration>`** (`--lock-timeout`, global) retries taking locks another run holds, with backoff (1 s doubling to 16 s), until the duration passes (`500ms`, `30s`, `5m`, `1h30m`); the default `0s` fails at once, as in Terraform. The error names the holder.
- **`-input=false`** (`--input=false`, global): oxid asks nothing but the `apply`/`destroy` confirmation, so without `-auto-approve` those fail at once with "No approval: oxid cannot ask for interactive approval when -input=false is set. Enable the -auto-approve option to apply without approval." (OpenTofu still reads the answer from stdin.)
- **The selected workspace is used.** `oxid workspace select` (written to `.oxid/.workspace`) now applies to every command (`plan`, `apply`, `destroy`, `state`, `output`, `import`, `sync`, `drift`, `history`, `blast-radius`), which all used `default` before; `workspace list` marks it, and it cannot be deleted while selected. As in OpenTofu, `workspace new` switches to the new workspace ("Created and switched to workspace "dev"!"), the `apply` and `destroy` prompts name a workspace other than `default` (`Do you want to perform these actions in workspace "dev"?`), `workspace new`, `select` and `delete` refuse names OpenTofu refuses (`The workspace name "dev " is not allowed. The name must contain only URL safe characters, and no path separators.`: anything but ASCII letters, digits and `-_.~$&+:=@`, so no whitespace, `/` or control characters) and, unlike OpenTofu, the empty name (a workspace an earlier version created with such a name can still be deleted); `.oxid/.workspace` is read as written but for a trailing newline (it was trimmed, so `workspace new "dev "` then acted on `dev`), and a name in it that is not allowed fails every command until `workspace select` fixes it. `workspace delete` refuses a workspace that still tracks resources ("Workspace is not empty", listing them) unless given `-force` (`--force`), which forgets them without destroying them.
- **YAML is read only without `.tf` files.** A directory with `.tf`/`.tf.json` files is HCL; a stray `.yaml` next to them (e.g. `docker-compose.yaml`) no longer breaks every command. Mixed HCL + YAML mode is gone (its YAML modules were refused anyway).
- **`.tofu` files are read.** `.tofu` and `.tofu.json` files are configuration, as in OpenTofu 1.8+, and `x.tofu` replaces `x.tf` (`x.tofu.json` replaces `x.tf.json`; a `.tofu` beside a `.tf.json` of the same name does not). They were ignored, so a resource declared only in a `.tofu` file was planned for destroy.
- **Unsupported settings are errors.** `terraform { encryption {} }`, `cloud {}`, `provider_meta` and any other `terraform` sub-block or argument but `required_version`, `required_providers` and `backend`, unknown `required_providers` keys, `variable` and `output` arguments oxid does not support (`ephemeral`; `deprecated` is accepted), unknown `validation` arguments and unknown top-level keys in `.tf.json` now fail with an error naming them. They were ignored: with `encryption`, init imported nothing and the plan created every resource again.
- **Init fails when existing state cannot be imported.** Init reads the state of the configured backend: `s3`, or `local` (its `path`, default `terraform.tfstate`), or with no backend `terraform.tfstate`. A failed S3 fetch, a backend type oxid cannot read (export the state and run `oxid import tfstate`) and OpenTofu-encrypted state (`encrypted_data`; also refused by `import tfstate` and `sync`) fail init with exit status 1; they exited 0 having imported nothing. An S3 key that does not exist yet is a new configuration. With a backend configured, `init`, `sync` and `import tfstate` read it instead of a local `terraform.tfstate`. `plan` and `apply` refuse an empty `default` workspace whose configuration has state (a backend, or a local state file) until it is imported (`oxid init` or `oxid import tfstate` records the import, as does any earlier run), unless given `--allow-empty-state`. Init imports into `default` only, and not again once the workspace has been used (emptied by a destroy, say); other workspaces start empty, as new Terraform workspaces do (their Terraform state, such as `env:/<ws>/<key>`, is not imported).
- **`plan --destroy --target X` previews what `destroy --target X` destroys**: the targets and everything depending on them. It listed their dependencies instead (one case showed 1 resource where destroy removed 13).
- **Apply applies only the approved plan.** Besides the resources it changes, apply now refuses when a resource those changes read (directly or through a data source) changed in state since the plan. It also refuses while another run is changing such a resource (it holds an unexpired lock on it, or, alive, has an operation journaled there), since that run's new row is saved only when its provider call returns. Such a resource is not locked: its version and other runs' locks are checked again just before each change that reads it, and a run that starts changing it after that check, while the change is in flight, is not caught. Each change is planned again from the approved prior state (an approved replacement stays one, planned as a create, as in OpenTofu), and apply stops, starting nothing new, when the provider's action or a planned value that was known when the plan was shown differs (values unknown then may change). Data sources read during plan are not read again: apply uses the values the plan showed, as in OpenTofu.
- **`state list --filter`** takes a bare type (`--filter aws_vpc`, as its help showed, was ignored) and refuses unknown keys instead of ignoring them.

### State as a database

- Versioned, additive migrations for SQLite and PostgreSQL; existing v0.4 databases upgrade in place. The PostgreSQL backend no longer drops tables on a schema mismatch.
- Every resource row has a version number, which never repeats for an address (a row written again after a delete, as in a destroy-first replacement, starts above the workspace serial). `apply` locks only the resources it changes, so applies on different resources run concurrently against one state, and refuses if any of them changed between plan and lock, or if the object in state is not the one the approved plan was made from. Every state write during apply and destroy is version-checked, so a run that lost its locks cannot overwrite another run's write.
- `destroy` takes a whole-workspace lock and destroys everything in state, including resources the configuration no longer declares (first). `destroy --target` destroys the targets and everything that depends on them, in reverse dependency order, locking only those addresses (and refusing if they changed since it listed them, like apply). Dependents come from the configuration: a target only in state is destroyed alone, and a dependent created by a concurrent apply after the check is not destroyed with its target. `state rm` and `state mv` lock their addresses; `state mv` reads under the locks, moves the row (name, index and history) in one version-checked write and refuses a different resource type. New `oxid state unlock <address>` for locks left by a crashed run.
- Run locks expire after 10 minutes, so a crashed run cannot block others for long; a running command renews its locks every 2.5 minutes, so long applies keep them. If they are lost anyway (the state unreachable for 7.5 minutes, a machine asleep), no new operation starts and the run fails. A lock holder is `user@hostname pid=N host=<host id> id=<random>`; a run whose holder is a dead process on the same host (killed, crashed) is noticed by the next `plan`, `apply`, `destroy`, `state rm`, `state mv` or `state recover` on that host: its locks are released at once with a warning and its `runs` row, left `running`, becomes `crashed`. Holders on other hosts wait for the expiry. New `oxid state unlock --run <id>` releases all of a run's locks (and marks it `crashed` if it was still `running`).
- Ctrl-C or SIGTERM during `apply` or `destroy` starts nothing new, lets operations in progress finish and save their state, releases the run's locks, stops the providers and exits with status 130. A second Ctrl-C stops at once, which can leave resources that exist but are not in state. After the locked part of a command (writing outputs, stopping providers) Ctrl-C is ignored until it exits.
- Sensitive outputs (PostgreSQL) are encrypted with pgcrypto, created in `public` if the database does not have it yet and otherwise used from the schema it is in (never moved), called schema-qualified, so every `OXID_DATABASE_SCHEMA` on a database can store them. A failure to store an output fails the apply. Only outputs are encrypted: resource attributes are plain JSON on both backends, as in Terraform state, and SQLite stores sensitive outputs in plain text.
- Outputs removed from the configuration are removed from state after a successful apply.
- Workspaces carry a lineage ID and a serial.
- Adding or removing `count` moves the instance (`x` ↔ `x[0]`) instead of destroying and recreating it, as Terraform's implied moves (1.1+) do: the plan shows `x has moved to x[0]` and apply rewrites the stored address in one write (an interrupted apply never leaves the object at both addresses), locked and version-checked, before any other change.
- Imported Terraform state (`import tfstate`, sync) is stored at the addresses the configuration uses: `for_each` keys quoted (`x["a"]`, was `x[a]`, which the configuration never matched, so every imported `for_each` instance was destroyed and recreated) and data sources prefixed with `data.`. Migration 4 moves rows imported by earlier versions, with their history and locks. It cannot tell a numeric `for_each` key from a `count` index, so such rows stay at `x[1]`: a resource using `for_each` moves `x[1]` to `x["1"]` when nothing is stored there (an implied move, shown in the plan); this also keeps the objects when `count` is switched to `for_each` over numeric strings, where Terraform would replace them, and re-running `oxid sync --state-file <file>` also fixes them. `destroy` leaves data sources in state alone.
- Migration 6 rewrites the marks of rows that `import tfstate`, `init` and `sync` saved as Terraform's raw cty paths (see Fixes) to oxid's form, and masks those resources' stored history by them.
- Migration 5 rewrites `run_resources.action` rows written by earlier 0.5.0 pre-releases as plan symbols (`+`, `-/+`) to the words now stored.
- `oxid query` runs in a read-only transaction on both backends; on PostgreSQL that alone does not stop server functions with side effects. Results decode floats, `numeric`, binary columns (as lowercase hex) and timestamps instead of returning `null`; a PostgreSQL column of a type oxid cannot show is an error. On PostgreSQL, `oxid state setup-query-role` creates `oxid_query_<database>_<schema>`, a role that can read that schema's oxid tables only. With `OXID_QUERY_ROLE_PASSWORD` it can log in, and `OXID_QUERY_DATABASE_URL` makes `oxid query` run under that login: the strong setup. Otherwise queries switch to the role with `SET ROLE`, which a query can undo (oxid then refuses the results, after the query ran). Without the role or `OXID_QUERY_DATABASE_URL`, `oxid query` refuses to run on PostgreSQL (as oxid's own user it read other schemas and `pg_shadow`, and created replication slots). A denylist of server functions (`pg_terminate_backend`, `pg_read_file`, `set_config`, `ts_stat`, replication slot, `pg_stat_reset*`, backup and backend-signal functions, ...) applies in every case, and queries time out after 30s (`OXID_QUERY_TIMEOUT`, e.g. `2min`; reliably only with the login setup). `OXID_QUERY_DATABASE_URL` logging in as oxid's own user is refused. Unicode-escaped identifiers (`U&"..."`) are refused. SQLite is unchanged. See [docs/postgresql.md](docs/postgresql.md).
- `plan` never writes resource state. (It does release the locks of a dead oxid process on the same host and mark its run crashed, see Crash safety.)

### Crash safety

- **A failed state write stops the run.** When saving a resource fails (disk full, database gone, a version conflict), no new operation starts; those in progress finish and are saved if possible. Every object a provider created, changed or destroyed that could not be saved is written to `.oxid/errored-<run_id>.json` (owner-only, see [docs/commands.md](docs/commands.md#locks-and-crashes) for the format); the locks are released, the run is marked failed and oxid exits 1 naming the file. `oxid state recover <file>` saves them into state, writing over a row only if it is still the version the failed write was checked against (an address changed since is reported and left alone). `plan`, `apply` and `destroy` warn while such a file exists. Before, the run went on as if one resource had failed, so objects were created that were never saved.
- **Partial provider results are kept.** When ApplyResourceChange returns an error together with a new state, the state is saved before the error is reported, as OpenTofu does: a create's object is saved `tainted` and the next plan replaces it (`must be replaced`); an update's is saved as is. Before, the object was dropped from state while it still existed. Unknown values in such a state are saved as null. (For a `create_before_destroy` replacement the partial new object becomes current, tainted, and the old one, which still exists, is journaled as a pending `replace-destroy`, so the next plan lists it with its id. A failed delete's returned state is not saved: the row stays as it was.)
- **Intent journal.** Before asking a provider to create (or replace-create) or delete an object, oxid writes a `pending_ops` row (run id, address, action, planned object, time); the transaction that saves the result (resource row and history, now one transaction) removes that row (not other runs' rows at the address), and so does a provider error that leaves nothing behind. A `create_before_destroy` replacement's old object is journaled (`replace-destroy`) in the same transaction that saves the replacement, and stays journaled until it is destroyed. Apply checks the journal again once it holds its locks, so a create journaled by a run that held them while this one planned is caught too. A row left over means oxid died in between (`kill -9`, a crash, a lost connection to the provider): the next `plan`, `apply` and `destroy` list those addresses ("it may exist in reality but is not in state") with the commands to resolve them, and `apply` refuses to create anything at them until the object is imported (`oxid import resource <address> <id>`, which clears it) or the row is cleared with `oxid state pending clear <address>`. Migration 7 adds `pending_ops` and `runs.holder` on SQLite and PostgreSQL. The cost on a 1000-resource apply is one small insert per create or delete.

### Security

- SHA-256 and GPG verification of provider downloads, Terraform-compatible `.terraform.lock.hcl` (`zh:` and `h1:` hashes), zip-slip protection when extracting providers, validated provider source names and versions (from configuration, lock file and registry; no path traversal through a version string).
- The GPG keys that verify `SHA256SUMS` come from the registry's own download response, as in Terraform. This protects against a compromised mirror or CDN serving the files, not against a compromised registry.
- Known limits: a package is hashed and then started from the cache directory, so someone who can write there between the two could still swap it; the on-disk schema cache (`.oxid-schema-p*`) in that directory is keyed by the package hash but not otherwise authenticated.
- Cached packages are re-hashed before every start (~0.35 s for the 733 MB AWS provider on Apple Silicon, using the ARMv8 SHA-256 instructions; providers are verified concurrently and alongside state loading).
- `install.sh` verifies the release checksum.
- Database URLs are redacted in output.
- Dependencies updated to their latest compatible versions, clearing the security advisories `cargo audit` reported against them (among them `zip` 2 → 9, used on provider archives, which are verified against the signed `SHA256SUMS` before they are opened; `rustls`, `rustls-webpki`, `h2`, `serde_json`, `url`, `quinn-proto`, `aws-smithy-json`). Four remain, none reachable from oxid: `rsa` (Marvin), `crypto-bigint` (timing) and `curve25519-dalek` (AVX-512 backend, not enabled in oxid's builds) come from the OpenPGP library, which oxid uses only to verify signatures with public keys; the bundled SQLite (`libsqlite3-sys` 0.30, RUSTSEC-2026-0459) can return stale memory when a crafted database and `-wal` file pair is opened, which needs write access to `.oxid/`. Moving to a patched SQLite needs `rusqlite` and `sqlx` upgrades together and is planned for 0.5.1.
- Evaluation errors no longer show secrets: values of sensitive variables, of stored sensitive attributes and of data sources' sensitive attributes in an error (`tonumber(var.db_pw)` gave `cannot convert "SuperSecret..." to a number`, also in `count`, `for_each`, locals and variable type conversion) show as `(sensitive value)`. Known limits: a sensitive resource value created during the same apply is not masked yet, nor are values derived from a secret (`upper(var.pw)`, `base64encode(var.pw)`).
- Providers are reached directly through their own unix socket (go-plugin's, in a per-user temporary directory), as in OpenTofu. Earlier versions forwarded it through a TCP listener on 127.0.0.1 without authentication, so any local user could call a configured provider, and the cloud credentials it holds, while a run was going. Oxid now listens on no port. Known limit: a provider that offers only TCP (go-plugin on Windows) is still reached on the loopback port it opens, without OpenTofu's automatic mTLS.

### Speed

- `plan` and `drift` run in parallel within `--parallelism`, in dependency order, with identical results to a serial run.
- Providers start and configure concurrently.
- Provider schemas are cached on disk, keyed by the verified provider hash; only the resource types a config uses are converted.
- State is read once per run instead of once per resource.
- Instance-level dependencies: a reference whose index is known before planning (`x[count.index]`, `x[each.key]`, `x[each.value]`, `x[0]`, `x["a"]`) waits for that one instance instead of every instance of `x`, so dense `count`/`for_each` configs no longer build a quadratic graph, and `b[0]` starts as soon as `a[0]` is done. Any other index (`x[var.i]`, `x[count.index + 1]`), splats, whole-resource references and references from a resource to its own instances still wait for every instance; `destroy` (and so `destroy -target`, which still removes every instance of a dependent resource) keeps resource-level ordering. `-target` follows the same edges, so `-target=b[0]` plans `a[0]` but not the other instances of `a` (Terraform and OpenTofu include all of them).
- `-target` plans walk only the targets and what they depend on (for `plan --destroy`, what depends on them), and the walker readies a node by counting down its dependencies instead of rescanning them.
- State writes during `apply` and `destroy` are group-committed: journal rows and results queued at the same time are saved in one transaction, and each operation still continues only after its own write committed. If a batch fails, its writes are retried one at a time, so only the failing one is unsaved (errored file, run stops); if its COMMIT fails, so that whether it saved is unknown, none is retried and all of them go to the errored file, and the journal rows of operations it would have started (never sent) are removed so they do not block the next apply. On PostgreSQL, run locks and per-resource run results are written in one statement per run instead of one per resource (on SQLite, run results in one transaction). A first apply on PostgreSQL went from 3.7s to 2.4s at 1000 resources and from 33.8s to 17.7s at 10,000.
- Provider stderr lines below `warn` are classified from their `@level` without a JSON parse.

### Providers

- Any registry namespace via `required_providers`, from `registry.terraform.io`, `registry.opentofu.org` or another host (`host/ns/type`) that serves the provider registry API at `https://<host>/v1/providers/`, including providers without a `provider` block. There is no service discovery (`/.well-known/terraform.json`) or registry authentication yet, so private registries that need either do not work.
- Pre-release provider versions (`4.0.0-beta1`) are selected only when the constraint names that exact version, as in Terraform.
- A provider named `null` can be aliased (`provider = null.west` no longer resolves to `hashicorp/west`).
- Provider aliases: each `(source, alias)` gets its own provider process and configuration.
- Unknown values ("known after apply") are kept distinct from null through evaluation, plan output and provider calls.
- Functions `regex`, `regexall`, `contains`, `alltrue`, `anytrue`, `startswith`, `endswith`, `strcontains`, `min`, `max`, `substr`, `one`, `sum`, `reverse`, `slice` and `zipmap`, with Terraform's results, so validations such as `can(regex(...))` and `contains([...], var.x)` work.
- `||` and `&&` short-circuit, as in Terraform 1.12+ and OpenTofu 1.11: `var.x == null || length(var.x) > 0` no longer fails when `var.x` is null. A skipped right operand must still be a bool (`true || 1` is an error); `null || true` is true and `x && null` false; `alltrue` and `anytrue` take null as false; `toset` sorts bools (`[false, true]`) and puts null last (`[false, true, null]`); `toset` and `tolist` convert mixed strings, numbers and bools to strings (`toset(["b", 1, null])` is `["1", "b", null]`).
- Integers keep every digit up to the 64-bit range (`12345678901234567890`), in literals, `tonumber`, variables, unary `-`, `+`, `-`, `*`, `==`, `<`, `<=`, `>`, `>=`, `format("%d")`, state and output (numeric strings too: `"9223372036854775807" > "9223372036854775806"` and `format("%d", "9223372036854775807")` are exact), instead of becoming floats; whole-number results of other arithmetic (`/`, `max`, `min`) and of `jsondecode` (`1.0`, `2e3`) in that range are integers too. Beyond it numbers are floats (OpenTofu's are exact at any size), never clamped: `1e20` is `100000000000000000000`, not 9223372036854775807 (hcl-primitives 0.1.11 clamped it; oxid builds a patched copy from `vendor/hcl-primitives`), and numbers turned into strings or shown are written in full, without an exponent: a whole float with more than 15 significant digits shows its exact value (`18446744073709551615 + 1` is `18446744073709551616`, not `18446744073709552000`), a shorter one its decimal digits (`1e23` is `100000000000000000000000`), both as in OpenTofu. Negating a number below -9223372036854775808 (`-(18446744073709551615)`) still gives a float.
- `locals` are evaluated; indexed, keyed and splat references (`x[0].id`, `x["k"].id`, `x[*].id`) work.
- Plans send Terraform's proposed new state, which removes perpetual diffs on computed attributes and empty blocks.
- Config values are converted to the provider schema's types.

### Output

- Plans show known output values, and `old -> new` for changed attributes (per key for maps) with `# forces replacement` where it applies.
- "Changes to Outputs" lists only outputs that change against the stored ones, as OpenTofu does: `+` added, `~ old -> new` changed, `- old -> null` removed (all of them for a destroy plan), sensitive ones as `(sensitive value)` (`- pw = (sensitive value) -> null` when removed). A null output is no output, as in OpenTofu: getting a value adds it (`+`), becoming null removes it. Changed lists and maps show OpenTofu's nested diff (changed, added and removed elements, one unchanged element around each change in a list, `# (N unchanged attributes hidden)` in a map), multi-line strings as heredocs with a line diff, and strings are quoted with `\"`, `\n` and `\t` escapes (also after apply and in `oxid output`, where multi-line strings show as `<<EOT` heredocs, as in OpenTofu). It differs from OpenTofu in two details: unchanged map entries are counted as "attributes" (OpenTofu says "elements" for a `map` type), and a changed object in a list is paired with the removed one before it rather than by similarity. A plan right after apply prints "No changes." with no outputs; a plan changing only outputs says that apply saves them without changing infrastructure, and `apply` asks before saving them (`--auto-approve` skips the question); any answer but `yes` writes nothing.
- A replacement counts as one add and one destroy in the plan and apply summaries, as in Terraform.
- Data sources read during the plan are no longer listed as "will be read during apply". A data source that depends on a resource with changes pending (by reference or `depends_on`) is read during apply, as in OpenTofu, even when its arguments are known (`data "local_file" "r" { filename = local_file.f.filename }` no longer fails to read a file not created yet); what uses it sees the value read. A data source depending only on one read during apply is read during the plan when its arguments are known, as in OpenTofu; unlike OpenTofu, an argument taken from one read during apply counts as unknown even where OpenTofu knows it (its configured arguments).
- Sensitive values are marked by reference, as in OpenTofu. A value is marked when the provider schema marks it sensitive, or when its expression (through functions, templates, conditionals, `for` expressions and locals) references a `sensitive = true` variable, `sensitive()`, or a marked part of another resource or data source: `content = random_password.p.result` and `triggers = { x = upper(random_password.p.result) }` are marked, `filename = "out-${random_pet.x.id}.txt"` next to them is not, and neither is a computed attribute such as `id` of a resource whose `prefix` is a secret, nor what uses that id. `nonsensitive()` removes a mark. Marks come from the configuration and schemas only (and variable values, only to tell a list from a single value for `flatten`), so they are the same whether values are known or not, and the plan right after an apply has no changes.
- Marks follow paths, as in OpenTofu: with `obj = { pw = var.secret, name = "n" }`, `local.obj.name`, `local.obj["name"]`, `try(local.obj.name, "z")`, `merge(local.obj, {}).name`, `length(local.obj)`, `keys(local.obj)` and `{ for k, v in local.obj : k => v if k == "name" }` are not marked; with `triggers = { v = var.secret, w = "plain" }` only `triggers["v"]` is, so `null_resource.s.triggers.w` is plain; `[for r in random_password.pc : r.id]` over a counted resource is plain while `r.result` is not. `each.value` carries the marks of its own element of `for_each` (`for_each = { a = var.secret, b = "plain" }` marks `upper(each.value)` in instance `a` only), and a `for_each` value that is itself sensitive (`var.smap` of a sensitive variable, `sensitive(...)`, `toset([var.secret])`, or keys made from secrets) fails with OpenTofu's "Invalid for_each argument" before it is expanded, in every command that expands it (`plan`, `apply`, `graph`, `drift`, `import`, ...; not `destroy` or `plan --destroy`, which need no keys from it), so its keys show nowhere, not even in the `-v` log; secrets inside its elements are allowed (`{ for u in concat(local.users, []) : u.name => u.pw }`). A resource without instances (`count = 0`, or a `for_each` known to be empty) has no values, so nothing of it is marked and a splat over it is a known empty list: `for_each = toset(random_password.z[*].result)` with `count = 0` on `z` plans no instances, as in OpenTofu. Functions keep marks apart where OpenTofu does: `try`, `merge`, `tomap`, `tolist`, `concat`, `flatten`, `values` (in key order), `lookup`, `element` (its index wrapped around the length), `one`, `reverse`, `slice` and `zipmap` keep each element's marks (with `lst = ["plain", var.secret]`, `element(local.lst, 2)`, `lookup(local.obj, "name")`, `values(local.obj)[0]`, `reverse(local.lst)[1]`, `slice(local.lst, 0, 1)`, `zipmap(["a", "b"], local.lst)["a"]`, `flatten([local.lst])[0]` and `concat(local.lst, ["a"])[2]` are plain), `length` and `keys` are plain unless their argument is itself marked, `can` is never marked, and any other function given a value holding a secret marks its whole result, so `jsondecode(join("", [var.secret, ...]))` cannot be used as `for_each` and its keys or length cannot be shown. Where a path cannot be followed exactly, the whole value counts as marked (never less): an element picked by an index that is not a constant (`element(local.lst, length(local.lst) - 1)`), of a list whose length the configuration does not show (`concat(var.list, local.lst)[1]`), a `for` result (whose elements are all marked when one is; a `for` condition is only worked out when it compares the key with constants), an index that is not a constant, or `count`/`for_each` instances referenced without a key. Still refused, as in OpenTofu: a secret in either branch of a conditional, through `coalesce`, templates, `jsonencode`, `length`/`keys` of a sensitive value, splats or indexes of `.result`, `merge` of a value holding one, and whole resource objects. So, unlike OpenTofu, outputs such as `[for v in local.lst : v][1]` reading a plain element next to a secret are refused (declare them `sensitive` or use `nonsensitive()`).
- **Upgrading from a 0.5.0 pre-release:** marks used to be saved per whole top-level attribute (`triggers`); they are now saved as paths (`triggers["v"]`), and a top-level entry still means the whole attribute. A resource whose marks become more precise plans one in-place update that only saves the new marks (no provider call), then "No changes".
- Marked values show as `(sensitive value)` in plan and apply output and `state show` (a marked part in place, e.g. `"v" = (sensitive value)` inside `triggers`), and are left out of saved plan files; the JSON plan (`plan --json`) marks the whole top-level attribute holding a marked part. Apply saves the marks the plan worked out (plus schema-sensitive attributes) with the resource, so a removed resource stays masked after the sensitive variable it showed is gone (its destroyed attributes, maps included, show as `-` lines). An unchanged resource whose marks differ from its saved ones (a variable made `sensitive`, or no longer) plans an in-place update that saves them without calling the provider, as in OpenTofu; a removed resource's secrets do not hold back that update of the resources that stay. Values showing a secret (a `sensitive` variable's value, a schema-sensitive value, or what a removed resource's marks masked) are also masked wherever they show, as a display safety net that never marks or plans anything; it finds a secret only unchanged (not `base64encode`d, for example). `oxid drift` masks changed sensitive values the same way.
- An output whose value references a sensitive value must be declared `sensitive = true`: plan and apply fail with OpenTofu's "Output refers to sensitive values" otherwise (wrap the value in `nonsensitive()` to export it on purpose). Sensitive outputs show as `(sensitive value)` in plans and `<sensitive>` after apply and in the `oxid output` listing; `oxid output NAME`, `oxid output -raw NAME` (new, as `tofu output -raw`) and `--json` show the value, as OpenTofu does.
- Masking matches all secrets in one pass (exact values, plus one Aho-Corasick automaton for those of 4+ characters), and `plan` and `apply` skip masking unchanged resources they do not show (they only check whether their marks changed): a no-op plan of 3000 `random_password` and 3000 resources using them, right after apply, says "No changes", and reference marks cost no measurable time over the value matching they replace.
- `plan --out` writes the file readable by its owner only (0600) and leaves sensitive values out of it (marked `"redacted": true`). Its help no longer says `oxid apply` can use it: apply always makes a new plan.
- `init` says "Using cached provider" for providers it did not download.
- **Secrets in imported Terraform/OpenTofu state were shown in plain text.** `import tfstate`, `init`'s auto-import and `sync` stored the state's `sensitive_attributes` as raw cty paths (`[[{"type":"get_attr","value":"result"}]]`), which oxid could not read, so every mark was dropped: `state show`, `history`, `drift` and `query` on history showed `random_password.result`, `bcrypt_hash` and values copied from them (`triggers["s"]`) in plain text. They are now saved as oxid's marks (`result`, `triggers["s"]`, `input[0]`); a mark oxid cannot read masks its whole top-level attribute (or every attribute but `id`) rather than nothing, and rows still holding cty paths are read the same way. State written without `sensitive_attributes` (Terraform before 0.15): `sync` keeps the marks already saved, `plan` masks what the provider schema marks sensitive, and the next `apply` saves those marks even for unchanged resources, as OpenTofu does; until then, `state show` and `history` of a freshly imported row show schema-sensitive values (oxid starts no provider for them). `drift` also masks what the provider schema marks sensitive.
- `oxid history` (text and `--json`) masks sensitive values as `(sensitive value)`, as `state show` does: by the resource's saved marks and wherever a value of any resource's sensitive attribute shows. History rows written by `apply`, `import tfstate`, `init` and `sync` are now stored with marked values masked, so a resource's history stays masked after it is destroyed; rows written by earlier versions for a resource no longer in state are masked only where they show a value still in state. The `id` attribute is never masked. `oxid query` returns stored rows as they are, by design: `resources.attributes_json` holds sensitive values in plain text, as Terraform state does.

### Fixed

- Parallel walker started a node once per duplicate edge and could count a skipped node twice.
- Failed applies printed success counts and exited 0.
- `oxid query` on SQLite silently dropped rows that failed to evaluate; the error is now returned.
- A provider that crashed during a call (e.g. `random_integer` with `min`/`max` near the 64-bit limits panics the random provider) left oxid printing "Still creating..." forever; the call now fails.
- A targeted apply failed with `output "c" is still unknown after apply` on outputs depending on something untargeted, and read untargeted data sources (printing "Reading..." for them); like the plan and OpenTofu, it skips both, silently.
- Under `-target` an output is planned only when all its dependencies are in the target set (targets and what they depend on), and left as it was otherwise. OpenTofu 1.11.5 plans it when any dependency is targeted, so with `null_resource.b` not yet in state, `tofu apply -target=null_resource.a` saves `both = "${null_resource.a.id}-${null_resource.b.id}"` as `tostring(null)`; oxid keeps its stricter rule rather than save such a value. Outputs without dependencies are skipped by both.
- `oxid output` shows values as OpenTofu does (`q = "say \"hi\""`, heredocs, `[...]` and `{...}`) instead of unescaped strings and JSON; a removed null map entry in a plan shows `- w = null`, not `- w = null -> null`.
- `oxid plan --json` printed "Refreshing state..." and data source progress before the JSON on stdout; stdout now holds only the JSON (progress goes to stderr), with `--out` too. Warnings and `-v` logs go to stderr for every command.
- `required_version` was ignored. It constrains the Terraform/OpenTofu CLI, which oxid is not, so oxid does not enforce it (that would refuse configurations written for Terraform 1.12+); when the constraint excludes OpenTofu 1.11.5, whose language oxid follows, every command prints a warning naming it. An invalid constraint is reported the same way.
- `oxid drift` listed a resource deleted outside oxid twice and counted it twice.
- `oxid watch` read `elapsed_secs`; Terraform and OpenTofu write `elapsed_seconds`, so every duration showed 0.0s.
- `oxid watch` counted a resource twice (once planned, once applied): "Watched 2 resource(s)" for a one-resource apply.
- `count` refused a numeric string (`count = var.n` with an untyped variable set by `TF_VAR_n=2`); it converts it to a number, as in OpenTofu.
- `oxid graph` labelled data sources `data.data.<type>.<name>`.
- A replacement's new object was recorded in resource history as `update`; it is `replace-create` (after `replace-destroy`, or before it with `create_before_destroy`), shown as `+  replace` by `oxid history`. Earlier rows are not rewritten.
- The `oxid history` footer offered `-n 50` "for more" even when every row was shown; it does so only when more rows exist.
- `-c <file>` failed with "Not a directory"; a single `.tf` or `.tf.json` file now loads alone, with the `.tfvars` of its directory.
- `oxid state unlock` reported "Released lock" when there was none; it now says there was nothing to release (exit 0).
- `oxid providers` listed only `provider` blocks; it now lists every required provider (`required_providers` and `provider` blocks, and, as in OpenTofu, providers only implied by resource and data source types: `null_resource` needs `hashicorp/null`) with its source address, constraint and the version locked in `.terraform.lock.hcl`, or "not installed". `oxid init` installs implied providers too.
- `oxid query` printed columns in alphabetical order; they keep their `SELECT` order in table, JSON and CSV output. Columns sharing a name (`SELECT b, a, b`) were shown once; every column is kept, a repeated name renamed `name_2`, `name_3`, ... (skipping names the query already uses) in all three formats, so JSON objects have one key per column. `WITH ... SELECT` queries are allowed; both backends still run them read-only, so a data-modifying CTE fails.
- Terraform's single-dash long flags work: `-refresh=false`, `-auto-approve`, `-target=ADDR`, `-out=FILE`, `-json`, `-destroy`, `-detailed-exitcode`, `-parallelism=N` (as well as `-upgrade`, `-raw` and `-force`). `-target=x` was read as `-t arget=x` and matched nothing. Arguments after `--` are left as they are. The global options `-c`/`--config`, `-w`/`--working-dir` and `-p`/`--parallelism` work before or after the subcommand (`oxid plan -parallelism=5`, `oxid plan -c .`).
- `oxid init` on a project OpenTofu initialized added `registry.terraform.io` entries to `.terraform.lock.hcl`, after which `tofu plan` and `tofu state list` failed with "Required plugins are not installed". A source without a host (`hashicorp/null`) now comes from registry.opentofu.org when the lock file pins it only there, as OpenTofu reads it, so the lock file keeps working for OpenTofu.
- `oxid state list` showed the provider of rows imported from Terraform or OpenTofu state as `null"]` (from `provider["registry.opentofu.org/hashicorp/null"]`); it shows `null`. `oxid drift` also reads such rows' provider correctly when the resource is no longer configured.
- `resource_history.run_id` was always NULL and `run_resources` empty: `apply` and `destroy` now record their run on every history row and each changed resource's result (`succeeded`, `failed` or `skipped`) in `run_resources`, with the action as a word (`create`, `update`, `delete`, `replace`), as in `resource_history`. `oxid sync` records a `sync` run too, and its history rows carry its id.
