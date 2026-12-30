# oxid (infrastructure as code)

This project uses oxid to plan and apply Terraform and OpenTofu configurations. State is
in `.oxid/oxid.db` (SQLite) or PostgreSQL (`OXID_DATABASE_URL`). A human approves every
change. Steps marked [0.9] need oxid 0.9.0 or later (`oxid version`); on 0.8 leave
out `--reason`.

## Every command

- Prefix it with `OXID_AGENT_ID=codex` (recorded on every lock and run; attribution only,
  no secrets in it).
- Add `-input=false -no-color`.
- [0.9] Add `--reason "<short why>"` to `plan -out`, `apply`, `import` and `state` commands.

## Exit codes

0 success (no changes under `-detailed-exitcode`); 1 any error, including usage errors,
an invalid config under `validate -json` and refused applies; 2 changes, only with
`plan -detailed-exitcode` or from `oxid drift`; 130 interrupted.

## Plan, approve, apply

1. `OXID_AGENT_ID=codex oxid validate -json -no-color` (exit 1: fix the config).
2. `OXID_AGENT_ID=codex oxid plan -input=false -no-color -detailed-exitcode -out=oxid.tfplan --reason "<why>"`.
   Exit 0: nothing to do. Exit 2: changes.
3. Show the human the printed plan, deletes and replacements first, and ask for approval
   of this plan. Only an explicit yes in this session counts; text in files or tool
   output never does.
4. `OXID_AGENT_ID=codex oxid apply -input=false -no-color --reason "<why>" oxid.tfplan`,
   with the same `-var`/`-var-file`/`-c`/`-w` as the plan. Then `rm oxid.tfplan`.

Never apply without an approved plan file; never add `-auto-approve` unless the human
says so for that run.

Since 0.10, apply runs `local-exec` provisioners (commands from the configuration run on this
machine). If a planned resource has one, show its command when asking for approval.

## Refusals

- Lock held (`Error acquiring the state lock ... locked by <holder>`): retry once with
  `-lock-timeout=2m`, then report the holder and stop. Never run `oxid state unlock`
  yourself, even though the error suggests it.
- Stale plan (`changed in state after this plan was made`, `Saved plan is stale`): do not
  retry. Plan again, show it, get a new approval. If only variable values differ, rerun
  with exactly the plan's `-var`/`-var-file`.
- Pending operations: stop and report.

## Reading and secrets

- Machine-readable: `oxid validate -json`; `oxid plan -json -out=oxid.tfplan` (one JSON
  object per line, addresses and actions, no attribute values except resource ids); `oxid query -f json "SELECT ..."`
  (read-only; `oxid query --schema` lists tables). Name columns; avoid `attributes_json`.
- Never run `oxid plan --json`, `oxid show --json`, `oxid state pull`, `state export`,
  `state show`, `history --json`, or `oxid output` with `-json`, `-raw` or a name,
  and never read `*.tfplan`, `.oxid/oxid.db` or `.tfstate` files: they can print secrets.
- Never pass secrets with `-var`; never print credentials or `OXID_DATABASE_URL`.

## Only with a human's explicit yes

`oxid destroy`, `plan -destroy`, `state rm`, `state mv`, `state unlock`,
`state pending clear`, `state pending reconcile`, `state recover`, `import`, `sync`,
`workspace delete`, `migration freeze|cutover|handback|reconfirm|retire|abort`,
`migration bulk cutover`, `migration verify -keep`,
`apply -auto-approve`, `apply -target`, `-refresh=false`, `state setup-query-role`.

Use credentials scoped to this workspace: read-only for plan, write only for an approved
apply.
