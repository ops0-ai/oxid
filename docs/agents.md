# Using oxid from an agent

The commands, output and exit codes an AI agent or CI job can rely on. Everything here works in oxid 0.8.0 unless it says 0.9.0, 0.10.0 or a 0.11 release.

```bash
export OXID_AGENT_ID=my-agent            # on every lock and run row (0.8)
oxid plan --detailed-exitcode            # 0 no changes, 1 error, 2 changes
oxid plan --json                         # Terraform's JSON plan format
oxid apply -json -auto-approve           # streaming JSON lines, as tofu apply -json
oxid apply --auto-approve -input=false -lock-timeout=5m
oxid apply --auto-approve --reason "rotate the api token"   # 0.9.0: stored in runs.reason
oxid output --json
oxid validate -json                      # in the format of tofu validate -json
oxid query --format json "SELECT address, resource_type FROM resources"
oxid query --schema                      # the tables and columns a query can read
oxid drift                               # exit 2 when real infrastructure drifted
oxid state list --json                   # 0.10.0: one JSON document, values masked
oxid drift --json                        # 0.10.0: resource_drift, masked; still exit 2 on drift
```

## Exit codes

| Code | Meaning |
|---|---|
| 0 | Success (with `-detailed-exitcode`: no changes) |
| 1 | Any error, including a usage error such as an unknown flag (since 0.8.0; it was 2 before) |
| 2 | Changes to apply (`plan -detailed-exitcode`), or drift (`oxid drift`) |
| 130 | Interrupted (Ctrl-C): providers are asked to stop, finished work is saved and the locks are released |

## Output

- With `-json` or `--json`, standard output holds only the JSON; progress and errors go to standard error.
- `-input=false` never waits for input: an apply without `-auto-approve` fails at once.
- `plan --json`, `show --json` and saved plan files contain secret values, as Terraform's do. Keep
  them out of chat transcripts and commits. From 0.11.3 agent mode refuses to print them when
  they hold one (below).
- 0.10.0: `init`, `refresh`, `taint`, `untaint`, `import`, `state list|show|rm|mv|unlock|replace-provider|migrate`,
  `workspace *`, `providers` and `drift` take `--json` and print one document whose values are
  always masked. When they fail, the document is `{"format_version": "1", "error": {"code",
  "message", "hint", "next", "details"}}`: act on `code` and `next` (`fix`, `retry`, `replan`,
  `ask_human`, or `unknown`: read the message), never on the message text otherwise. An `unsupported` code means oxid cannot do this yet:
  ask a human, do not work around it. See
  [JSON output and error codes](commands.md#json-output-and-error-codes).

## Provisioners (0.10.0)

`local-exec` provisioners run on apply and destroy, whoever starts oxid: an agent that writes a
configuration and applies it can run any program through it, with oxid's environment, database
variables and cloud credentials included. Plan to a file and have a human review it before an
agent applies it. See [state and safety](state-and-safety.md#provisioners-run-what-the-configuration-names).

## Locks and refusals

- Each apply locks only the resources it changes, so agents on different resources run at the same
  time. A blocked run names the agent that holds the lock. `-lock-timeout=<duration>` makes it wait
  for the lock instead; if the holder changed that resource, the run is then refused as `plan_stale`
  and must plan again. Apply with `-target` when each agent owns only some resources: an apply plans
  every resource, and could undo another agent's change. A full `oxid destroy`, `sync`, `import
  tfstate` and some `state` commands lock the whole workspace.
- An apply that reads a resource another run is changing is refused.
- An apply whose plan went stale is refused instead of writing over newer work, and the error gives
  the command to plan again.
- `runs.agent_id` records which agent ran what, refused applies included, and `runs.error_code` why
  a run failed or was refused (`lock_held`, `plan_stale`, ...). The next command reports a run that
  crashed and what it left unsaved.
- For a human checkpoint: `oxid plan -out=tfplan`, review with `oxid show tfplan`, then
  `oxid apply tfplan` applies exactly that plan, or refuses if the state, configuration, variable
  values, lock file, workspace or oxid version changed since.

## Agent mode (0.11)

oxid is in agent mode when `OXID_AGENT_ID` is set, or when it detects an agent runtime (the
variables Claude Code, Gemini CLI, Cursor, Codex or `AI_AGENT` set; `OXID_AGENT_DETECT=0` turns
detection off, and from 0.11.2 the run records that it did, as `agent_mode` in
`provenance_json`). In agent mode these are refused, for a person to run instead:

- `-allow-stale` and `-allow-stale-for` (overriding the stale-config guard), `apply -take-over`,
  `-force` on `oxid state export` and `oxid apply` (overriding the `backend_changed` check),
  `oxid workspace pin` and `unpin`: `approval_required`;
- from 0.11.2, also `approval_required`: `-adopt-lineage`, `-allow-empty-state`,
  `-allow-shared-objects`, `oxid sync` (from 0.11.3 only of a file or standard input, into a copy
  oxid may write, or with `-adopt-lineage`), `oxid import tfstate`, `oxid workspace delete -force`,
  `oxid state rm`, `mv`, `unlock -run`, `pending clear`, `export`, `recover`,
  `replace-provider`, `setup-roles`, `setup-query-role`, `grant-writer` and `revoke-writer`,
  `OXID_INSECURE_SKIP_PROVIDER_SIGNATURE`, a `dev_overrides` entry of the CLI configuration, and
  installing a provider the lock file does not name from a local directory (`-plugin-dir`, a
  `filesystem_mirror`);
- `oxid state encryption rotate-key`, `rekey` and `disable`: `human_only_command`;
- from 0.11.3, the `output` and `show` forms that would print a sensitive value in plain text,
  with `sensitive_output` and no value printed: `oxid output NAME`, `output -raw NAME` and
  `output -json NAME` of a sensitive output, `output -json` when any output is sensitive,
  `show -json` of a state with a sensitive output or attribute, and `show -json PLANFILE` and
  `plan --json` when the plan holds a sensitive value, and any form of `output` whose value
  contains a marked attribute's or a sensitive output's value. A sensitive output read through
  `terraform_remote_state` is not marked, so the plan, and each apply's run, record where it
  holds one (the resource attribute or output, never the value): `show -json` of the state and
  of the plan file, `plan --json` and every form of `output` that would print a value there are
  refused. The places form one current set, kept in the newest run that wrote state: an apply
  carries every place forward and replaces only those of the resources it creates, and of the
  resources it planned unchanged and the outputs it evaluated when its plan read every remote
  state (so `-refresh=false`, a targeted apply or a failed resource change keeps them). `oxid state mv` moves the places with
  the rows, `moved` blocks too, and `oxid state rm` drops them. `oxid output` alone otherwise
  shows `<sensitive>`, and plain `plan` is allowed.

  Not covered: `oxid query` and `oxid state show` print what the state holds masked by marks
  only. A secret oxid holds no mark for, or one changed on the way (`base64encode(var.pw)` in an
  output not marked sensitive), still shows, as does a remote state secret in a state imported
  from Terraform before an oxid apply planned it, or in a copy the plan could not yet know
  (an attribute known only after apply, such as `terraform_data`'s `output`, read by another
  output).

From 0.11.3, `oxid sync` without a file runs in agent mode into a new workspace or a mirror,
keeping a mirror current from the configured backend; into a workspace oxid owns it is refused
(`mirror_workspace`), as for anyone.

A `stale_config` refusal tells the agent to rebase onto the commits that wrote the resources, or
to ask (`next: "ask_human"`): see [safe concurrency](concurrency.md).

Agent mode is not a security boundary: an agent that controls its environment can unset these
variables, and one with the backend's credentials can pull the Terraform state into a local file,
delete the `backend` block and import a copy it may write. The refusals above cover `output` and
`show`, not `oxid query`, which masks values by their sensitive marks only, so a secret stored
without a mark (an attribute the provider schema does not mark sensitive, a remote state's
sensitive output copied into a resource) shows in a query of unencrypted state. The control that holds is encrypting the state
([encryption at rest](encryption.md)) and withholding the key from the agent.

## Who ran it (0.9.0)

From 0.9.0, every run row also records who or what started it: `initiator_kind` (`agent`,
`ci`, `human` or `unknown`), the agent (from `OXID_AGENT_ID` or `AI_AGENT`, or detected from the
variables Claude Code, Gemini CLI, Cursor and Codex set), the CI system and run URL, the OS user and
host, the reason, and the saved plan it applied. See
[run provenance](commands.md#run-provenance-who-and-what-ran-it) for every column.

All of it, `OXID_AGENT_ID` included, is self-reported: **attribution, not authentication**. Anyone
who can start oxid can set these variables. On PostgreSQL, give each agent its own database login:
`db_user` records the login that wrote each run row.
