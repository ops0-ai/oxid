# Using oxid from an agent

The commands, output and exit codes an AI agent or CI job can rely on. Everything here works in
oxid 0.8.0 unless it says 0.9.0-rc.1.

```bash
export OXID_AGENT_ID=my-agent            # on every lock and run row (0.8)
oxid plan --detailed-exitcode            # 0 no changes, 1 error, 2 changes
oxid plan --json                         # Terraform's JSON plan format
oxid apply -json -auto-approve           # streaming JSON lines, as tofu apply -json
oxid apply --auto-approve -input=false -lock-timeout=5m
oxid apply --auto-approve --reason "rotate the api token"   # 0.9.0-rc.1: stored in runs.reason
oxid output --json
oxid validate -json                      # in the format of tofu validate -json
oxid query --format json "SELECT address, resource_type FROM resources"
oxid query --schema                      # the tables and columns a query can read
oxid drift                               # exit 2 when real infrastructure drifted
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
  them out of chat transcripts and commits.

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

## Who ran it (0.9.0-rc.1)

From 0.9.0-rc.1, every run row also records who or what started it: `initiator_kind` (`agent`,
`ci`, `human` or `unknown`), the agent (from `OXID_AGENT_ID` or `AI_AGENT`, or detected from the
variables Claude Code, Gemini CLI, Cursor and Codex set), the CI system and run URL, the OS user and
host, the reason, and the saved plan it applied. See
[run provenance](commands.md#run-provenance-who-and-what-ran-it) for every column.

All of it, `OXID_AGENT_ID` included, is self-reported: **attribution, not authentication**. Anyone
who can start oxid can set these variables. On PostgreSQL, give each agent its own database login:
`db_user` records the login that wrote each run row.
