# Two AI agents, one workspace

`demo.sh` runs two agents against one oxid workspace with SQLite state, on your machine. It needs no
cloud account: it uses `hashicorp/random`, `hashicorp/time` and the built-in `terraform_data`.
It takes about 17 seconds once the providers are cached. It exits non-zero if any expectation
fails, so CI can run it.

![agent-a and agent-b apply at the same time; agent-b is refused on the key agent-a holds; oxid query lists every run](demo.gif)

The GIF is a shorter version of steps 1, 2 and 4, recorded from real runs of oxid 0.9.0-rc.2 by
[`gif/demo.tape`](gif) (`vhs examples/agents/gif/demo.tape` from the repository root, with vhs and
tmux installed, after one run of `demo.sh` has cached the providers). Its panes show only the
progress and result lines, without ids, timings and the lock holder's pid and host id.

What it shows, step by step:

1. **Two agents change different resources at the same time.** `agent-a` rotates the API token
   (`--reason "rotate the api token"`) while `agent-b` adds a cache (`--reason "add a cache"`).
   Each change takes 5 seconds (a `time_sleep`). Both applies succeed because oxid locks only the
   resources a run changes. The script reads both runs' `started_at` and `completed_at` from the
   `runs` table and fails unless they overlap by more than a second. In the runs we made, they
   overlapped by 5 seconds.
2. **A conflicting change is refused.** Both agents rotate the token. `agent-b` starts once
   `agent-a` holds its locks, and it is refused at once (`lock_held`), with the holder's name.
   oxid's default `-lock-timeout` is `0s`. With `-lock-timeout=30s`, `agent-b` waits for the lock.
   Then it is refused as `plan_stale`, because `agent-a` changed the token after `agent-b` planned.
   We checked this by hand. The script does not test it.
3. **A stale saved plan is refused.** `agent-a` saves a plan (`plan -out=app.plan`) for
   `terraform_data.app_config`, which reads the cache. Then `agent-b` changes the cache.
   `oxid apply app.plan` is refused (`plan_stale`) and nothing changes (the script checks that
   `terraform_data.app_config` was not created). `agent-a` plans again
   and applies.
4. **Who did what.** `oxid query` lists every run, refused ones too: the agent, the operation,
   the status, the error code, the reason and the host name. A join of `resource_history` with
   `runs` shows which agent changed which resource, and why.

## Is this really concurrent on SQLite?

Yes, for processes on one machine that share one `.oxid/oxid.db` file. oxid keeps the database
in WAL mode. Locks are rows in `resource_locks`, and they are taken in one short
`BEGIN IMMEDIATE` transaction, so the database is locked for milliseconds and not for the whole
run. Each state write is also a short transaction.

When another process is writing, SQLite waits up to 5 seconds (rusqlite's busy timeout). If the
database is still busy when oxid takes its locks, the apply is refused with `state_busy`, unless
`-lock-timeout` is longer than 5 seconds: then oxid keeps retrying until that runs out. A state
write later in the run that stays busy for 5 seconds fails the run instead.

For agents on different machines, use PostgreSQL (`OXID_DATABASE_URL`, see
[docs/postgresql.md](../../docs/postgresql.md)). The same per-resource locks apply. This demo
does not test PostgreSQL.

## Prerequisites

- oxid **0.9.0-rc.1 or later**. Run provenance (`reason`, `agent`, `hostname` in `runs`) is new in
  0.9.

  ```bash
  curl -fsSL https://raw.githubusercontent.com/ops0-ai/oxid/main/install.sh | OXID_VERSION=v0.9.0-rc.1 bash
  ```

- `bash`, `awk` and network access to registry.terraform.io. The first run downloads the two
  providers into `examples/agents/.cache/` (git-ignored), and later runs copy them from there.
- macOS or Linux.

## Run it

```bash
./examples/agents/demo.sh                          # uses oxid from PATH
OXID=./target/release/oxid ./examples/agents/demo.sh   # or a build of your own
KEEP=1 ./examples/agents/demo.sh                   # keep the work directory, with every command's full log
```

The script copies `main.tf` into a new `mktemp -d` directory and runs everything there: the state
database, the saved plan and the logs stay in that directory. Outside it, the script writes only the
provider cache (`examples/agents/.cache/`) and, on the first run, `examples/agents/.terraform.lock.hcl`,
which later runs reuse. Both are git-ignored. The providers also leave small empty `plugin*`
files in `$TMPDIR`. It unsets
`OXID_DATABASE_URL`, so state is always SQLite.

The commands each agent runs, in the work directory (`as AGENT` sets `OXID_AGENT_ID=AGENT`):

```bash
oxid init
as setup   oxid apply -auto-approve -target=random_password.api_token --reason "first token"

# 1. at the same time
as agent-a oxid apply -auto-approve -target=random_password.api_token -var token_version=2 --reason "rotate the api token" &
as agent-b oxid apply -auto-approve -target=terraform_data.cache --reason "add a cache" &

# 2. agent-b starts once agent-a holds its locks
as agent-a oxid apply -auto-approve -target=random_password.api_token -var token_version=3 --reason "rotate the api token again" &
as agent-b oxid apply -auto-approve -target=random_password.api_token -var token_version=3 --reason "rotate the api token after an alert"

# 3.
as agent-a oxid plan -target=terraform_data.app_config -var token_version=3 -out=app.plan --reason "publish the app config"
as agent-b oxid apply -auto-approve -target=terraform_data.cache -var cache_size=large --reason "grow the cache"
as agent-a oxid apply -var token_version=3 app.plan --reason "publish the app config"     # refused: plan_stale

# 4.
oxid query "SELECT agent_id, operation, status, error_code, reason, hostname FROM runs ORDER BY started_at"
oxid query "SELECT h.address, h.action, r.agent_id, r.reason FROM resource_history h JOIN runs r ON r.id = h.run_id ORDER BY h.captured_at"
```

Each agent applies with `-target`, so it changes only its own resources. Without `-target`, an
apply plans every resource from that agent's variable values, and it could undo the other agent's
change.

## Expected output

This is from a real run of `demo.sh` with oxid built from main (0.9.0-rc.2, unreleased) on macOS
(arm64), run with `USER=demo`. The v0.9.0-rc.1 release also prints the saved plan's
`Plan: 1 to add` line before the stale-plan refusal. The machine's host name and host id are replaced here with `<host>` and
`<host-id>`. The ids, timestamps, user, host name and pid will differ on your machine.

```text

=== 0. init (providers are cached in .cache/) and a first token
  [setup] Plan: 2 to add, 0 to change, 0 to destroy.
  [setup] time_sleep.token_rotation: Creating...
  [setup] time_sleep.token_rotation: Creation complete after 5s [1/2] [id=2026-12-21T04:22:43Z]
  [setup] random_password.api_token: Creating...
  [setup] random_password.api_token: Creation complete after 0s [2/2] [id=none]
  [setup] Apply complete! Resources: 2 added, 0 changed, 0 destroyed. Total time: 5s.

=== 1. agent-a rotates the token while agent-b adds a cache, at the same time
  [agent-a] Plan: 2 to add, 0 to change, 2 to destroy.
  [agent-a] random_password.api_token (destroy): Destroying...
  [agent-a] random_password.api_token (destroy): Destruction complete after 0s [1/3]
  [agent-a] time_sleep.token_rotation: Replacement complete after 5s [2/3] [id=2026-12-21T04:22:48Z]
  [agent-a] random_password.api_token: Creating...
  [agent-a] random_password.api_token: Creation complete after 0s [3/3] [id=none]
  [agent-a] Apply complete! Resources: 2 added, 0 changed, 2 destroyed. Total time: 5s.
  [agent-b] Plan: 2 to add, 0 to change, 0 to destroy.
  [agent-b] time_sleep.cache_warmup: Creating...
  [agent-b] time_sleep.cache_warmup: Creation complete after 5s [1/2] [id=2026-12-21T04:22:48Z]
  [agent-b] terraform_data.cache: Creating...
  [agent-b] terraform_data.cache: Creation complete after 0s [2/2] [id=23de2f6f-5569-4cf8-8056-fbc36f6ec268]
  [agent-b] Apply complete! Resources: 2 added, 0 changed, 0 destroyed. Total time: 5s.
Both succeeded. Their runs, from the state database:
AGENT_ID | STATUS    | STARTED_AT                       | COMPLETED_AT                    
---------+-----------+----------------------------------+---------------------------------
agent-b  | succeeded | 2026-12-21T04:22:43.244899+00:00 | 2026-12-21T04:22:48.250148+00:00
agent-a  | succeeded | 2026-12-21T04:22:43.253984+00:00 | 2026-12-21T04:22:48.339542+00:00

(2 rows)
The two runs overlapped for 5.0s.

=== 2. both agents rotate the token: the second is refused
  [agent-a] Plan: 2 to add, 0 to change, 2 to destroy.
  [agent-a] random_password.api_token (destroy): Destroying...
  [agent-a] random_password.api_token (destroy): Destruction complete after 0s [1/3]
  [agent-a] time_sleep.token_rotation: Replacement complete after 5s [2/3] [id=2026-12-21T04:22:53Z]
  [agent-a] random_password.api_token: Creating...
  [agent-a] random_password.api_token: Creation complete after 0s [3/3] [id=none]
  [agent-a] Apply complete! Resources: 2 added, 0 changed, 2 destroyed. Total time: 5s.
  [agent-b] Error: Error acquiring the state lock: random_password.api_token is locked by demo@<host> pid=68251 host=<host-id> id=68a79f4e agent=agent-a since 2026-12-21T04:22:48.415741+00:00. Wait for that run to finish (or retry with -lock-timeout=<duration>), or if it crashed run `oxid state unlock random_password.api_token`.

=== 3. agent-a saves a plan; agent-b changes what it reads; the saved plan is refused
  [agent-a] Saved plan to app.plan. To view: oxid show app.plan. To apply exactly this plan: oxid apply app.plan
  [agent-a] Plan: 1 to add, 0 to change, 0 to destroy.
  [agent-b] Plan: 0 to add, 1 to change, 0 to destroy.
  [agent-b] terraform_data.cache: Update complete after 0s [1/1] [id=23de2f6f-5569-4cf8-8056-fbc36f6ec268]
  [agent-b] Apply complete! Resources: 0 added, 1 changed, 0 destroyed. Total time: 0s.
  [agent-a] Error: terraform_data.cache (read by terraform_data.app_config) changed in state after this plan was made (another run?). Plan again: run `oxid plan -target=terraform_data.app_config -out=app.plan`, then `oxid apply app.plan`, with the same -var, -var-file, -c and -w options as before. Pull first if your checkout may be older than the change that made this plan stale: a plan made from it would revert that change.
agent-a plans again, from the state as it is now, and applies:
  [agent-a] Plan: 1 to add, 0 to change, 0 to destroy.
  [agent-a] terraform_data.app_config: Creating...
  [agent-a] terraform_data.app_config: Creation complete after 0s [1/1] [id=9a88ce78-6b55-45ab-9177-6890dc08ac85]
  [agent-a] Apply complete! Resources: 1 added, 0 changed, 0 destroyed. Total time: 0s.

=== 4. who did what: oxid query
AGENT_ID | OPERATION | STATUS    | ERROR_CODE | REASON                              | HOSTNAME
---------+-----------+-----------+------------+-------------------------------------+---------
setup    | apply     | succeeded | NULL       | first token                         | <host>  
agent-b  | apply     | succeeded | NULL       | add a cache                         | <host>  
agent-a  | apply     | succeeded | NULL       | rotate the api token                | <host>  
agent-a  | apply     | succeeded | NULL       | rotate the api token again          | <host>  
agent-b  | apply     | refused   | lock_held  | rotate the api token after an alert | <host>  
agent-a  | plan      | succeeded | NULL       | publish the app config              | <host>  
agent-b  | apply     | succeeded | NULL       | grow the cache                      | <host>  
agent-a  | apply     | refused   | plan_stale | publish the app config              | <host>  
agent-a  | plan      | succeeded | NULL       | publish the app config              | <host>  
agent-a  | apply     | succeeded | NULL       | publish the app config              | <host>  

(10 rows)
ADDRESS                   | ACTION          | AGENT_ID | REASON                    
--------------------------+-----------------+----------+---------------------------
time_sleep.token_rotation | create          | setup    | first token               
random_password.api_token | create          | setup    | first token               
random_password.api_token | replace-destroy | agent-a  | rotate the api token      
time_sleep.token_rotation | replace-destroy | agent-a  | rotate the api token      
time_sleep.cache_warmup   | create          | agent-b  | add a cache               
terraform_data.cache      | create          | agent-b  | add a cache               
time_sleep.token_rotation | replace-create  | agent-a  | rotate the api token      
random_password.api_token | replace-create  | agent-a  | rotate the api token      
random_password.api_token | replace-destroy | agent-a  | rotate the api token again
time_sleep.token_rotation | replace-destroy | agent-a  | rotate the api token again
time_sleep.token_rotation | replace-create  | agent-a  | rotate the api token again
random_password.api_token | replace-create  | agent-a  | rotate the api token again
terraform_data.cache      | update          | agent-b  | grow the cache            
terraform_data.app_config | create          | agent-a  | publish the app config    

(14 rows)

PASS: every expectation held (17s).
```

The script prints a shortened version of each command's output. Run with `KEEP=1` to read the full
logs (`a1.log`, `b2.log`, ...) in the work directory.

## What it does not show

- **Agents on different machines.** For that you need PostgreSQL. Locks from another host
  expire 10 minutes after their last renewal, and a running apply renews its locks.
- **Authentication.** `agent_id`, `reason`, `os_user` and `hostname` are self-asserted: any
  process can set `OXID_AGENT_ID`. On PostgreSQL, `db_user` records the database login that
  wrote each row.
- **How an agent should merge another agent's variables.** The agents here pass `-var` on the
  command line. In a real repository, each agent would commit its change, and the next agent
  would pull it before it plans.

## Cleanup

There is nothing to destroy. All the resources are local: random strings, timers and
`terraform_data`. Each run deletes its own work directory when it exits. To remove the provider
cache too:

```bash
rm -rf examples/agents/.cache
```
