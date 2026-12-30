# PostgreSQL for teams

Shared state in PostgreSQL.

### PostgreSQL for Teams

```bash
export OXID_DATABASE_URL="postgres://user:pass@host:5432/dbname"
oxid init   # tables created automatically
```

Tables go in the `public` schema unless `OXID_DATABASE_SCHEMA` names another, so several states
can share one database.

oxid needs PostgreSQL 13 or newer from 0.11.2: its write functions use `gen_random_uuid()`,
built into PostgreSQL from 13. oxid 0.11.1 and older ran on PostgreSQL 12 too. On an older
server, 0.11.2 refuses when it connects, before it reads, creates or installs anything, so a
database 0.11.1 uses on PostgreSQL 12 stays as it is and 0.11.1 keeps working on it.

TLS is verified by default. For a server that is not local, oxid connects with
`sslmode=verify-full` unless the URL (or a valid `PGSSLMODE`) sets `sslmode`: TLS is required and the
server's certificate and host name are checked against the Mozilla root certificates plus any
`sslrootcert=<file>` in the URL. Managed databases whose certificates a private CA signs need
that CA bundle, e.g. Amazon RDS:
`postgres://user:pass@db.xxxx.rds.amazonaws.com/dbname?sslrootcert=/path/global-bundle.pem`.
`localhost`, loopback addresses and unix sockets keep the old default (`prefer`: TLS if the
server offers it, unverified). An explicit weaker `sslmode` (`disable`, `allow`, `prefer`,
`require`, `verify-ca`) is honoured, with a warning naming where it came from (the URL or
`PGSSLMODE`) whenever the server is not local; the warning also names `OXID_STATE_ENCRYPTION_KEY`
when it is set, since the key is sent over that connection. The same applies to
`OXID_QUERY_DATABASE_URL`.

**Encryption.** From 0.11, configure a key (`OXID_STATE_PASSPHRASE`, or an `encryption` block
with `pbkdf2`, `aws_kms` or `gcp_kms`) and oxid encrypts the secrets in its state on the client:
sensitive attributes, values that hold a secret, provider private data, the journal and sensitive
outputs. The key never reaches the server. See [encryption at rest](encryption.md).

A workspace that is not encrypted keeps 0.10's behaviour: only its sensitive outputs are
encrypted, with pgcrypto (`pgp_sym_encrypt`, AES-256) under the passphrase in
`OXID_STATE_ENCRYPTION_KEY`. Set it to a long random secret (e.g. `openssl rand -hex 32`), the
same for everyone who applies to this state, and keep it out of the database URL. Without it, an
apply that has a sensitive output fails at the end (its resources are saved) and the output is not
stored. That key is sent to the database server with each statement that encrypts or decrypts, so
whoever can read the server's statement logs can see it. If the database does not have pgcrypto
yet, oxid creates it in `public` when a migration is pending (run `CREATE EXTENSION pgcrypto WITH
SCHEMA public` yourself if oxid's user may not); if it already exists in another schema, oxid uses
it there. Resource attributes of such a workspace are stored as plain JSON, as in Terraform state:
protect the database accordingly. `oxid query` and its role never see secrets (below); oxid's own
database user, a superuser, the server's backups and replicas do.

`oxid query` only runs read-only statements (on PostgreSQL, inside a read-only transaction, with a
statement timeout of 30s, or `OXID_QUERY_TIMEOUT` such as `2min` or `90` (seconds); the timeout is reliably
enforced only with the login setup below, since under `SET ROLE` a query that switches back to
oxid's user can lift it). `OXID_QUERY_DATABASE_URL` must not log in as oxid's own user. On PostgreSQL it runs only as its
own role, which can read redacted views of oxid's tables and nothing else: create it once per schema.
**Use the login setup** (`OXID_QUERY_DATABASE_URL`): the role gets its own login, so a query runs
with no way back to oxid's own database user. The `SET ROLE` fallback below is for a database
only you query:

```bash
OXID_QUERY_ROLE_PASSWORD='...' oxid state setup-query-role
export OXID_QUERY_DATABASE_URL='postgres://oxid_query_<database>_<schema>:...@host:5432/dbname'
```

`setup-query-role` creates `oxid_query_<database>_<schema>` (lowercase, other characters as `_`, e.g.
`oxid_query_infra_public`), and lets oxid's user switch to it. The role gets no privilege on
oxid's tables (any it had is revoked). Instead, the schema `<schema>_redacted` holds one view
per table, under the same name, which `oxid query` reads (it sets `search_path` to that schema):
sensitive attributes in `resources.attributes_json` and `resource_history.attributes_json`
(each value a `sensitive_attrs` mark points to, and each one showing such a value, dynamic
values as plain JSON, as [`oxid query`](commands.md) describes) and sensitive outputs read
`"(sensitive value)"`, and `resources.private` and `pending_ops.planned_json` read NULL. The
role gets `USAGE` on that schema and `SELECT` on its views, nothing else (oxid's user needs `CREATE` on the database to make that schema). With
`OXID_QUERY_DATABASE_URL` set, `oxid query` logs in as that role. The password is sent in an
`ALTER ROLE` statement: if your server logs DDL (`log_statement`), set it with your own tools
instead.

Without a password the role is `NOLOGIN` and `oxid query` switches to it with `SET ROLE` inside a
session that is logged in as oxid's own user. That is much weaker, and not a security boundary:
a query can switch back to oxid's user through functions that run SQL text, and although oxid
refuses the results when that happens, the query has already run with oxid's rights (it could,
for instance, put values into an error message). Without the
role at all, `oxid query` refuses to run on PostgreSQL: oxid's own user can read other schemas
and server catalogs. A name-based denylist of server functions (`pg_terminate_backend`,
`pg_read_file`, `pg_create_physical_replication_slot`, `pg_stat_reset`, `set_config`, ...) is
applied in every case as a backstop. For any database other people can query through oxid, use
the login setup. The SQL, if you prefer to run it yourself:

```sql
CREATE ROLE oxid_query_<database>_<schema> LOGIN PASSWORD '...';   -- or NOLOGIN
GRANT oxid_query_<database>_<schema> TO <oxid user>;
-- then let `oxid state setup-query-role` create the views in <schema>_redacted and grant them
```

Re-run it after upgrading oxid, so tables and columns added by new versions are readable. A
role set up by an earlier version can still read the tables, and views made by an earlier
version (before 0.11.1) miss values copied from sensitive ones: `oxid query` refuses to run
until `setup-query-role` is re-run, which fixes both (views made by a newer oxid are refused
too: upgrade oxid). A re-run without `OXID_QUERY_ROLE_PASSWORD` keeps the role's login and
password; set it to give the role a login or a new password.

### Connections, poolers and migrations

Each oxid process opens at most 10 connections to PostgreSQL in its pool (`oxid query` with
`OXID_QUERY_DATABASE_URL` opens one more, as its own role). From 0.10.0,
`OXID_PG_POOL_MAX` sets that limit, a whole number from 1 to 100 (unset or empty: 10; anything
else is refused before connecting). Lower it when many runners share a server with a small
`max_connections`, or when a pooler in front limits clients. Memory, database growth and the
other limits to plan for: [limits and sizing](state-and-safety.md#limits-and-sizing).

`OXID_PG_ACQUIRE_TIMEOUT_SECS` sets how long oxid waits for a connection from the pool, the
first connect included, a whole number of seconds from 1 to 600 (unset or empty: 30; anything
else is refused before connecting). Raise it for a database that can take longer to wake from
sleep (serverless PostgreSQL). Once a state write finds the database unreachable, the run's
remaining writes fail at once, so lowering it only shortens the wait for the first failure.

Behind PgBouncer or RDS Proxy in transaction pooling mode:

- PgBouncer needs 1.21 or later with `max_prepared_statements` set, since oxid uses prepared
  statements; RDS Proxy pins a session that uses them.
- `OXID_DATABASE_SCHEMA` must be `public` (or unset). A schema other than `public` is selected
  with the startup parameter `options=-c search_path=...`, which PgBouncer refuses (or drops,
  with `ignore_startup_parameters`), and oxid's queries name tables unqualified, so they would
  read and write `public`. Use a separate database per oxid state instead. From 0.11.2, oxid
  checks the connection's `search_path` when it connects and refuses one whose first schema is
  not `OXID_DATABASE_SCHEMA` (a pooler that dropped the parameter, or a role setting), before
  any read or write.
- The statement timeout (5 minutes) and server TCP keepalives oxid sets after connecting are
  session settings, which a transaction pooler loses: they stay on whichever server connection
  ran them. Set them on the role or database instead
  (`ALTER ROLE ... SET statement_timeout = '5min'`, and the same for `tcp_keepalives_idle`,
  `tcp_keepalives_interval` and `tcp_keepalives_count`). The connection URL cannot turn on
  client-side TCP keepalives (oxid's driver ignores `keepalives` parameters); oxid bounds its
  own calls instead: state writes, the run's first and final records and the lock release have
  client-side deadlines (5.5 minutes for a state write by default), so a database that stops
  answering cannot hang the start or end of a run. From 0.11.3 every state read has one too: the
  pool's wait for a connection plus the statement timeout (5.5 minutes by default), after which
  the command fails naming it. `oxid query` keeps its own `OXID_QUERY_TIMEOUT`.
  Locks are transaction-scoped advisory locks, which transaction pooling keeps.

From 0.11.2, oxid also sets `default_transaction_isolation = 'read committed'` after connecting
(unless the URL sets it): its write functions run only at READ COMMITTED, so a database or role
whose default is SERIALIZABLE or REPEATABLE READ no longer refuses every write. Behind a
transaction pooler, set it on the role too.

Every command that writes state applies pending schema migrations on first use, under an
advisory lock so that two runners never migrate at once. From 0.11.4 the read-only commands
(`plan`, `show`, `query`, `output`, `history`, `drift`, `blast-radius`, `state list`, `state
show`, `state pending inspect`, `workspace list`, and `migration assess`, `verify` and `status`)
run no DDL (`verify` opens for writing when it records into a migration record, and `status`
when it ends a handback): on a pending numbered migration they refuse
with `migration_required`, naming `oxid state migrate`, instead of applying it, and older write
functions alone do not stop them. From 0.10.0, `oxid state migrate` does it explicitly and prints
each version (`--dry-run` lists them and changes nothing, though connecting still creates an
`OXID_DATABASE_SCHEMA` that does not exist yet). 0.10.0 itself adds no migration: the schema
stays at version 10.

From 0.11.0, applied versions are a set: a version is pending when it is not recorded, whatever
the highest one is, and a database holding a version this oxid does not know is refused
("newer schema"). Opening a database with nothing pending runs no DDL, so a login without
`CREATE` on the schema can use it.

From 0.11.2, a migration waits at most 10 seconds for another session's lock on oxid's tables
(an open transaction in `psql`, a long `oxid query`): it then stops, names the sessions holding
locks there, and leaves nothing half applied; run the command again once they end. Under its
advisory lock it has no statement timeout, so a data migration over a long history is not cut
off at the session's 5 minutes. A migration over a large `resource_history` takes about as long
as rewriting that table; plan it like any other table rewrite.

#### The write functions and mixed versions

oxid writes state through PostgreSQL functions (below). Their bodies are versioned apart from
the table schema: when an oxid finds the database's functions older than its own, it installs its
bodies (`CREATE OR REPLACE`) under the migration lock, in one transaction, without a new schema
migration number. A 0.11.0 or 0.11.1 binary therefore keeps opening a database a 0.11.2 binary
has touched: the newer bodies keep every function signature the older binaries call, and an
older binary never installs its own bodies over newer ones. Two binaries starting together
install them once.

Rolling out a 0.11 patch release to a team that shares one database:

1. Take a backup of the schema (`pg_dump -n <schema>`). PostgreSQL keeps no copy of its own
   before a migration or a function update (SQLite keeps a `.pre-0.11` file).
2. Run `oxid state migrate` once with the new binary, as the login that owns oxid's tables
   (after `setup-roles`: a member of the owner role, which is the only login allowed to apply
   migrations or update the functions; writers on the new binary are refused with
   `migration_required` until it has run).
3. Then upgrade the runners in any order. Runners still on 0.11.0 or 0.11.1 keep working
   meanwhile. A scoped writer login on 0.11.1 can no longer record a saved plan's run or a
   refused run (0.11.2's functions begin only running runs for scoped logins); it says so in a
   warning and goes on.

While both versions run, two things keep their 0.11.1 behaviour for the older binaries:

- A key change (`oxid state encryption enable`, `rekey`, `disable`) run with a 0.11.1 binary
  uses the older, unfenced re-encryption call: it does not check, batch by batch, that its
  workspace lock is still held and that each row is still the version it read. Run key changes
  with the new binary.
- An apply stores the root outputs only if no other run wrote the workspace's state while they
  were evaluated (from 0.11.2, on any binary's write). When one did, the apply leaves the stored
  outputs as they were and says so in a warning; the next apply (or `oxid apply
  -refresh-only`) stores them.

`oxid state migrate --dry-run` lists a due update of the write functions as well as pending
migrations.

`runs.oxid_version` shows which versions wrote runs recently:
`SELECT oxid_version, max(started_at) FROM runs GROUP BY 1 ORDER BY 2 DESC`.

### Upgrading

Upgrade the way [the write functions and mixed versions](#the-write-functions-and-mixed-versions)
describes: a backup, `oxid state migrate` once with the new binary as the owner of oxid's tables,
then the runners. A database another, newer oxid marked as readable but not writable opens read
only: plans and queries work, and writes are refused (`schema_too_new`, `details.mode:
"read_only"`) until oxid is upgraded.

**To 0.11.4.** No numbered migration (the schema stays at 13); `oxid state migrate` installs write
functions version 4, which keep every version 3 function 0.11.3 calls, and creates three tables:

- `migration_records`, the [workspace migrations](migrating.md#6-the-guided-migration-oxid-migration):
  every login that holds rights on `resources` gets the same rights on it (a reporting login
  with `SELECT` on `resources` gets `SELECT`), so the migration guard can read it; a login
  granted table rights by hand later needs it too (the refusal names the grant);
- `plan_keys`, the keys of saved plans without encryption at rest, private: read only through
  `oxid_plan_key`;
- `client_sightings`, private: each write by an oxid older than 0.11.4 notes its database login
  there (at most once an hour), so `oxid migration freeze`, `cutover` and `handback` can refuse
  while one is still running.

Creating them takes a lock that briefly blocks writes to `workspaces`: run the first 0.11.4
`oxid state migrate` at a quiet time. Until it has run:

- after `setup-roles`, a writer that is not a member of the owner role is refused its first
  write: "The state database needs its write functions updated (installed: version 3; this
  oxid's: 4), which only an administrator (a member of ...) may apply: ask one to run `oxid state
  migrate` with this oxid. Nothing was changed." Before `setup-roles`, every login that does not
  own oxid's tables is refused the same way;
- `plan -out` is refused (`migration_required`): `oxid_plan_key` does not exist yet.

Then, if you use enforced writes, run `oxid state setup-roles` with 0.11.4 again: 0.11.3's
`setup-roles` refuses a version 4 schema (it finds functions it did not make), and a plan-only
group made by 0.11.3's `grant-writer -plan-only` cannot run `plan -out` until `grant-writer
-plan-only` runs with 0.11.4 (0.11.4 warns administrators about it). A 0.11.3 runner keeps
working on version 4 functions, except that its writes to a workspace being handed back
(`hand_back_pending`) or written by Terraform after a cut-over (`source_written`) are refused
(`OXW10`; a sync or `state export` still goes through), and its `workspace delete` of a workspace with a migration record fails.

### Who wrote a run: `db_user`

`runs.db_user`, `resource_locks.db_role` and (from 0.11.0) `resource_history.db_user` are filled
by PostgreSQL itself, with `session_user`: the database login that wrote the row. They are the
fields oxid does not take from the environment. Until `oxid state setup-roles` has run (below),
they are only as good as who holds that login: oxid's user owns the schema, so anyone with its
credentials can also write rows by hand. Rows written before 0.9 (runs) or 0.11 (history) read
NULL; a migration does not fill them in with whoever ran it.

### Enforced writes: `setup-roles` and writer logins

From 0.11.0 every state write oxid makes on PostgreSQL goes through functions in oxid's schema
(`oxid_commit`, `oxid_lock`, `oxid_begin_run`, ...; migration 13). By default nothing changes:
the login that owns the tables writes as before. `oxid state setup-roles` makes PostgreSQL
enforce who may write what:

- a `NOLOGIN` owner role, `oxid_owner_<database>_<schema>_<hash>`, owns oxid's tables, the
  query views and the functions (and the schema, unless it is `public` or the owner role may
  not have `CREATE` on the database); the functions become
  `SECURITY DEFINER`, with a fixed `search_path`;
- a writers group, `oxid_writers_<database>_<schema>_<hash>`, has `SELECT` on oxid's tables (not `writer_scopes` or `enforcement`) and `EXECUTE` on the functions, and no `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE` or `MAINTAIN` on
  any table;
- every other privilege on oxid's tables is revoked (each one is listed), and `CREATE` on the
  schema from `PUBLIC`.

A writer login (a member of the writers group) then writes only through the functions, which
check on the server that each write is inside the login's own running run, under a lock the
login holds, and within its scopes; that a row's module, type and name are its address's; and
that its revision is the stored one or one a run of the workspace recorded. Every row write
appends a history row stamped with the server's time, the login and the run, and writers can
neither update nor delete history. Runs, locks and history record `session_user`, so a writer
cannot write as another login. Migrations, `workspace delete`, role and scope changes are for
administrators (members of the owner role).

```bash
# Once, as the login that owns oxid's tables, with CREATEROLE (or a superuser)
oxid state setup-roles            # -auto-approve: no question about a public schema; -json
# One writer per pipeline, team or person; repeat for more scopes
OXID_WRITER_PASSWORD='...' oxid state grant-writer ci_team_a -login -workspace 'prod-*' -module module.team_a
OXID_WRITER_PASSWORD='...' oxid state grant-writer ci_infra -login -workspace prod -pin
# PR plans: reads state and records plan runs; the database refuses its writes and locks
OXID_WRITER_PASSWORD='...' oxid state grant-writer oxid_plan -login -plan-only -workspace prod
oxid state writers -json          # every scope, and every login that bypasses them
oxid state revoke-writer ci_team_a [-scope ID]
```

What each kind of login can do once `setup-roles` has run:

| | Writer, in scope | Writer, out of scope | Plan-only login | Query role | Administrator |
|---|---|---|---|---|---|
| `SELECT` every row of the state (secrets too, unless the workspace is encrypted) | yes | yes | yes | no: redacted views only | yes |
| `plan` | yes | yes | yes (`plan -out` in its workspaces) | no | yes |
| `apply`, `destroy -target`, `state rm`, `state mv`, `taint`, `import ADDRESS ID` | yes | refused `write_not_permitted` | refused `write_not_permitted` | no | yes |
| `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE` on oxid's tables in raw SQL | no | no | no | no | yes |
| update or delete history rows | no | no | no | no | yes |
| write under another login's name (`db_user`, `db_role`) | no | no | no | no | yes (it owns the tables) |
| the workspace lock (a full `destroy`, `import tfstate`), root outputs, `sync` | with a whole-workspace scope | no | no | no | yes |
| moving the workspace pin | with a whole-workspace scope granted `-pin` | no | no | no | yes |
| `state migrate`, `workspace delete`, `setup-roles`, `grant-writer`, `revoke-writer`, `writers` | no | no | no | no | yes |
| `state encryption` commands, making a new workspace's key | no | no | no | no | yes |

"Administrator" is a member of the owner role (and anyone who outranks it: see below).

A scope is a workspace name or glob (`-workspace`, required; `*` matches any text, so
`-workspace '*'` is every workspace), a module
and the modules inside it (`-module module.team_a`, which does not cover `module.team_ab`; `""`
for the root module only; default any), and a resource type or glob (`-type 'aws_iam_*'`,
default any). `-pin` (moving the workspace pin, and advancing it in advance mode) needs a
whole-workspace scope: no `-module` or `-type`. The workspace lock, root outputs and `sync` need
a whole-workspace scope too. `grant-writer` creates the role (`-login` gives it a login with the
password in `OXID_WRITER_PASSWORD`; else it is `NOLOGIN`, to grant to people's logins), refuses
one that exists unless `-existing` is given (and names who holds `ADMIN` on it), and refuses a
superuser, a `CREATEROLE` role and a member of the owner role. `revoke-writer` removes the role's
scopes and, when none is left, its writers-group (or plan group) membership; the role itself
stays.

`grant-writer -plan-only` (with `-workspace` only) makes a plan login, for PR plans: a member
of the plan group `oxid_planners_<database>_<schema>_<hash>` instead of the writers group. That
group reads what writers read and may run only the run-row functions (`oxid_begin_run`,
`oxid_finish_run`, `oxid_run_results`), so the login runs `oxid init` on a migrated schema and
`oxid plan -out`, and PostgreSQL refuses its locks and every other write (`permission denied for
function`, reported as `write_not_permitted`): `apply`, `import`, `state rm` and the rest.
`oxid state writers` marks its scopes `plan-only`. A role is a writer or plan-only, never both.
The group is made by the first `grant-writer -plan-only` (no migration); a later `setup-roles`
keeps its grants. A plan login still reads every secret of a workspace that is not encrypted:
use [state encryption](encryption.md) where pushers to a branch must not see them.

A writer's `plan` and `apply` work as before. An apply that would change an address outside the
login's scopes is refused (`write_not_permitted`, naming the addresses, recorded as a refused
run) after planning and before any change is applied; so are `state rm`, `taint`, `state mv`,
`state unlock` and the rest on such addresses. Planning reads every row of the workspace and
plans a delete for each one the configuration lacks, so teams sharing a workspace apply
`-target` of their module (or use separate workspaces). A writer without a whole-workspace scope
leaves the root outputs as they are, with one warning. A refusal is recorded as a refused run
in the workspace, except in a workspace outside every scope of the login: a run row is a
write too, and a login may not write anything there (the refusal is only printed, with its
code). A writer applying to a new workspace with an encryption key configured is refused before
planning: making a workspace's data key is an administrator's (`oxid state encryption enable`).

**Upgrading a team on one shared login:** upgrade every runner to 0.11 (the first open applies
migrations 11 to 13; nothing is enforced yet); run `setup-roles` as the login that owns the
tables; issue a writer login per pipeline; then **rotate the shared login's password**: until
then whoever has it is an administrator. `setup-roles` and `state writers` list every login that
bypasses enforcement: superusers, members of the owner role (or of `rds_superuser` or
`cloudsqlsuperuser`), the owner of oxid's schema, on PostgreSQL 15 and older every
`CREATEROLE` login (it can grant itself any role), and any login that can still write an oxid
table (`pg_write_all_data`, `pg_maintain`) or create objects in its schema. Keep that list to a
few administrators, never CI. On Amazon RDS and Cloud SQL the master user has `CREATEROLE` but
may not own the tables: it first runs `GRANT <app login> TO <master> WITH SET TRUE` (PostgreSQL
16 and later; a plain `GRANT` before), then `setup-roles`. `setup-roles` makes only the login
that runs it a member of the owner role: when the master runs it, the application login loses
ownership and every privilege on oxid's tables, so give it a writer
scope or `GRANT <owner role> TO <app login>` first if it must keep working.

Until `setup-roles` runs, a login other than the tables' owner that holds `INSERT`, `UPDATE` and `DELETE` on every oxid table writes without scopes, as before. Migration 13 grants `EXECUTE` on the functions and `SELECT` on `enforcement` to every login that holds `INSERT`, `UPDATE` or `DELETE` on `resources`. A login granted DML after the first
0.11 open needs both too: `GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA <schema> TO <login>; GRANT
SELECT ON <schema>.enforcement TO <login>`. `setup-roles` revokes all of it.

After setup-roles, a new oxid version's migrations are applied by an administrator (`oxid state
migrate`, which runs as the owner role); a writer that opens a database with a pending migration
is refused `migration_required` and changes nothing. Run `setup-query-role` as an administrator
too; writers can use `oxid query` through the query role.

What is not enforced, stated plainly:

- Administrators, superusers and the hosting provider bypass every rule (they own or outrank
  the tables and functions), and so does the owner of oxid's schema.
- Logins that share a scope trust each other: they can overwrite each other's rows (under
  locks) and release each other's locks. Logins sharing one database user, or a pooler that logs
  everyone in as one user, are one identity.
- The content a writer writes inside its scope (attribute values, history attributes, run
  status and counts), its attribution (actor, agent, CI, commit) and the revision it claims are
  self-reported: the database records who claimed them. The stale-configuration guard and the
  pin's git checks run in the client.
- Writers read every row (`SELECT`), secrets included, as applying needs them: reads of secrets
  are limited by encryption keys, not by scopes, and module scopes in one workspace share its
  key; use separate workspaces for teams that must not read each other's secrets.
- Anything with cloud credentials can change infrastructure without touching state; a writer
  can stall others (locks with no expiry, `pg_advisory_lock` on oxid's lock keys).
- `log_statement = 'all'` logs the functions' arguments (attribute values), as it logs today's
  statements.
- On PostgreSQL 15 and older a writer login can grant its own role to another role, which then
  holds its scopes too (as if it shared its password). For people, prefer `NOLOGIN` writer roles
  granted to their logins.
- Prefer a schema of its own (`OXID_DATABASE_SCHEMA`) to `public`: on PostgreSQL 14 and older
  any login may create objects in `public` until `setup-roles` revokes that, and oxid's own
  sessions search it. `setup-roles` refuses to adopt objects it did not make (functions named
  like oxid's, triggers, rules or policies on oxid's tables) and runs its own statements with
  only `pg_catalog` on the search path; the write functions always do.
- The write functions run only at the `READ COMMITTED` isolation level (a call inside a
  `REPEATABLE READ` or `SERIALIZABLE` transaction is refused), so their checks never read an
  older snapshot.

SQLite has no enforcement: whoever can write the file can change any row; its permissions
(0600) are the boundary.
