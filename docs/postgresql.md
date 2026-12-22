# PostgreSQL for teams

Shared state in PostgreSQL.

### PostgreSQL for Teams

```bash
export OXID_DATABASE_URL="postgres://user:pass@host:5432/dbname"
oxid init   # tables created automatically
```

Tables go in the `public` schema unless `OXID_DATABASE_SCHEMA` names another, so several states
can share one database.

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

Sensitive outputs are stored encrypted with pgcrypto (`pgp_sym_encrypt`, AES-256) under the
passphrase in `OXID_STATE_ENCRYPTION_KEY`. Set it to a long random secret (e.g.
`openssl rand -hex 32`), the same for everyone who applies to this state, and keep it out of the
database URL. Without it, an apply that has a sensitive output fails at the end (its resources
are saved) and the output is not stored; oxid never stores one in clear text on PostgreSQL. The
key is sent to the database server with each statement that encrypts or decrypts, so whoever can
read the server's statement logs can see it. If the database does not have pgcrypto yet, oxid
creates it in `public` (run `CREATE EXTENSION pgcrypto WITH SCHEMA public` yourself if oxid's
user may not); if it already exists in another schema, oxid uses it there.
Outputs that earlier versions encrypted with a key derived from `OXID_DATABASE_URL` still read, and are
re-encrypted with the new key when next written.

Only outputs are encrypted. Resource attributes (`attributes_json`, including values the provider
marks sensitive such as passwords) are stored as plain JSON on both backends, as in Terraform
state: protect the database (or `.oxid/oxid.db`) accordingly. On SQLite, sensitive outputs are
plain text too. `oxid query` and its role never see them (below); oxid's own database user,
a superuser, the server's backups and replicas do.

`oxid query` only runs read-only statements (on PostgreSQL, inside a read-only transaction, with a
statement timeout of 30s, or `OXID_QUERY_TIMEOUT` such as `2min`; the timeout is reliably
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
(each top-level attribute a `sensitive_attrs` mark points into) and sensitive outputs read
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
role set up by an earlier version can still read the tables: `oxid query` refuses to run until
`setup-query-role` is re-run, which revokes that. Set
`OXID_QUERY_ROLE_PASSWORD` again when you do: a re-run without it turns the role back to
`NOLOGIN`.

### Connections, poolers and migrations

Each oxid process opens at most 10 connections to PostgreSQL in its pool (`oxid query` with
`OXID_QUERY_DATABASE_URL` opens one more, as its own role). From 0.10.0,
`OXID_PG_POOL_MAX` sets that limit, a whole number from 1 to 100 (unset or empty: 10; anything
else is refused before connecting). Lower it when many runners share a server with a small
`max_connections`, or when a pooler in front limits clients.

Behind PgBouncer or RDS Proxy in transaction pooling mode:

- PgBouncer needs 1.21 or later with `max_prepared_statements` set, since oxid uses prepared
  statements; RDS Proxy pins a session that uses them.
- `OXID_DATABASE_SCHEMA` must be `public` (or unset). A schema other than `public` is selected
  with the startup parameter `options=-c search_path=...`, which PgBouncer refuses (or drops,
  with `ignore_startup_parameters`), and oxid's queries name tables unqualified, so they would
  read and write `public`. Use a separate database per oxid state instead. oxid cannot detect the
  pooler, so it cannot check this for you.
- The statement timeout and keepalives oxid sets after connecting are session settings, which
  stay on whichever server connection ran them. Set `statement_timeout` on the role instead
  (`ALTER ROLE ... SET statement_timeout = ...`). Locks are transaction-scoped advisory locks,
  which transaction pooling keeps.

Every command applies pending schema migrations on first use, under an advisory lock so that two
runners never migrate at once. From 0.10.0, `oxid state migrate` does it explicitly and prints
each version (`--dry-run` lists them and changes nothing, though connecting still creates an
`OXID_DATABASE_SCHEMA` that does not exist yet). 0.10.0 itself adds no migration: the schema
stays at version 10.

### Who wrote a run: `db_user`

`runs.db_user` is filled by PostgreSQL itself, with `session_user`: the database login that wrote
the row through oxid. It is the one run field oxid does not take from the environment, and it is
only as good as who holds that login: oxid's user owns the schema (it runs the migrations), so
anyone with its credentials can also write `runs` rows by hand. Give each person or pipeline its
own login to make it meaningful. Rows written before 0.9 read NULL; a migration does not fill them
in with whoever ran it.
