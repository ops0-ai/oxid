//! Database-enforced writes (design 0008, 22.4, 22.6, 22.11, 22.12): `oxid state setup-roles`
//! makes a NOLOGIN owner role own oxid's tables and write functions (then SECURITY DEFINER) and
//! a writers group that may only call them; `grant-writer` and `revoke-writer` keep each writer
//! role's scopes; `writers` lists them and every login that bypasses them.

use anyhow::{bail, Context, Result};
use serde::Serialize;
use sha2::{Digest, Sha256};

use super::{is_identifier, oxid_tables, postgres_schema, query_view_schema, PostgresBackend};

/// What `setup-roles` recorded (`enforcement`, enabled).
pub(crate) struct Enforcement {
    pub owner_role: String,
    pub writers_role: String,
}

/// `oxid_<kind>_<database>_<schema>_<hash>`: lowercase, other characters as `_`, cut so the
/// first 8 hex digits of SHA-256 of `<database>/<schema>` fit in 63 characters (databases whose
/// names sanitize alike, or are cut alike, never share a role).
fn role_name(kind: &str, database: &str, schema: &str) -> String {
    let hash = hex::encode(Sha256::digest(format!("{database}/{schema}")));
    let mut base: String = format!("oxid_{kind}_{database}_{schema}")
        .chars()
        .map(|c| match c.to_ascii_lowercase() {
            c @ ('a'..='z' | '0'..='9' | '_') => c,
            _ => '_',
        })
        .collect();
    base.truncate(63 - 9);
    format!("{base}_{}", &hash[..8])
}

/// The owner role of oxid's tables in `database` and `schema` (design 0008, 22.4).
pub fn owner_role_name(database: &str, schema: &str) -> String {
    role_name("owner", database, schema)
}

/// The writers group of oxid's tables in `database` and `schema`.
pub fn writers_role_name(database: &str, schema: &str) -> String {
    role_name("writers", database, schema)
}

/// The plan-only group of oxid's tables in `database` and `schema` (`grant-writer -plan-only`):
/// not a writer; it reads what writers read and runs only [`PLAN_FUNCTIONS`].
pub fn planners_role_name(database: &str, schema: &str) -> String {
    role_name("planners", database, schema)
}

/// What `plan -out` writes (its run row and results) and reads (the plan key and the
/// migration record; design 0010, 4.5). Every other write function refuses
/// a plan-only login (no EXECUTE).
const PLAN_FUNCTIONS: [&str; 5] = [
    "oxid_begin_run",
    "oxid_finish_run",
    "oxid_run_results",
    "oxid_migration_record",
    "oxid_plan_key",
];

/// The reads every login that may read `resources` may also make, planners and read-only
/// logins included (design 0010, 4.5): never PUBLIC. (Older clients' sightings are read by
/// `freeze`, `cutover` and `handback`, writes: writers only.)
const READ_FUNCTIONS: [&str; 1] = ["oxid_migration_record"];

/// The plan-only group, if it exists and is oxid's: NOLOGIN, no attributes, a member of no
/// role, and administered only by the owner role and its members (a group someone else made
/// and still holds ADMIN on would let them add a login that reads every table).
async fn planners(
    conn: &mut sqlx::PgConnection,
    schema: &str,
    owner: &str,
) -> Result<Option<String>> {
    let name = planners_role_name(&PostgresBackend::database(&mut *conn).await?, schema);
    let ours: Option<bool> = sqlx::query_scalar(
        "SELECT NOT (r.rolcanlogin OR r.rolsuper OR r.rolcreaterole OR r.rolcreatedb
                     OR r.rolreplication OR r.rolbypassrls)
                AND NOT EXISTS (SELECT 1 FROM pg_auth_members a WHERE a.member = r.oid)
                AND NOT EXISTS (SELECT 1 FROM pg_auth_members a JOIN pg_roles m ON m.oid = a.member
                                WHERE a.roleid = r.oid AND a.admin_option
                                  AND NOT pg_has_role(m.oid, $2::regrole, 'MEMBER'))
         FROM pg_roles r WHERE r.rolname = $1",
    )
    .bind(&name)
    .bind(owner)
    .fetch_optional(&mut *conn)
    .await?;
    match ours {
        None => Ok(None),
        Some(true) => Ok(Some(name)),
        Some(false) => bail!(
            "Role {name} exists but is not one oxid made (it has a login or attributes, is a \
             member of another role, or a role outside the owner role holds ADMIN on it). \
             Nothing was changed: check who made it, drop it, and run the command again."
        ),
    }
}

/// The enforcement recorded for `schema`, if `setup-roles` ran (none before migration 13).
/// Writers cannot read it: a refusal reads as enforced, by an owner the caller is not.
pub(crate) async fn enforcement(
    pool: &mut sqlx::PgConnection,
    schema: &str,
) -> Result<Option<Enforcement>> {
    let exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
        .bind(format!("{schema}.enforcement"))
        .fetch_one(&mut *pool)
        .await?;
    if !exists {
        return Ok(None);
    }
    let row: Option<(String, String)> = sqlx::query_as(&format!(
        "SELECT owner_role, writers_role FROM {schema}.enforcement WHERE id = 1 AND enabled"
    ))
    .fetch_optional(&mut *pool)
    .await
    .map_err(|e| match is_denied(&e) {
        true => super::Refused::error(
            "migration_required",
            "This database login may not read whether the state database is enforced, nor \
             migrate it: an administrator runs `oxid state migrate`. Nothing was changed.",
        ),
        false => e.into(),
    })?;
    // Interpolated into SQL as they are: only names `setup-roles` makes (lowercase
    // `oxid_owner_...` and `oxid_writers_...`), never what a writer of the row chose.
    let ours = |name: &str, kind: &str| {
        is_identifier(name)
            && name.len() <= 63
            && name.starts_with(&format!("oxid_{kind}_"))
            && !name.bytes().any(|b| b.is_ascii_uppercase())
    };
    match row {
        Some((owner, writers)) if !ours(&owner, "owner") || !ours(&writers, "writers") => bail!(
            "The enforcement row of schema {schema} names roles oxid does not make (owner and \
             writers roles are oxid_owner_... and oxid_writers_...): refusing to use them. \
             Check who changed {schema}.enforcement."
        ),
        row => Ok(row.map(|(owner_role, writers_role)| Enforcement {
            owner_role,
            writers_role,
        })),
    }
}

fn is_denied(e: &sqlx::Error) -> bool {
    e.as_database_error()
        .and_then(|d| d.code())
        .is_some_and(|c| c == "42501")
}

/// After setup-roles and after each migration (as the owner role or a member): oxid's write
/// functions are SECURITY DEFINER and executable by the writers group only (helpers,
/// `oxid__*`, by nobody else); writers read every oxid table but the private ones; functions
/// the owner creates later are not executable by PUBLIC. The plan-only group, if any, reads
/// what writers read and runs [`PLAN_FUNCTIONS`] only.
pub(crate) async fn harden(
    tx: &mut sqlx::PgConnection,
    schema: &str,
    e: &Enforcement,
) -> Result<()> {
    let (owner, writers) = (&e.owner_role, &e.writers_role);
    // Built-ins from pg_catalog only (this runs after migrations too, on the login's path).
    sqlx::query("SET LOCAL search_path = pg_catalog, pg_temp")
        .execute(&mut *tx)
        .await?;
    // Only oxid's own functions, owned by the owner role: a planted `oxid_*` is never made a
    // definer or granted.
    let names = function_names()
        .iter()
        .map(|n| format!("'{n}'"))
        .collect::<Vec<_>>()
        .join(", ");
    let planners = planners(&mut *tx, schema, owner).await?;
    let plan_grant = match &planners {
        Some(p) => format!(
            "IF fname = ANY (ARRAY['{}']::name[]) THEN
        EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO {p}', f);
      END IF;",
            PLAN_FUNCTIONS.join("', '")
        ),
        None => String::new(),
    };
    sqlx::query(&format!(
        r#"DO $do$
DECLARE
  f regprocedure;
  api boolean;
  fname name;
  g text;
BEGIN
  FOR f, api, fname IN SELECT p.oid::regprocedure, p.proname NOT LIKE 'oxid\_\_%', p.proname
                FROM pg_proc p
                WHERE p.pronamespace = '{schema}'::regnamespace
                  AND p.proname = ANY (ARRAY[{names}]::name[])
                  AND p.proowner = '{owner}'::regrole LOOP
    FOR g IN SELECT DISTINCT quote_ident(r.rolname) FROM pg_proc x
             CROSS JOIN LATERAL aclexplode(x.proacl) a JOIN pg_roles r ON r.oid = a.grantee
             WHERE x.oid = f AND a.grantee <> x.proowner LOOP
      EXECUTE format('REVOKE ALL ON FUNCTION %s FROM %s', f, g);
    END LOOP;
    EXECUTE format('REVOKE ALL ON FUNCTION %s FROM PUBLIC', f);
    IF api THEN
      EXECUTE format('ALTER FUNCTION %s SECURITY DEFINER', f);
      EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO {writers}', f);
      {plan_grant}
    END IF;
  END LOOP;
END $do$"#
    ))
    .execute(&mut *tx)
    .await?;
    sqlx::query(&format!(
        "ALTER DEFAULT PRIVILEGES FOR ROLE {owner} REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC"
    ))
    .execute(&mut *tx)
    .await?;
    let readers = std::iter::once(writers.as_str())
        .chain(planners.as_deref())
        .collect::<Vec<_>>()
        .join(", ");
    sqlx::query(&format!("GRANT USAGE ON SCHEMA {schema} TO {readers}"))
        .execute(&mut *tx)
        .await?;
    let tables = existing_tables(&mut *tx, schema).await?;
    let readable: Vec<String> = tables
        .iter()
        .filter(|t| !postgres_schema::PRIVATE_TABLES.contains(&t.as_str()))
        .map(|t| format!("{schema}.{t}"))
        .collect();
    if !readable.is_empty() {
        sqlx::query(&format!(
            "GRANT SELECT ON {} TO {readers}",
            readable.join(", ")
        ))
        .execute(&mut *tx)
        .await?;
    }
    // Any other role that reads resources (a reporting login running `plan`) reads the
    // migration record too, as the version 4 install granted it (design 0010, 4.5, 5.1).
    if tables.iter().any(|t| t == "migration_records") {
        sqlx::query(&format!(
            r#"DO $do$
DECLARE
  g name;
  f regprocedure;
BEGIN
  FOR g IN SELECT DISTINCT r.rolname FROM pg_class c
           CROSS JOIN LATERAL aclexplode(c.relacl) a JOIN pg_roles r ON r.oid = a.grantee
           WHERE c.oid = '{schema}.resources'::regclass AND a.privilege_type = 'SELECT'
             AND a.grantee <> c.relowner LOOP
    EXECUTE format('GRANT SELECT ON {schema}.migration_records TO %I', g);
    FOR f IN SELECT p.oid::regprocedure FROM pg_proc p
             WHERE p.pronamespace = '{schema}'::regnamespace
               AND p.proname = ANY (ARRAY['{}']::name[])
               AND p.proowner = '{owner}'::regrole LOOP
      EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO %I', f, g);
    END LOOP;
  END LOOP;
END $do$"#,
            READ_FUNCTIONS.join("', '")
        ))
        .execute(&mut *tx)
        .await?;
    }
    Ok(())
}

/// The [`PLAN_FUNCTIONS`] the plan-only group of `schema` may not run: a group 0.11.3's
/// `grant-writer -plan-only` made or hardened after the version 4 install lacks the new ones
/// (design 0010, 4.5). Empty without the group or the functions.
pub(crate) async fn planners_missing(
    conn: &mut sqlx::PgConnection,
    schema: &str,
) -> Result<Vec<String>> {
    let database = PostgresBackend::database(&mut *conn).await?;
    Ok(sqlx::query_scalar(
        "SELECT p.proname::text FROM pg_proc p JOIN pg_roles r ON r.rolname = $3
         WHERE p.pronamespace = to_regnamespace($1) AND p.proname = ANY ($2)
           AND NOT has_function_privilege(r.oid, p.oid, 'EXECUTE')
         ORDER BY 1",
    )
    .bind(schema)
    .bind(PLAN_FUNCTIONS.to_vec())
    .bind(planners_role_name(&database, schema))
    .fetch_all(&mut *conn)
    .await?)
}

/// The names of oxid's write functions, as migration 13 creates them.
pub(crate) fn function_names() -> Vec<String> {
    let re = regex::Regex::new(r"CREATE OR REPLACE FUNCTION @S@\.(\w+)\(").expect("valid regex");
    let mut names: Vec<String> = re
        .captures_iter(postgres_schema::PG_FUNCTIONS_SQL)
        .map(|c| c[1].to_string())
        .collect();
    names.sort();
    names.dedup();
    names
}

/// oxid's tables (the private ones included) that exist in `schema`.
async fn existing_tables(conn: &mut sqlx::PgConnection, schema: &str) -> Result<Vec<String>> {
    let existing: Vec<String> = sqlx::query_scalar(
        "SELECT c.relname::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname = $1 AND c.relkind = 'r'",
    )
    .bind(schema)
    .fetch_all(&mut *conn)
    .await?;
    let mut tables: Vec<String> = oxid_tables()
        .into_iter()
        .chain(
            postgres_schema::PRIVATE_TABLES
                .iter()
                .map(|t| t.to_string()),
        )
        // Not a query table (the query role never reads wrapped keys), but oxid's: writers read
        // it, to open their workspace's values with their key.
        .chain(["encryption_keys".to_string()])
        // The side tables (design 0010, 5.1): oxid's, so the owner role owns them too.
        .chain(
            super::side_tables::SIDE_TABLES
                .iter()
                .map(|t| t.to_string()),
        )
        .filter(|t| existing.contains(t))
        .collect();
    tables.sort();
    tables.dedup();
    Ok(tables)
}

/// A privilege `setup-roles` revoked.
#[derive(Debug, Clone, Serialize)]
pub struct Revoked {
    pub grantee: String,
    pub privilege: String,
    pub table: String,
}

/// What `setup-roles` did.
#[derive(Debug, Clone, Serialize)]
pub struct SetupRoles {
    pub owner_role: String,
    pub writers_role: String,
    pub revoked: Vec<Revoked>,
    pub bypass_logins: Vec<String>,
    /// A note for the administrator (a prerequisite left to them), if any.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
}

/// One scope of a writer role (design 0008, 22.6).
#[derive(Debug, Clone, Serialize)]
pub struct Scope {
    pub id: i64,
    pub role: String,
    /// False when the role was dropped since (the row then matches nothing).
    pub role_exists: bool,
    pub workspace: String,
    pub module: Option<String>,
    #[serde(rename = "type")]
    pub type_glob: Option<String>,
    pub pin: bool,
    /// The role is plan-only (`grant-writer -plan-only`): it writes run rows, nothing else.
    pub plan_only: bool,
}

/// `oxid state writers`.
#[derive(Debug, Clone, Serialize)]
pub struct Writers {
    pub enforced: bool,
    pub owner_role: Option<String>,
    pub writers_role: Option<String>,
    pub scopes: Vec<Scope>,
    pub bypass_logins: Vec<String>,
}

/// `oxid state grant-writer`'s scope and how the role came to be.
#[derive(Debug, Clone, Serialize)]
pub struct GrantWriter {
    pub role: String,
    pub created: bool,
    pub scope: Scope,
    /// Roles holding ADMIN on the role (they can grant it to themselves).
    pub admins: Vec<String>,
}

/// What a scope allows, as `grant-writer` takes it.
#[derive(Debug, Clone, Default)]
pub struct ScopeSpec {
    pub workspace: Option<String>,
    pub module: Option<String>,
    pub type_glob: Option<String>,
    pub pin: bool,
    /// Plan-only: the role runs `plan -out` (run rows) but writes no resource, lock or output.
    pub plan_only: bool,
}

impl ScopeSpec {
    fn check(&self) -> Result<()> {
        if self.plan_only && (self.pin || self.module.is_some() || self.type_glob.is_some()) {
            bail!("-plan-only takes -workspace only (no -module, -type or -pin)");
        }
        if self.pin && (self.module.is_some() || self.type_glob.is_some()) {
            bail!(
                "-pin needs a whole-workspace scope: it cannot be given with -module or -type (a \
                 module's writer must not move the pin other teams apply under)"
            );
        }
        match &self.workspace {
            Some(w) if !w.is_empty() && !w.contains('\0') => {}
            _ => bail!(
                "-workspace is required: a workspace name or glob (`*` matches any text; \
                 `-workspace '*'` for every workspace)"
            ),
        }
        if let Some(m) = self.module.as_deref().filter(|m| !m.is_empty()) {
            let parsed = crate::config::address::ModuleInstance::parse(m)
                .with_context(|| format!("-module {m:?} is not a module address"))?;
            if parsed.to_string() != m {
                bail!("-module {m:?}: write it as {parsed}");
            }
        }
        if let Some(t) = &self.type_glob {
            if t.is_empty()
                || !t
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || "_-*".contains(c))
            {
                bail!("-type {t:?}: a resource type or a glob of one (`aws_iam_*`)");
            }
        }
        Ok(())
    }
}

const ENFORCE_FIRST: &str = "This database is not enforced yet: run `oxid state setup-roles` first";

impl PostgresBackend {
    /// A transaction for an administrator's role and grant changes: built-ins resolve in
    /// pg_catalog only, so nothing planted in `public` (where PUBLIC may create on PostgreSQL
    /// 14 and older) or elsewhere on the login's search path runs with its rights.
    async fn admin_tx(&self) -> Result<sqlx::Transaction<'_, sqlx::Postgres>> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET LOCAL search_path = pg_catalog, pg_temp")
            .execute(&mut *tx)
            .await?;
        Ok(tx)
    }

    /// Refused (`write_not_permitted`) unless the login is an administrator: a member of the
    /// owner of oxid's tables.
    async fn require_admin(&self, conn: &mut sqlx::PgConnection, what: &str) -> Result<()> {
        let (admin, login): (bool, String) = sqlx::query_as(&format!(
            "SELECT pg_has_role(session_user, c.relowner, 'MEMBER'), session_user::text
             FROM pg_class c WHERE c.oid = '{}.resources'::regclass",
            self.schema
        ))
        .fetch_one(&mut *conn)
        .await?;
        if !admin {
            return Err(super::Refused::error(
                "write_not_permitted",
                format!(
                    "{what} is for administrators (members of the owner of oxid's tables); \
                     database login {login} is not one. Nothing was changed."
                ),
            ));
        }
        Ok(())
    }

    /// [`Self::require_admin`] in a transaction of its own.
    pub(crate) async fn require_admin_login(&self, what: &str) -> Result<()> {
        let mut tx = self.admin_tx().await?;
        self.require_admin(&mut tx, what).await
    }

    async fn database(conn: &mut sqlx::PgConnection) -> Result<String> {
        Ok(sqlx::query_scalar("SELECT current_database()::text")
            .fetch_one(&mut *conn)
            .await?)
    }

    /// Whether PUBLIC may create objects in oxid's schema, which `setup-roles` revokes (on a
    /// `public` schema of PostgreSQL 14 and older that affects other applications too).
    pub async fn public_can_create(&self) -> Result<bool> {
        let mut tx = self.admin_tx().await?;
        Ok(
            sqlx::query_scalar("SELECT has_schema_privilege('public', $1, 'CREATE')")
                .bind(&self.schema)
                .fetch_one(&mut *tx)
                .await?,
        )
    }

    /// `oxid state setup-roles` (design 0008, 22.11 step 2), in one transaction; idempotent.
    pub async fn setup_roles(&self) -> Result<SetupRoles> {
        let mut conn = self.admin_tx().await?;
        self.require_admin(&mut conn, "setup-roles").await?;
        let schema = self.schema.clone();
        let database = Self::database(&mut conn).await?;
        let owner = owner_role_name(&database, &schema);
        let writers = writers_role_name(&database, &schema);
        let mut notes = Vec::new();
        let tables = existing_tables(&mut conn, &schema).await?;
        anyhow::ensure!(
            tables.iter().any(|t| t == "enforcement"),
            "No oxid tables at schema version 13 in schema {schema}; run `oxid init` (or `oxid \
             state migrate`) first"
        );

        // Nothing made before setup-roles may run as the owner role later: functions named
        // like oxid's that are not migration 13's (or not its owner's), and triggers, rules or
        // policies on oxid's tables.
        let names = function_names();
        let planted: Vec<String> = sqlx::query_scalar(
            "SELECT p.oid::regprocedure::text FROM pg_proc p
             WHERE p.pronamespace = $1::regnamespace AND p.proname LIKE 'oxid%'
               AND (NOT p.proname = ANY ($2::name[])
                    OR p.proowner <> (SELECT c.proowner FROM pg_proc c
                                      WHERE c.oid = ($1 || '.oxid_commit(text, text, text, boolean, jsonb)')::regprocedure))
             UNION ALL
             SELECT 'trigger ' || t.tgname || ' on ' || t.tgrelid::regclass::text FROM pg_trigger t
             WHERE NOT t.tgisinternal AND t.tgrelid = ANY ($3::regclass[])
             UNION ALL
             SELECT 'rule ' || r.rulename || ' on ' || r.ev_class::regclass::text FROM pg_rewrite r
             WHERE r.rulename <> '_RETURN' AND r.ev_class = ANY ($3::regclass[])
             UNION ALL
             SELECT 'policy ' || p.polname || ' on ' || p.polrelid::regclass::text FROM pg_policy p
             WHERE p.polrelid = ANY ($3::regclass[])
             ORDER BY 1",
        )
        .bind(&schema)
        .bind(&names)
        .bind(tables.iter().map(|t| format!("{schema}.{t}")).collect::<Vec<_>>())
        .fetch_all(&mut *conn)
        .await?;
        if !planted.is_empty() {
            bail!(
                "setup-roles found objects in schema {schema} that oxid did not make and that \
                 would run with the owner role's rights: {}. Drop them (or, if yours, rename \
                 them) and run setup-roles again. Nothing was changed.",
                planted.join(", ")
            );
        }

        // The roles: new, or the ones this database and schema recorded.
        let recorded: Option<(Option<String>, Option<String>)> = sqlx::query_as(&format!(
            "SELECT owner_role, writers_role FROM {schema}.enforcement WHERE id = 1"
        ))
        .fetch_optional(&mut *conn)
        .await
        .context("setup-roles is for the login that owns oxid's tables")?;
        let recorded_as = |role: &str| {
            recorded
                .as_ref()
                .is_some_and(|(o, w)| o.as_deref() == Some(role) || w.as_deref() == Some(role))
        };
        for role in [&owner, &writers] {
            let exists: bool =
                sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1)")
                    .bind(role)
                    .fetch_one(&mut *conn)
                    .await?;
            if exists && !recorded_as(role) {
                bail!(
                    "Role {role} already exists but setup-roles did not make it for this \
                     database and schema (someone with CREATEROLE may have, keeping ADMIN on \
                     it). Nothing was changed: check who holds it, drop it, and run setup-roles \
                     again."
                );
            }
        }
        let super_owner: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1 AND rolsuper)",
        )
        .bind(&owner)
        .fetch_one(&mut *conn)
        .await?;
        if super_owner {
            bail!("Role {owner} is a superuser: oxid's owner role must never be one");
        }

        // Prerequisites, each named; nothing changes until all hold.
        let (is_super, can_create_role): (bool, bool) = sqlx::query_as(
            "SELECT rolsuper, rolcreaterole FROM pg_roles WHERE rolname = current_user",
        )
        .fetch_one(&mut *conn)
        .await?;
        if !is_super && !can_create_role {
            return Err(super::Refused::error(
                "write_not_permitted",
                "setup-roles needs a login with CREATEROLE (or a superuser; on Amazon RDS and \
                 Cloud SQL the master user). Nothing was changed.",
            ));
        }
        let (acts_as_owner, table_owner): (bool, String) = sqlx::query_as(&format!(
            "SELECT pg_has_role(current_user, c.relowner, 'USAGE'), c.relowner::regrole::text
             FROM pg_class c WHERE c.oid = '{schema}.resources'::regclass"
        ))
        .fetch_one(&mut *conn)
        .await?;
        if !acts_as_owner {
            bail!(
                "setup-roles must run as the owner of oxid's tables ({table_owner}), or a login \
                 that is a member of it: run `GRANT {table_owner} TO <this login>` (with SET \
                 TRUE on PostgreSQL 16 and later) first. Nothing was changed."
            );
        }
        // Every oxid function too (a superuser may have run the migration that made them).
        let foreign: Option<String> = sqlx::query_scalar(
            "SELECT p.proowner::regrole::text FROM pg_proc p
             WHERE p.pronamespace = $1::regnamespace AND p.proname LIKE 'oxid\\_%'
               AND NOT pg_has_role(current_user, p.proowner, 'USAGE') LIMIT 1",
        )
        .bind(&schema)
        .fetch_optional(&mut *conn)
        .await?;
        if let Some(owner) = foreign {
            return Err(super::Refused::error(
                "write_not_permitted",
                format!(
                    "oxid's write functions in schema {schema} are owned by {owner}: run \
                     setup-roles as {owner} (or a member). Nothing was changed."
                ),
            ));
        }
        if schema != "public" {
            let (owns, schema_owner): (bool, String) = sqlx::query_as(
                "SELECT pg_has_role(current_user, nspowner, 'USAGE'), nspowner::regrole::text
                 FROM pg_namespace WHERE nspname = $1",
            )
            .bind(&schema)
            .fetch_one(&mut *conn)
            .await?;
            if !owns {
                bail!(
                    "setup-roles must be able to act as the owner of schema {schema} \
                     ({schema_owner}). Nothing was changed."
                );
            }
        }
        // A query role shared with another database or schema (same sanitized name) would be
        // granted to two writers groups.
        let query_role = self.query_role.clone();
        let shared: Option<String> = sqlx::query_scalar(
            "SELECT g.rolname::text FROM pg_auth_members m
             JOIN pg_roles q ON q.oid = m.roleid JOIN pg_roles g ON g.oid = m.member
             WHERE q.rolname = $1 AND g.rolname LIKE 'oxid\\_writers\\_%' AND g.rolname <> $2
             LIMIT 1",
        )
        .bind(&query_role)
        .bind(&writers)
        .fetch_optional(&mut *conn)
        .await?;
        if let Some(other) = shared {
            bail!(
                "The query role {query_role} is already granted to {other}, the writers of \
                 another database or schema whose name gives the same query role (rename \
                 this schema, or that one's query role). Nothing was changed."
            );
        }
        // The schema's privileges change: its owner, or a login that may grant CREATE on it.
        let (grant_schema, schema_owner): (bool, String) = sqlx::query_as(
            "SELECT pg_has_role(current_user, nspowner, 'USAGE')
                    OR has_schema_privilege(current_user, $1, 'CREATE WITH GRANT OPTION'),
                    nspowner::regrole::text
             FROM pg_namespace WHERE nspname = $1",
        )
        .bind(&schema)
        .fetch_one(&mut *conn)
        .await?;
        if !grant_schema {
            return Err(super::Refused::error(
                "write_not_permitted",
                format!(
                    "setup-roles changes the privileges of schema {schema}, owned by \
                     {schema_owner}: run it as that owner (or a member), or have them run `GRANT \
                     CREATE ON SCHEMA {schema} TO <this login> WITH GRANT OPTION` first. Nothing \
                     was changed."
                ),
            ));
        }
        let grant_db: bool = sqlx::query_scalar(
            "SELECT has_database_privilege(current_user, current_database(), 'CREATE WITH GRANT OPTION')",
        )
        .fetch_one(&mut *conn)
        .await?;
        let views = query_view_schema(&schema)?;
        let views_exist: bool = sqlx::query_scalar("SELECT to_regnamespace($1) IS NOT NULL")
            .bind(&views)
            .fetch_one(&mut *conn)
            .await?;
        let query_role_exists: bool =
            sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1)")
                .bind(&query_role)
                .fetch_one(&mut *conn)
                .await?;
        let mut tx = conn;
        let mut statements = Vec::new();
        if !recorded_as(&owner) {
            statements.push(format!("CREATE ROLE {owner} NOLOGIN"));
        }
        if !recorded_as(&writers) {
            statements.push(format!("CREATE ROLE {writers} NOLOGIN"));
        }
        statements.extend([
            format!("GRANT {owner} TO CURRENT_USER"),
            // So any administrator adds and removes writers (PostgreSQL 16+).
            format!("GRANT {writers} TO {owner} WITH ADMIN OPTION"),
            // ALTER ... OWNER TO needs the new owner to hold CREATE on the schema.
            format!("GRANT USAGE, CREATE ON SCHEMA {schema} TO {owner}"),
        ]);
        if grant_db {
            statements.push(format!(
                "GRANT CREATE ON DATABASE \"{}\" TO {owner}",
                database.replace('"', "\"\"")
            ));
        } else if !views_exist {
            notes.push(format!(
                "{owner} has no CREATE on database {database}, which `oxid state \
                 setup-query-role` needs for the query views: a database owner runs `GRANT \
                 CREATE ON DATABASE {database} TO {owner}` first."
            ));
        }
        for t in &tables {
            statements.push(format!("ALTER TABLE {schema}.{t} OWNER TO {owner}"));
        }
        for sql in statements {
            sqlx::query(&sql)
                .execute(&mut *tx)
                .await
                .with_context(|| format!("setup-roles failed at: {sql}"))?;
        }
        // Functions, the query views and their schema, and oxid's schema unless it is public.
        let mut owned: Vec<String> = sqlx::query_scalar(
            "SELECT format('ALTER FUNCTION %s OWNER TO %I', p.oid::regprocedure, $3::text)
             FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
             WHERE (n.nspname = $1 AND p.proname LIKE 'oxid\\_%') OR n.nspname = $2",
        )
        .bind(&schema)
        .bind(&views)
        .bind(&owner)
        .fetch_all(&mut *tx)
        .await?;
        if views_exist {
            owned.push(format!("ALTER SCHEMA {views} OWNER TO {owner}"));
            let view_names: Vec<String> = sqlx::query_scalar(
                "SELECT c.relname::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                 WHERE n.nspname = $1 AND c.relkind = 'v'",
            )
            .bind(&views)
            .fetch_all(&mut *tx)
            .await?;
            for v in view_names.iter().filter(|v| is_identifier(v)) {
                owned.push(format!("ALTER VIEW {views}.{v} OWNER TO {owner}"));
            }
        }
        // ALTER SCHEMA ... OWNER TO needs the new owner to hold CREATE on the database: without
        // it the schema stays this login's (an administrator anyway, listed as bypassing).
        if schema != "public" && grant_db {
            owned.push(format!("ALTER SCHEMA {schema} OWNER TO {owner}"));
        } else if schema != "public" {
            notes.push(format!(
                "Schema {schema} stays owned by its current owner: {owner} would need CREATE \
                 on database {database} to own it. Its owner can drop oxid's objects and is \
                 listed as bypassing enforcement."
            ));
        }
        for sql in owned {
            sqlx::query(&sql)
                .execute(&mut *tx)
                .await
                .with_context(|| format!("setup-roles failed at: {sql}"))?;
        }

        // Every table privilege of anyone but the owner role goes (listed), and CREATE on the
        // schema from PUBLIC.
        let grants: Vec<(String, String, String)> = sqlx::query_as(
            "SELECT CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE r.rolname::text END,
                    a.privilege_type, c.relname::text
             FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
             CROSS JOIN LATERAL aclexplode(c.relacl) a LEFT JOIN pg_roles r ON r.oid = a.grantee
             WHERE n.nspname = $1 AND c.relname = ANY ($2) AND a.grantee <> c.relowner
             ORDER BY 3, 1, 2",
        )
        .bind(&schema)
        .bind(&tables)
        .fetch_all(&mut *tx)
        .await?;
        let mut revoked = Vec::new();
        for (grantee, privilege, table) in grants {
            let who = match grantee.as_str() {
                "PUBLIC" => "PUBLIC".to_string(),
                g => format!("\"{}\"", g.replace('"', "\"\"")),
            };
            sqlx::query(&format!(
                "REVOKE ALL ON {schema}.{table} FROM {who} CASCADE"
            ))
            .execute(&mut *tx)
            .await?;
            // Writers and planners keep what harden() grants them.
            if grantee != writers && grantee != planners_role_name(&database, &schema) {
                revoked.push(Revoked {
                    grantee,
                    privilege,
                    table,
                });
            }
        }
        sqlx::query(&format!("REVOKE CREATE ON SCHEMA {schema} FROM PUBLIC"))
            .execute(&mut *tx)
            .await?;
        // Nobody but the owners creates objects in oxid's schema (a table there before a
        // migration creates it would be theirs). A `public` schema is other applications' too:
        // its other CREATE holders are listed as bypassing, not revoked.
        let creators: Vec<String> = sqlx::query_scalar(
            "SELECT DISTINCT r.rolname::text FROM pg_namespace n
             CROSS JOIN LATERAL aclexplode(n.nspacl) a JOIN pg_roles r ON r.oid = a.grantee
             WHERE n.nspname = $1 AND a.privilege_type = 'CREATE' AND a.grantee <> n.nspowner
               AND r.rolname <> $2 ORDER BY 1",
        )
        .bind(&schema)
        .bind(&owner)
        .fetch_all(&mut *tx)
        .await?;
        for c in creators {
            if schema == "public" {
                notes.push(format!(
                    "{c} can create objects in schema public, so it can plant objects oxid's \
                     migrations would use: it is listed as bypassing enforcement."
                ));
                continue;
            }
            sqlx::query(&format!(
                "REVOKE CREATE ON SCHEMA {schema} FROM \"{}\"",
                c.replace('"', "\"\"")
            ))
            .execute(&mut *tx)
            .await?;
            revoked.push(Revoked {
                grantee: c,
                privilege: "CREATE".into(),
                table: format!("schema {schema}"),
            });
        }
        sqlx::query(&format!(
            "REVOKE ALL ON SEQUENCE {schema}.writer_scopes_id_seq FROM PUBLIC"
        ))
        .execute(&mut *tx)
        .await?;
        if recorded.is_none() {
            let stale = sqlx::query(&format!("DELETE FROM {schema}.writer_scopes"))
                .execute(&mut *tx)
                .await?
                .rows_affected();
            if stale > 0 {
                notes.push(format!(
                    "Removed {stale} writer scope row(s) written before setup-roles: grant \
                     scopes with `oxid state grant-writer`."
                ));
            }
        }
        let e = Enforcement {
            owner_role: owner.clone(),
            writers_role: writers.clone(),
        };
        harden(&mut tx, &schema, &e).await?;
        if query_role_exists {
            // For `oxid query`'s SET ROLE fallback.
            sqlx::query(&format!("GRANT {query_role} TO {writers}"))
                .execute(&mut *tx)
                .await?;
        }
        sqlx::query(&format!(
            "INSERT INTO {schema}.enforcement (id, enabled, owner_role, writers_role, enabled_at,
                 enabled_by)
             VALUES (1, true, $1, $2, clock_timestamp(), session_user)
             ON CONFLICT (id) DO UPDATE SET enabled = true, owner_role = EXCLUDED.owner_role,
                 writers_role = EXCLUDED.writers_role, enabled_at = EXCLUDED.enabled_at,
                 enabled_by = EXCLUDED.enabled_by"
        ))
        .bind(&owner)
        .bind(&writers)
        .execute(&mut *tx)
        .await?;
        // Never finishes while PUBLIC can create objects in oxid's schema.
        let still: bool = sqlx::query_scalar("SELECT has_schema_privilege('public', $1, 'CREATE')")
            .bind(&schema)
            .fetch_one(&mut *tx)
            .await?;
        anyhow::ensure!(
            !still,
            "PUBLIC can still create objects in schema {schema} (through a role it is a member \
             of?); nothing was changed"
        );
        tx.commit().await.context("setup-roles failed")?;
        let bypass_logins = self
            .bypass_logins(&mut *self.admin_tx().await?, &owner)
            .await?;
        Ok(SetupRoles {
            owner_role: owner,
            writers_role: writers,
            revoked,
            bypass_logins,
            notes,
        })
    }

    /// Every login that bypasses the write functions (design 0008, 22.4): superusers and
    /// members of the owner role (or of `rds_superuser`, `cloudsqlsuperuser`), the owner of a
    /// `public` schema, CREATEROLE logins on PostgreSQL 15 and older, and any login that can
    /// insert, update, delete, truncate (or, 17+, maintain) an oxid table.
    async fn bypass_logins(
        &self,
        conn: &mut sqlx::PgConnection,
        owner: &str,
    ) -> Result<Vec<String>> {
        let tables: Vec<String> = existing_tables(&mut *conn, &self.schema)
            .await?
            .into_iter()
            .map(|t| format!("{}.{t}", self.schema))
            .collect();
        let version: i32 = sqlx::query_scalar("SELECT current_setting('server_version_num')::int")
            .fetch_one(&mut *conn)
            .await?;
        let mut privileges = vec!["INSERT", "UPDATE", "DELETE", "TRUNCATE"];
        if version >= 170000 {
            privileges.push("MAINTAIN");
        }
        Ok(sqlx::query_scalar(
            "SELECT r.rolname::text FROM pg_roles r
             WHERE r.rolcanlogin AND (
               r.rolsuper
               OR pg_has_role(r.oid, (SELECT o.oid FROM pg_roles o WHERE o.rolname = $1), 'MEMBER')
               OR EXISTS (SELECT 1 FROM pg_roles s
                          WHERE s.rolname IN ('rds_superuser', 'cloudsqlsuperuser')
                            AND pg_has_role(r.oid, s.oid, 'MEMBER'))
               OR pg_has_role(r.oid,
                     (SELECT n.nspowner FROM pg_namespace n WHERE n.nspname = $2), 'MEMBER')
               OR ($3 < 160000 AND r.rolcreaterole)
               OR (has_schema_privilege(r.oid, $2, 'CREATE')
                   AND NOT pg_has_role(r.oid, (SELECT o.oid FROM pg_roles o WHERE o.rolname = $1), 'MEMBER'))
               OR EXISTS (SELECT 1 FROM unnest($4::text[]) t, unnest($5::text[]) p
                          WHERE has_table_privilege(r.oid, t, p)))
             ORDER BY 1",
        )
        .bind(owner)
        .bind(&self.schema)
        .bind(version)
        .bind(&tables)
        .bind(&privileges)
        .fetch_all(&mut *conn)
        .await?)
    }

    /// `oxid state grant-writer ROLE` (design 0008, 22.12): the role (created unless
    /// `existing`), its writers-group membership and one scope row. `password` gives a new or
    /// existing role a login.
    pub async fn grant_writer(
        &self,
        role: &str,
        spec: &ScopeSpec,
        password: Option<&str>,
        existing: bool,
    ) -> Result<GrantWriter> {
        spec.check()?;
        let mut tx = self.admin_tx().await?;
        self.require_admin(&mut tx, "grant-writer").await?;
        let role = role.to_ascii_lowercase();
        anyhow::ensure!(
            is_identifier(&role),
            "Invalid role name {role:?}: use letters, digits and `_`"
        );
        let e = enforcement(&mut tx, &self.schema)
            .await?
            .context(ENFORCE_FIRST)?;
        if [&e.owner_role, &e.writers_role, &self.query_role].contains(&&role) {
            bail!("{role} is one of oxid's own roles, not a writer");
        }
        let planners_role = planners_role_name(&Self::database(&mut tx).await?, &self.schema);
        if role == planners_role {
            bail!("{role} is one of oxid's own roles, not a writer");
        }
        let found: Option<(bool, bool, bool)> = sqlx::query_as(
            "SELECT r.rolsuper, r.rolcreaterole, pg_has_role(r.oid, $2::regrole, 'MEMBER')
             FROM pg_roles r WHERE r.rolname = $1",
        )
        .bind(&role)
        .bind(&e.owner_role)
        .fetch_optional(&mut *tx)
        .await?;
        if found.is_some() {
            // One kind per role: a writer's scopes would make a plan-only scope writable.
            let (other, kind) = match spec.plan_only {
                true => (&e.writers_role, "a writer"),
                false => (&planners_role, "plan-only"),
            };
            let member: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_roles g WHERE g.rolname = $2
                                AND pg_has_role($1::regrole, g.oid, 'MEMBER'))",
            )
            .bind(&role)
            .bind(other)
            .fetch_one(&mut *tx)
            .await?;
            if member {
                bail!(
                    "{role} is {kind} already: revoke it first (`oxid state revoke-writer \
                     {role}`), or use another role"
                );
            }
        }
        let admins: Vec<String> = sqlx::query_scalar(
            "SELECT m.rolname::text FROM pg_auth_members a
             JOIN pg_roles g ON g.oid = a.roleid JOIN pg_roles m ON m.oid = a.member
             WHERE g.rolname = $1 AND a.admin_option ORDER BY 1",
        )
        .bind(&role)
        .fetch_all(&mut *tx)
        .await?;
        match found {
            Some(_) if !existing => bail!(
                "Role {role} already exists. Pass -existing to give it a scope anyway (roles \
                 holding ADMIN on it, who can grant it to themselves: {}).",
                if admins.is_empty() {
                    "none".to_string()
                } else {
                    admins.join(", ")
                }
            ),
            Some((true, ..)) => bail!("{role} is a superuser: it bypasses every scope"),
            Some((_, true, _)) => bail!(
                "{role} has CREATEROLE, which lets it grant itself other roles: a writer must \
                 never hold it"
            ),
            Some((.., true)) => bail!(
                "{role} is a member of {}: it is an administrator, not a writer",
                e.owner_role
            ),
            _ => {}
        }
        let can_create: bool = match found {
            Some(_) => {
                sqlx::query_scalar("SELECT has_schema_privilege($1, $2, 'CREATE')")
                    .bind(&role)
                    .bind(&self.schema)
                    .fetch_one(&mut *tx)
                    .await?
            }
            None => false,
        };
        if can_create {
            bail!(
                "{role} can create objects in schema {}: revoke that first (a writer must not \
                 own objects oxid will create)",
                self.schema
            );
        }
        let login = match password {
            Some(p) => {
                sqlx::query_scalar::<_, String>("SELECT format('LOGIN PASSWORD %L', $1::text)")
                    .bind(p)
                    .fetch_one(&mut *tx)
                    .await?
            }
            None => "NOLOGIN".to_string(),
        };
        let role_sql = match (found.is_some(), password.is_some()) {
            (false, _) => Some(format!(
                "CREATE ROLE {role} {login} NOSUPERUSER NOCREATEROLE"
            )),
            (true, true) => Some(format!("ALTER ROLE {role} {login}")),
            (true, false) => None,
        };
        if let Some(sql) = role_sql {
            // Never echoed: it may hold the password.
            sqlx::query(&sql)
                .execute(&mut *tx)
                .await
                .with_context(|| format!("Failed to create or alter role {role}"))?;
        }
        let group = match spec.plan_only {
            false => e.writers_role.clone(),
            true => {
                if planners(&mut tx, &self.schema, &e.owner_role)
                    .await?
                    .is_none()
                {
                    for sql in [
                        format!("CREATE ROLE {planners_role} NOLOGIN"),
                        format!(
                            "GRANT {planners_role} TO {} WITH ADMIN OPTION",
                            e.owner_role
                        ),
                    ] {
                        sqlx::query(&sql).execute(&mut *tx).await?;
                    }
                }
                planners_role
            }
        };
        // As the owner role, which holds ADMIN on the groups and owns the scopes.
        sqlx::query(&format!("SET LOCAL ROLE {}", e.owner_role))
            .execute(&mut *tx)
            .await?;
        if spec.plan_only {
            harden(&mut tx, &self.schema, &e).await?;
        }
        sqlx::query(&format!("GRANT {group} TO {role}"))
            .execute(&mut *tx)
            .await?;
        let workspace = spec.workspace.clone().unwrap_or_default();
        let id: i64 = sqlx::query_scalar(&format!(
            "INSERT INTO {}.writer_scopes (role_oid, role_name, workspace_glob, module_prefix,
                 type_glob, can_pin)
             VALUES ($1::regrole::oid, $2, $3, $4, $5, $6) RETURNING id",
            self.schema
        ))
        .bind(&role)
        .bind(&role)
        .bind(&workspace)
        .bind(&spec.module)
        .bind(&spec.type_glob)
        .bind(spec.pin)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(GrantWriter {
            role: role.clone(),
            created: found.is_none(),
            scope: Scope {
                id,
                role,
                role_exists: true,
                workspace,
                module: spec.module.clone(),
                type_glob: spec.type_glob.clone(),
                pin: spec.pin,
                plan_only: spec.plan_only,
            },
            admins,
        })
    }

    /// `oxid state revoke-writer ROLE [-scope ID]`: one or every scope of the role, and its
    /// writers-group membership once none is left. The role itself stays. How many went.
    pub async fn revoke_writer(&self, role: &str, scope: Option<i64>) -> Result<u64> {
        let role = role.to_ascii_lowercase();
        anyhow::ensure!(is_identifier(&role), "Invalid role name {role:?}");
        let mut tx = self.admin_tx().await?;
        self.require_admin(&mut tx, "revoke-writer").await?;
        let e = enforcement(&mut tx, &self.schema)
            .await?
            .context(ENFORCE_FIRST)?;
        sqlx::query(&format!("SET LOCAL ROLE {}", e.owner_role))
            .execute(&mut *tx)
            .await?;
        let removed = sqlx::query(&format!(
            "DELETE FROM {}.writer_scopes WHERE role_name = $1 AND ($2::bigint IS NULL OR id = $2)",
            self.schema
        ))
        .bind(&role)
        .bind(scope)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        let left: bool = sqlx::query_scalar(&format!(
            "SELECT EXISTS (SELECT 1 FROM {}.writer_scopes WHERE role_name = $1)",
            self.schema
        ))
        .bind(&role)
        .fetch_one(&mut *tx)
        .await?;
        let planners_role = planners_role_name(&Self::database(&mut tx).await?, &self.schema);
        for group in [&e.writers_role, &planners_role] {
            let member: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_auth_members a JOIN pg_roles g ON g.oid = a.roleid
                                JOIN pg_roles m ON m.oid = a.member
                                WHERE g.rolname = $1 AND m.rolname = $2)",
            )
            .bind(group)
            .bind(&role)
            .fetch_one(&mut *tx)
            .await?;
            if !left && member {
                sqlx::query(&format!("REVOKE {group} FROM {role}"))
                    .execute(&mut *tx)
                    .await?;
            }
        }
        tx.commit().await?;
        Ok(removed)
    }

    /// `oxid state writers`: every scope, and who bypasses them. Before setup-roles, no scope
    /// and the logins that own or may write the tables.
    pub async fn writers(&self) -> Result<Writers> {
        let mut tx = self.admin_tx().await?;
        self.require_admin(&mut tx, "oxid state writers").await?;
        let e = enforcement(&mut tx, &self.schema).await?;
        let owner = match &e {
            Some(e) => e.owner_role.clone(),
            None => {
                sqlx::query_scalar(&format!(
                "SELECT relowner::regrole::text FROM pg_class WHERE oid = '{}.resources'::regclass",
                self.schema
            ))
                .fetch_one(&mut *tx)
                .await?
            }
        };
        let planners_role = planners_role_name(&Self::database(&mut tx).await?, &self.schema);
        let scopes = match &e {
            None => Vec::new(),
            Some(_) => {
                type Row = (
                    i64,
                    String,
                    bool,
                    String,
                    Option<String>,
                    Option<String>,
                    bool,
                    bool,
                );
                let rows: Vec<Row> = sqlx::query_as(&format!(
                    "SELECT s.id, s.role_name, EXISTS (SELECT 1 FROM pg_roles r
                                  WHERE r.oid = s.role_oid AND r.rolname = s.role_name),
                                s.workspace_glob, s.module_prefix, s.type_glob, s.can_pin,
                                EXISTS (SELECT 1 FROM pg_auth_members a
                                        JOIN pg_roles g ON g.oid = a.roleid
                                        WHERE g.rolname = $1 AND a.member = s.role_oid)
                         FROM {}.writer_scopes s ORDER BY s.role_name, s.id",
                    self.schema
                ))
                .bind(&planners_role)
                .fetch_all(&mut *tx)
                .await
                .context("Only an administrator (a member of the owner role) lists writers")?;
                rows.into_iter()
                    .map(
                        |(id, role, role_exists, workspace, module, type_glob, pin, plan_only)| {
                            Scope {
                                id,
                                role,
                                role_exists,
                                workspace,
                                module,
                                type_glob,
                                pin,
                                plan_only,
                            }
                        },
                    )
                    .collect()
            }
        };
        Ok(Writers {
            enforced: e.is_some(),
            owner_role: e.as_ref().map(|e| e.owner_role.clone()),
            writers_role: e.as_ref().map(|e| e.writers_role.clone()),
            scopes,
            bypass_logins: self.bypass_logins(&mut tx, &owner).await?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn role_names_fit_and_differ() {
        let a = owner_role_name("team-a", "public");
        let b = owner_role_name("team_a", "public");
        assert!(a.starts_with("oxid_owner_team_a_public_"));
        assert_ne!(a, b);
        let long = writers_role_name(&"d".repeat(80), "s");
        assert_eq!(long.len(), 63);
        assert!(is_identifier(&long));
    }

    #[test]
    fn scope_specs_are_checked() {
        let pin_module = ScopeSpec {
            module: Some("module.a".into()),
            pin: true,
            ..Default::default()
        };
        assert!(pin_module.check().is_err());
        let bad_module = ScopeSpec {
            module: Some("module.a.".into()),
            ..Default::default()
        };
        assert!(bad_module.check().is_err());
        let ok = ScopeSpec {
            workspace: Some("prod-*".into()),
            module: Some("module.apps[\"web\"]".into()),
            type_glob: Some("aws_iam_*".into()),
            pin: false,
            plan_only: false,
        };
        ok.check().unwrap();
        let bad_type = ScopeSpec {
            type_glob: Some("x'; DROP".into()),
            ..Default::default()
        };
        assert!(bad_type.check().is_err());
        let plan_module = ScopeSpec {
            workspace: Some("prod".into()),
            module: Some("module.a".into()),
            plan_only: true,
            ..Default::default()
        };
        assert!(plan_module.check().is_err());
    }
}
