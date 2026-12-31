-- oxid's PostgreSQL write functions (migration 13, design 0008 section 22.5). Every state write
-- oxid makes on PostgreSQL goes through them. `@S@` is oxid's schema (an identifier, replaced
-- before this runs as one batch).
--
-- Versioned apart from the tables (`postgres_schema::PG_FUNCTIONS_VERSION`, recorded as the
-- comment of oxid_commit): a newer oxid installs its bodies again without a migration number,
-- so older 0.11 binaries keep opening the database. Hence: never change or remove a signature
-- an older binary calls; add an overload with another number of arguments (no defaults, which
-- would make the calls ambiguous), and keep every function name an older binary knows.
--
-- Created SECURITY INVOKER: until `oxid state setup-roles`, a caller needs the table
-- privileges itself. setup-roles makes the `oxid_*` functions SECURITY DEFINER, owned by the
-- schema's owner role, and grants them, never the tables, to writers.
--
-- Rules for every function (they run with the owner's rights once setup-roles has run):
-- * `SET search_path = pg_catalog, pg_temp`: functions and operators resolve in pg_catalog
--   only (pg_temp is never searched for them), so nothing a caller creates is ever called;
--   every table and every oxid function is schema-qualified.
-- * The caller is `session_user` (the login), never `current_user` (the owner here).
-- * No dynamic SQL. A refusal raises a custom SQLSTATE (OXW01 to OXW09) and writes nothing.
-- * `oxid__*` are helpers: never granted to writers.

-- Whether the login is unscoped (design 22.4): a member of the owner of oxid's tables, or,
-- before setup-roles, a login that holds INSERT, UPDATE and DELETE on every table the
-- functions write. Everyone else is limited to its scopes.
CREATE OR REPLACE FUNCTION @S@.oxid__unscoped() RETURNS boolean
LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
DECLARE
  t text;
  p text;
BEGIN
  IF pg_has_role(session_user, (SELECT c.relowner FROM pg_class c
                                WHERE c.oid = '@S@.resources'::regclass), 'MEMBER') THEN
    RETURN true;
  END IF;
  IF COALESCE((SELECT e.enabled FROM @S@.enforcement e WHERE e.id = 1), false) THEN
    RETURN false;
  END IF;
  FOREACH t IN ARRAY ARRAY['workspaces', 'providers', 'resources', 'resource_dependencies',
      'resource_outputs', 'resource_locks', 'runs', 'run_resources', 'resource_history',
      'pending_ops'] LOOP
    -- One privilege at a time: with a list, has_table_privilege is true when any one is held.
    FOREACH p IN ARRAY ARRAY['INSERT', 'UPDATE', 'DELETE'] LOOP
      IF NOT has_table_privilege(session_user, '@S@.' || t, p) THEN
        RETURN false;
      END IF;
    END LOOP;
  END LOOP;
  RETURN true;
END $f$;

-- First in every write function: READ COMMITTED only. Under REPEATABLE READ or SERIALIZABLE
-- the checks would read the caller's older snapshot (another login's lock just taken, a scope
-- just revoked) while the writes act on the present.
CREATE OR REPLACE FUNCTION @S@.oxid__guard() RETURNS void
LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
BEGIN
  IF current_setting('transaction_isolation') <> 'read committed' THEN
    RAISE EXCEPTION USING ERRCODE = 'OXW04',
      MESSAGE = 'oxid''s write functions run only at the READ COMMITTED isolation level';
  END IF;
END $f$;

-- `value` matches `pattern`, where `*` is any text and nothing else is a wildcard.
CREATE OR REPLACE FUNCTION @S@.oxid__glob(pattern text, value text) RETURNS boolean
LANGUAGE sql IMMUTABLE SET search_path = pg_catalog, pg_temp AS $f$
SELECT value LIKE replace(replace(replace(replace(pattern, '\', '\\'), '%', '\%'), '_', '\_'),
                          '*', '%') ESCAPE '\'
$f$;

-- The scope rows of every role the login is a member of. A dropped role matches nothing, even
-- if its OID is reused (the name must match too).
CREATE OR REPLACE FUNCTION @S@.oxid__scopes() RETURNS SETOF @S@.writer_scopes
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $f$
SELECT s.* FROM @S@.writer_scopes s
JOIN pg_roles r ON r.oid = s.role_oid AND r.rolname = s.role_name
WHERE pg_has_role(session_user, s.role_oid, 'MEMBER')
$f$;

-- An address split as `config::address::Address::parse` splits it: the module path, mode,
-- type, name and instance key (unquoted), or all NULL when it is not an address. A string key
-- runs to the first `"]`, so `["x.module.a.y"]` is a key. Identifiers are ASCII only here: an
-- address with other letters is not an address to the server (refused, never misread).
CREATE OR REPLACE FUNCTION @S@.oxid_address_parts(address text, OUT module_path text,
    OUT resource_mode text, OUT resource_type text, OUT resource_name text,
    OUT index_key text)
LANGUAGE plpgsql IMMUTABLE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
DECLARE
  ident constant text :=
    '^[abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_][abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-]*';
  rest text := address;
  id text;
  key text;
  n integer;
  path text := '';
  mode text := 'managed';
  typ text;
BEGIN
  IF address IS NULL THEN
    RETURN;
  END IF;
  -- `module.NAME[KEY].` steps
  WHILE starts_with(rest, 'module.') LOOP
    rest := substr(rest, 8);
    id := substring(rest FROM ident);
    IF id IS NULL THEN
      RETURN;
    END IF;
    rest := substr(rest, length(id) + 1);
    key := NULL;
    IF starts_with(rest, '["') THEN
      n := strpos(substr(rest, 3), '"]');
      IF n = 0 THEN
        RETURN;
      END IF;
      key := substr(rest, 1, n + 3);
      rest := substr(rest, n + 4);
    ELSIF starts_with(rest, '[') THEN
      n := strpos(rest, ']');
      IF n < 2 OR substr(rest, 2, n - 2) !~ '^(0|[123456789][0123456789]*)$' THEN
        RETURN;
      END IF;
      key := substr(rest, 1, n);
      rest := substr(rest, n + 1);
    END IF;
    path := path || CASE WHEN path = '' THEN '' ELSE '.' END || 'module.' || id
            || COALESCE(key, '');
    IF rest = '' OR NOT starts_with(rest, '.') THEN
      RETURN; -- a module path alone, or junk after a step
    END IF;
    rest := substr(rest, 2);
  END LOOP;
  IF starts_with(rest, 'data.') THEN
    mode := 'data';
    rest := substr(rest, 6);
  END IF;
  typ := substring(rest FROM ident);
  IF typ IS NULL THEN
    RETURN;
  END IF;
  rest := substr(rest, length(typ) + 1);
  IF NOT starts_with(rest, '.') THEN
    RETURN;
  END IF;
  rest := substr(rest, 2);
  id := substring(rest FROM ident);
  IF id IS NULL THEN
    RETURN;
  END IF;
  rest := substr(rest, length(id) + 1);
  key := NULL;
  IF starts_with(rest, '["') THEN
    n := strpos(substr(rest, 3), '"]');
    IF n = 0 THEN
      RETURN;
    END IF;
    key := substr(rest, 3, n - 1);
    rest := substr(rest, n + 4);
  ELSIF starts_with(rest, '[') THEN
    n := strpos(rest, ']');
    IF n < 2 OR substr(rest, 2, n - 2) !~ '^(0|[123456789][0123456789]*)$' THEN
      RETURN;
    END IF;
    key := substr(rest, 2, n - 2);
    rest := substr(rest, n + 1);
  END IF;
  IF rest <> '' THEN
    RETURN;
  END IF;
  module_path := path;
  resource_mode := mode;
  resource_type := typ;
  resource_name := id;
  index_key := key;
END $f$;

-- Whether a scope of the login covers `address` in workspace `ws` (design 22.6). The
-- workspace lock needs a whole-workspace scope (no module, no type); `pin` asks for one with
-- the pin right.
CREATE OR REPLACE FUNCTION @S@.oxid__in_scope(ws text, address text, pin boolean DEFAULT false)
RETURNS boolean
LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
DECLARE
  wsname text := (SELECT w.name FROM @S@.workspaces w WHERE w.id = ws);
  p record;
BEGIN
  IF wsname IS NULL THEN
    RETURN false;
  END IF;
  IF address IS NULL OR pin THEN
    RETURN EXISTS (SELECT 1 FROM @S@.oxid__scopes() s
                   WHERE s.module_prefix IS NULL AND s.type_glob IS NULL
                     AND (s.can_pin OR NOT pin)
                     AND @S@.oxid__glob(s.workspace_glob, wsname));
  END IF;
  IF address = '__workspace__' THEN
    RETURN @S@.oxid__in_scope(ws, NULL::text);
  END IF;
  p := @S@.oxid_address_parts(address);
  IF p.resource_type IS NULL THEN
    RETURN false;
  END IF;
  RETURN EXISTS (
    SELECT 1 FROM @S@.oxid__scopes() s
    WHERE @S@.oxid__glob(s.workspace_glob, wsname)
      AND (s.module_prefix IS NULL
           OR (s.module_prefix = '' AND p.module_path = '')
           OR (s.module_prefix <> '' AND (p.module_path = s.module_prefix
               OR starts_with(p.module_path, s.module_prefix || '.')
               OR starts_with(p.module_path, s.module_prefix || '['))))
      AND (s.type_glob IS NULL OR @S@.oxid__glob(s.type_glob, p.resource_type)));
END $f$;

-- Whether any scope of the login names workspace `ws` (its id) or, with `by_name`, the
-- workspace of that name.
CREATE OR REPLACE FUNCTION @S@.oxid__any_scope(ws text, by_name boolean DEFAULT false)
RETURNS boolean
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $f$
SELECT EXISTS (
  SELECT 1 FROM @S@.oxid__scopes() s
  WHERE @S@.oxid__glob(s.workspace_glob,
          CASE WHEN by_name THEN ws ELSE (SELECT w.name FROM @S@.workspaces w WHERE w.id = ws) END))
$f$;

CREATE OR REPLACE FUNCTION @S@.oxid__refuse_scope(ws text, address text) RETURNS void
LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
BEGIN
  RAISE EXCEPTION USING ERRCODE = 'OXW01',
    MESSAGE = format('database login %s may not write %s in workspace %s', session_user,
                     COALESCE(address, 'the whole workspace'),
                     COALESCE((SELECT w.name FROM @S@.workspaces w WHERE w.id = ws), ws));
END $f$;

-- The run a write belongs to (design 22.5, rule 1): `run_id`, or the login's one running run
-- in `ws` with that holder. For a scoped login it must be its own running run, else OXW03.
CREATE OR REPLACE FUNCTION @S@.oxid__run(ws text, run_id text, holder text, scoped boolean)
RETURNS text
LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
DECLARE
  ids text[];
BEGIN
  IF run_id IS NOT NULL THEN
    IF scoped AND NOT EXISTS (
        SELECT 1 FROM @S@.runs r WHERE r.id = run_id AND r.workspace_id = ws
          AND r.db_user = session_user::text AND r.status = 'running'
          AND r.holder IS NOT DISTINCT FROM oxid__run.holder) THEN
      RAISE EXCEPTION USING ERRCODE = 'OXW03',
        MESSAGE = format('run %s is not a running run of database login %s', run_id,
                         session_user);
    END IF;
    RETURN run_id;
  END IF;
  ids := ARRAY(SELECT r.id FROM @S@.runs r WHERE r.workspace_id = ws AND r.status = 'running'
               AND r.holder = oxid__run.holder AND r.db_user = session_user::text);
  IF cardinality(ids) = 1 THEN
    RETURN ids[1];
  END IF;
  IF scoped THEN
    RAISE EXCEPTION USING ERRCODE = 'OXW03',
      MESSAGE = format('database login %s writes only inside a run of its own (%s running)',
                       session_user, cardinality(ids));
  END IF;
  RETURN NULL;
END $f$;

-- The fence (design 22.5, rule 2): an unexpired lock with locked_by `holder` and db_role the
-- login on each of `addresses` or on the workspace, held FOR KEY SHARE until the transaction
-- ends; else OXW02. (`scoped` only names the caller in the message.)
CREATE OR REPLACE FUNCTION @S@.oxid__fence(ws text, holder text, addresses text[],
    scoped boolean) RETURNS void
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
DECLARE
  held text[];
  a text;
BEGIN
  IF cardinality(addresses) = 0 THEN
    RETURN;
  END IF;
  held := ARRAY(
    SELECT l.resource_address FROM @S@.resource_locks l
    WHERE l.workspace_id = ws AND l.locked_by = holder
      AND (l.resource_address = ANY (addresses) OR l.resource_address = '__workspace__')
      AND (l.expires_at IS NULL OR l.expires_at >= clock_timestamp())
      AND l.db_role = session_user::text
    ORDER BY l.resource_address FOR KEY SHARE);
  IF '__workspace__' = ANY (held) THEN
    RETURN;
  END IF;
  FOREACH a IN ARRAY addresses LOOP
    IF NOT a = ANY (held) THEN
      RAISE EXCEPTION USING ERRCODE = 'OXW02',
        MESSAGE = format('the state lock on %s is gone, or is not held by database login %s',
                         a, session_user),
        DETAIL = json_build_object('address', a)::text;
    END IF;
  END LOOP;
END $f$;

CREATE OR REPLACE FUNCTION @S@.oxid__stale(ws text, address text, expected bigint)
RETURNS void
LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
BEGIN
  RAISE EXCEPTION USING ERRCODE = 'OXW08',
    MESSAGE = format('state for %s changed concurrently', address),
    DETAIL = json_build_object('address', address, 'expected', expected,
      'actual', (SELECT r.version FROM @S@.resources r
                 WHERE r.workspace_id = ws AND r.address = oxid__stale.address))::text;
END $f$;

-- One history row, stamped by the server: its time, the login and the run.
CREATE OR REPLACE FUNCTION @S@.oxid__history(ws text, address text, action text,
    attributes jsonb, run text, moved_from text, scoped boolean) RETURNS void
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
BEGIN
  IF scoped AND (action IS NULL OR NOT action = ANY (ARRAY['create', 'update', 'delete',
      'replace', 'read', 'no-op', 'import', 'refresh', 'taint', 'untaint', 'replace-provider',
      'move', 'deposed', 'forget', 'replace-destroy', 'replace-create', 'recover'])) THEN
    RAISE EXCEPTION USING ERRCODE = 'OXW04',
      MESSAGE = format('history action %s is not one oxid writes', COALESCE(action, 'NULL'));
  END IF;
  INSERT INTO @S@.resource_history (id, workspace_id, address, action, attributes_json, run_id,
      captured_at, stored_masked, db_user, moved_from)
  VALUES (gen_random_uuid()::text, ws, address,
      action, NULLIF(attributes, 'null'::jsonb), run, clock_timestamp(), 1, session_user::text,
      moved_from);
END $f$;

-- Design 22.5 rule 5 for a scoped login: a row's revision is the stored one, none, or the one
-- a run of this login names recorded in this workspace; else OXW05. It binds a revision to the
-- login's own claims (its runs' commit and tree), never to what another login recorded.
CREATE OR REPLACE FUNCTION @S@.oxid__check_revision(ws text, address text,
    r @S@.resources) RETURNS void
LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
BEGIN
  IF (r.config_commit, r.config_dirty, r.config_tree, r.config_worktree, r.config_hash,
      r.config_run_id) IS NOT DISTINCT FROM (NULL::text, NULL::boolean, NULL::text, NULL::text,
      NULL::text, NULL::text)
     OR EXISTS (SELECT 1 FROM @S@.resources s
                WHERE s.workspace_id = ws AND s.address = oxid__check_revision.address
                  AND (s.config_commit, s.config_dirty, s.config_tree, s.config_worktree,
                       s.config_hash, s.config_run_id)
                      IS NOT DISTINCT FROM (r.config_commit, r.config_dirty, r.config_tree,
                       r.config_worktree, r.config_hash, r.config_run_id))
     OR EXISTS (SELECT 1 FROM @S@.runs x
                WHERE x.id = r.config_run_id AND x.workspace_id = ws
                  AND x.db_user = session_user::text
                  AND (x.config_commit, x.config_dirty, x.config_tree, x.config_worktree,
                       x.config_hash)
                      IS NOT DISTINCT FROM (r.config_commit, r.config_dirty, r.config_tree,
                       r.config_worktree, r.config_hash)) THEN
    RETURN;
  END IF;
  RAISE EXCEPTION USING ERRCODE = 'OXW05',
    MESSAGE = format('the revision of %s is neither the stored one nor one a run of this '
                     'workspace recorded', address);
END $f$;

-- One `change` op of oxid_commit (as the client's ChangeCommit): the checked row write, its
-- history row, the journal rows it ends and the one it opens. Returns an upsert's new version.
CREATE OR REPLACE FUNCTION @S@.oxid__change(ws text, run text, scoped boolean, op jsonb)
RETURNS bigint
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
DECLARE
  addr text := op->>'address';
  write text := op->>'write';
  act text := op->>'history_action';
  expected jsonb := COALESCE(op->'expected', 'null'::jsonb);
  r @S@.resources;
  p record;
  v bigint;
  existed boolean;
BEGIN
  IF write = 'upsert' THEN
    r := jsonb_populate_record(NULL::@S@.resources, op->'row');
    -- The database's clock for every login, as run times: the stale-branch guard compares a
    -- row's write time with commit times, and runners' clocks differ (bundle 3 on).
    r.updated_at := clock_timestamp();
    IF r.address IS DISTINCT FROM addr OR r.workspace_id IS DISTINCT FROM ws THEN
      RAISE EXCEPTION USING ERRCODE = 'OXW04',
        MESSAGE = format('row %s is not the address it is written at (%s)', r.address, addr);
    END IF;
    IF scoped THEN
      -- Rule 4: the columns scopes read describe the address.
      IF NOT COALESCE(act, 'update') IN ('create', 'update', 'replace', 'read', 'no-op',
          'import', 'refresh', 'taint', 'untaint', 'recover', 'move', 'replace-create') THEN
        RAISE EXCEPTION USING ERRCODE = 'OXW04',
          MESSAGE = format('%s: a row write is not a %s', addr, act);
      END IF;
      p := @S@.oxid_address_parts(addr);
      IF p.resource_type IS NULL OR p.module_path IS DISTINCT FROM r.module_path
         OR p.resource_type IS DISTINCT FROM r.resource_type
         OR p.resource_mode IS DISTINCT FROM r.resource_mode
         OR p.resource_name IS DISTINCT FROM r.resource_name
         OR (r.index_key IS NOT NULL AND r.index_key IS DISTINCT FROM p.index_key) THEN
        RAISE EXCEPTION USING ERRCODE = 'OXW04',
          MESSAGE = format('row %s: its module path, mode, type, name or key is not its '
                           'address''s', addr);
      END IF;
      PERFORM @S@.oxid__check_revision(ws, addr, r);
    END IF;
    existed := EXISTS (SELECT 1 FROM @S@.resources x
                       WHERE x.workspace_id = ws AND x.address = r.address);
    -- A scoped login's `no-op` is one only when the row stays as it is; else the server's word.
    -- Sealed values (`oxenc:1:`, a random nonce each) differ on every write whatever they
    -- hold: attributes holding one are not compared.
    IF scoped AND act = 'no-op' AND NOT EXISTS (
        SELECT 1 FROM @S@.resources x WHERE x.workspace_id = ws AND x.address = r.address
          AND x.status IS NOT DISTINCT FROM r.status
          AND x.provider_source IS NOT DISTINCT FROM r.provider_source
          AND (x.attributes_json IS NOT DISTINCT FROM r.attributes_json
               OR strpos(x.attributes_json::text, '"oxenc:1:') > 0
               OR strpos(r.attributes_json::text, '"oxenc:1:') > 0)) THEN
      act := CASE WHEN existed THEN 'update' ELSE 'create' END;
    END IF;
    IF jsonb_typeof(expected) = 'null' THEN
      INSERT INTO @S@.resources (id, workspace_id, module_path, resource_type, resource_name,
          resource_mode, provider_source, index_key, address, status, attributes_json,
          sensitive_attrs, schema_version, created_at, updated_at, version, private,
          skip_destroy, config_commit, config_dirty, config_tree, config_worktree, config_hash,
          config_run_id)
      VALUES (r.id, ws, r.module_path, r.resource_type, r.resource_name, r.resource_mode,
          r.provider_source, r.index_key, r.address, r.status, r.attributes_json,
          r.sensitive_attrs, r.schema_version, r.created_at, r.updated_at,
          COALESCE((SELECT w.serial FROM @S@.workspaces w WHERE w.id = ws), 0) + 1, r.private,
          r.skip_destroy, r.config_commit, r.config_dirty, r.config_tree, r.config_worktree,
          r.config_hash, r.config_run_id)
      ON CONFLICT (workspace_id, address) DO NOTHING
      RETURNING version INTO v;
      IF v IS NULL THEN
        PERFORM @S@.oxid__stale(ws, addr, NULL::bigint);
      END IF;
    ELSIF expected = '"any"'::jsonb THEN
      INSERT INTO @S@.resources AS t (id, workspace_id, module_path, resource_type,
          resource_name, resource_mode, provider_source, index_key, address, status,
          attributes_json, sensitive_attrs, schema_version, created_at, updated_at, version,
          private, skip_destroy, config_commit, config_dirty, config_tree, config_worktree,
          config_hash, config_run_id)
      VALUES (r.id, ws, r.module_path, r.resource_type, r.resource_name, r.resource_mode,
          r.provider_source, r.index_key, r.address, r.status, r.attributes_json,
          r.sensitive_attrs, r.schema_version, r.created_at, r.updated_at,
          COALESCE((SELECT w.serial FROM @S@.workspaces w WHERE w.id = ws), 0) + 1, r.private,
          r.skip_destroy, r.config_commit, r.config_dirty, r.config_tree, r.config_worktree,
          r.config_hash, r.config_run_id)
      ON CONFLICT (workspace_id, address) DO UPDATE SET
          provider_source = EXCLUDED.provider_source,
          status = EXCLUDED.status, attributes_json = EXCLUDED.attributes_json,
          sensitive_attrs = EXCLUDED.sensitive_attrs, schema_version = EXCLUDED.schema_version,
          updated_at = EXCLUDED.updated_at, version = t.version + 1, private = EXCLUDED.private,
          skip_destroy = EXCLUDED.skip_destroy, config_commit = EXCLUDED.config_commit,
          config_dirty = EXCLUDED.config_dirty, config_tree = EXCLUDED.config_tree,
          config_worktree = EXCLUDED.config_worktree, config_hash = EXCLUDED.config_hash,
          config_run_id = EXCLUDED.config_run_id
      RETURNING version INTO v;
    ELSIF jsonb_typeof(expected) = 'number' THEN
      UPDATE @S@.resources t SET status = r.status, attributes_json = r.attributes_json,
          sensitive_attrs = r.sensitive_attrs, schema_version = r.schema_version,
          updated_at = r.updated_at, version = t.version + 1, private = r.private,
          skip_destroy = r.skip_destroy, config_commit = r.config_commit,
          config_dirty = r.config_dirty, config_tree = r.config_tree,
          config_worktree = r.config_worktree, config_hash = r.config_hash,
          config_run_id = r.config_run_id
      WHERE t.workspace_id = ws AND t.address = r.address
        AND t.version = (expected #>> '{}')::bigint
      RETURNING t.version INTO v;
      IF v IS NULL THEN
        PERFORM @S@.oxid__stale(ws, addr, (expected #>> '{}')::bigint);
      END IF;
    ELSE
      RAISE EXCEPTION USING ERRCODE = 'OXW04', MESSAGE = 'invalid expected version';
    END IF;
    UPDATE @S@.workspaces w SET serial = w.serial + 1 WHERE w.id = ws;
    -- A scoped login's row write always gets a history row (G4); an unscoped one's only when
    -- it names one, as before (it may write the tables directly anyway).
    IF scoped THEN
      act := COALESCE(act, CASE WHEN existed THEN 'update' ELSE 'create' END);
    END IF;
  ELSIF write = 'delete' THEN
    IF scoped AND NOT COALESCE(act, 'delete') IN ('delete', 'forget', 'replace-destroy', 'move',
        'recover') THEN
      RAISE EXCEPTION USING ERRCODE = 'OXW04',
        MESSAGE = format('%s: a delete is not a %s', addr, act);
    END IF;
    IF expected = '"any"'::jsonb THEN
      DELETE FROM @S@.resources t WHERE t.workspace_id = ws AND t.address = addr
      RETURNING t.version INTO v;
    ELSIF jsonb_typeof(expected) = 'number' THEN
      DELETE FROM @S@.resources t WHERE t.workspace_id = ws AND t.address = addr
        AND t.version = (expected #>> '{}')::bigint
      RETURNING t.version INTO v;
      IF v IS NULL THEN
        PERFORM @S@.oxid__stale(ws, addr, (expected #>> '{}')::bigint);
      END IF;
    ELSE
      RAISE EXCEPTION USING ERRCODE = 'OXW04', MESSAGE = 'invalid expected version';
    END IF;
    IF v IS NOT NULL THEN
      UPDATE @S@.workspaces w SET serial = w.serial + 1 WHERE w.id = ws;
    ELSIF scoped THEN
      act := NULL; -- nothing was deleted: no `delete` history row (rule 7)
    END IF;
    IF scoped AND v IS NOT NULL THEN
      act := COALESCE(act, 'delete');
    END IF;
    v := NULL;
  ELSIF write = 'keep' THEN
    -- A history row with no row change records only a replacement's old object (rule 7).
    IF scoped AND (act IS NULL OR NOT act IN ('replace-destroy', 'forget')) THEN
      RAISE EXCEPTION USING ERRCODE = 'OXW04',
        MESSAGE = format('%s: a %s must change the row', addr, COALESCE(act, 'change'));
    END IF;
  ELSE
    RAISE EXCEPTION USING ERRCODE = 'OXW04', MESSAGE = format('invalid write %s', write);
  END IF;
  IF act IS NOT NULL THEN
    PERFORM @S@.oxid__history(ws, addr, act, op->'history_attributes', run, NULL::text, scoped);
  END IF;
  IF jsonb_typeof(op->'clears') = 'object' THEN
    DELETE FROM @S@.pending_ops o WHERE o.id = op->'clears'->>'op' AND o.workspace_id = ws;
  ELSIF op->>'clears' = 'address' THEN
    DELETE FROM @S@.pending_ops o WHERE o.workspace_id = ws AND o.address = addr;
  ELSIF op->>'clears' = 'operations' THEN
    -- The address's operations, not the objects journaled there (deposed, replace-destroy):
    -- those still exist and no row tracks them (bundle 3 on).
    DELETE FROM @S@.pending_ops o WHERE o.workspace_id = ws AND o.address = addr
      AND NOT o.action IN ('deposed', 'replace-destroy');
  END IF;
  -- The address is committed under this run's lock: the updates and deletes runs that crashed
  -- (and are known to be gone) left there are reconciled (bundle 3 on).
  DELETE FROM @S@.pending_ops o WHERE o.workspace_id = ws AND o.address = addr
    AND o.action IN ('update', 'delete') AND o.run_id IS DISTINCT FROM run
    AND EXISTS (SELECT 1 FROM @S@.runs x WHERE x.id = o.run_id AND x.status = 'crashed'
                AND x.error_code IS DISTINCT FROM 'lease_expired');
  IF jsonb_typeof(op->'journal') = 'object' THEN
    PERFORM @S@.oxid__journal_add(ws, run, scoped, op->'journal');
  END IF;
  RETURN v;
END $f$;

CREATE OR REPLACE FUNCTION @S@.oxid__journal_add(ws text, run text, scoped boolean, j jsonb)
RETURNS void
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
BEGIN
  IF j->>'workspace_id' IS DISTINCT FROM ws OR (scoped AND j->>'run_id' IS DISTINCT FROM run) THEN
    RAISE EXCEPTION USING ERRCODE = 'OXW04',
      MESSAGE = format('journal row %s is not of this workspace and run', j->>'id');
  END IF;
  INSERT INTO @S@.pending_ops (id, workspace_id, run_id, address, action, planned_json,
      created_at)
  VALUES (j->>'id', ws, j->>'run_id', j->>'address', j->>'action',
      NULLIF(j->'planned_json', 'null'::jsonb), (j->>'created_at')::timestamptz);
END $f$;

-- Every state row write (design 22.5): `ops` is a JSON array of
--   {"op":"change", address, write: upsert|delete|keep, row, expected, history_action,
--    history_attributes, clears: {"op": id} | "address" | "operations" | null, journal}
--   {"op":"move", from, to, expected, module_path, resource_name, index_key, revision}
--   {"op":"provider", address, from, to}               (state replace-provider)
--   {"op":"history", address, action, attributes}      (a scoped login: `deposed` only)
--   {"op":"journal_add", journal} | {"op":"journal_clear", id | address [, all]}
--   {"op":"deps", resource_id, depends_on: [[id, type], ...]}
-- applied in order, all or none. `expected` is null (insert only), a version, or "any". A
-- login that is not unscoped writes only in its own running run, under locks it holds, inside
-- its scopes. Returns one value per op: an upsert's or move's new version, a journal clear's
-- count, else null.
CREATE OR REPLACE FUNCTION @S@.oxid_commit(ws text, run_id text, holder text, fenced boolean,
    ops jsonb) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
DECLARE
  scoped boolean := NOT @S@.oxid__unscoped();
  run text;
  op jsonb;
  a text;
  addrs text[] := '{}';
  out jsonb := '[]'::jsonb;
  v bigint;
  n integer;
  moved boolean := false;
  cur @S@.resources;
  rev @S@.resources;
  pf record;
  pt record;
BEGIN
  PERFORM @S@.oxid__guard();
  IF jsonb_typeof(ops) IS DISTINCT FROM 'array' THEN
    RAISE EXCEPTION USING ERRCODE = 'OXW04', MESSAGE = 'ops must be a JSON array';
  END IF;
  PERFORM @S@.oxid__note_client(ws);
  IF jsonb_array_length(ops) = 0 OR EXISTS (SELECT 1 FROM jsonb_array_elements(ops) e
      WHERE e.value->>'op' IS DISTINCT FROM 'journal_clear') THEN -- clears alone always pass
    PERFORM @S@.oxid__migration_guard(ws, run_id, holder); END IF;
  IF NOT EXISTS (SELECT 1 FROM @S@.workspaces w WHERE w.id = ws) THEN
    IF scoped THEN
      PERFORM @S@.oxid__refuse_scope(ws, NULL::text);
    END IF;
  END IF;
  -- Every address the ops touch (journal rows and dependency rows are looked up first).
  FOR op IN SELECT e.value FROM jsonb_array_elements(ops) WITH ORDINALITY e ORDER BY e.ordinality
  LOOP
    CASE op->>'op'
    WHEN 'change', 'history', 'provider' THEN
      addrs := addrs || (op->>'address');
      IF jsonb_typeof(op->'clears') = 'object' THEN
        SELECT o.address INTO a FROM @S@.pending_ops o WHERE o.id = op->'clears'->>'op'
          AND o.workspace_id = ws;
        IF FOUND THEN
          addrs := addrs || a;
        END IF;
      END IF;
      IF jsonb_typeof(op->'journal') = 'object' THEN
        addrs := addrs || (op->'journal'->>'address');
      END IF;
    WHEN 'move' THEN
      addrs := addrs || ARRAY[op->>'from', op->>'to'];
    WHEN 'journal_add' THEN
      addrs := addrs || (op->'journal'->>'address');
    WHEN 'journal_clear' THEN
      IF op ? 'id' THEN
        SELECT o.address INTO a FROM @S@.pending_ops o WHERE o.id = op->>'id'
          AND o.workspace_id = ws;
        IF FOUND THEN
          addrs := addrs || a;
        END IF;
      ELSE
        addrs := addrs || (op->>'address');
      END IF;
    WHEN 'deps' THEN
      SELECT r.address INTO a FROM @S@.resources r
      WHERE r.id = op->>'resource_id' AND r.workspace_id = ws;
      IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE = 'OXW01',
          MESSAGE = format('resource %s is not in this workspace', op->>'resource_id');
      END IF;
      addrs := addrs || a;
    ELSE
      RAISE EXCEPTION USING ERRCODE = 'OXW04', MESSAGE = format('unknown op %s', op->>'op');
    END CASE;
  END LOOP;
  IF array_position(addrs, NULL) IS NOT NULL THEN
    RAISE EXCEPTION USING ERRCODE = 'OXW04', MESSAGE = 'an op without an address';
  END IF;
  addrs := ARRAY(SELECT DISTINCT x FROM unnest(addrs) x ORDER BY x);
  IF scoped THEN
    FOREACH a IN ARRAY addrs LOOP
      IF NOT @S@.oxid__in_scope(ws, a) THEN
        PERFORM @S@.oxid__refuse_scope(ws, a);
      END IF;
    END LOOP;
  END IF;
  -- Scope (a refusal names the address), then the run, then the locks (design 22.5).
  run := @S@.oxid__run(ws, run_id, holder, scoped);
  IF scoped OR fenced THEN
    PERFORM @S@.oxid__fence(ws, holder, addrs, scoped);
  END IF;

  FOR op IN SELECT e.value FROM jsonb_array_elements(ops) WITH ORDINALITY e ORDER BY e.ordinality
  LOOP
    v := NULL;
    CASE op->>'op'
    WHEN 'change' THEN
      v := @S@.oxid__change(ws, run, scoped, op);
      out := out || COALESCE(to_jsonb(v), 'null'::jsonb);
    WHEN 'move' THEN
      IF EXISTS (SELECT 1 FROM @S@.resources r WHERE r.workspace_id = ws
                 AND r.address = op->>'to') THEN
        PERFORM @S@.oxid__stale(ws, op->>'to', NULL::bigint);
      END IF;
      SELECT * INTO cur FROM @S@.resources r WHERE r.workspace_id = ws
        AND r.address = op->>'from';
      IF scoped THEN
        -- Within its type and mode: a move across types is an upsert and a delete.
        pf := @S@.oxid_address_parts(op->>'from');
        pt := @S@.oxid_address_parts(op->>'to');
        IF pt.resource_type IS NULL OR pf.resource_type IS DISTINCT FROM pt.resource_type
           OR pf.resource_mode IS DISTINCT FROM pt.resource_mode
           OR pt.module_path IS DISTINCT FROM op->>'module_path'
           OR pt.resource_name IS DISTINCT FROM op->>'resource_name'
           OR pt.index_key IS DISTINCT FROM op->>'index_key' THEN
          RAISE EXCEPTION USING ERRCODE = 'OXW04',
            MESSAGE = format('move of %s to %s: not a move within its type', op->>'from',
                             op->>'to');
        END IF;
      END IF;
      UPDATE @S@.resources r SET address = op->>'to', module_path = op->>'module_path',
          resource_name = op->>'resource_name', index_key = op->>'index_key',
          updated_at = clock_timestamp(),
          version = COALESCE((SELECT w.serial FROM @S@.workspaces w WHERE w.id = ws), 0) + 1
      WHERE r.workspace_id = ws AND r.address = op->>'from'
        AND r.version = (op->>'expected')::bigint
      RETURNING r.version INTO v;
      IF v IS NULL THEN
        PERFORM @S@.oxid__stale(ws, op->>'from', (op->>'expected')::bigint);
      END IF;
      IF jsonb_typeof(op->'revision') = 'object' THEN
        rev := jsonb_populate_record(cur, op->'revision');
        IF scoped THEN
          PERFORM @S@.oxid__check_revision(ws, op->>'to', rev);
        END IF;
        UPDATE @S@.resources r SET config_commit = rev.config_commit,
            config_dirty = rev.config_dirty, config_tree = rev.config_tree,
            config_worktree = rev.config_worktree, config_hash = rev.config_hash,
            config_run_id = rev.config_run_id
        WHERE r.workspace_id = ws AND r.address = op->>'to';
      END IF;
      -- History stays where it was written; the move is appended at the new address.
      PERFORM @S@.oxid__history(ws, op->>'to', 'move'::text, NULL::jsonb, run, op->>'from',
          scoped);
      -- Both addresses are written under this run's lock: as a commit there, the updates and
      -- deletes runs that crashed (and are known to be gone) left are reconciled (bundle 3 on).
      DELETE FROM @S@.pending_ops o WHERE o.workspace_id = ws
        AND o.address IN (op->>'from', op->>'to')
        AND o.action IN ('update', 'delete') AND o.run_id IS DISTINCT FROM run
        AND EXISTS (SELECT 1 FROM @S@.runs x WHERE x.id = o.run_id AND x.status = 'crashed'
                    AND x.error_code IS DISTINCT FROM 'lease_expired');
      moved := true;
      out := out || COALESCE(to_jsonb(v), 'null'::jsonb);
    WHEN 'provider' THEN
      UPDATE @S@.resources r SET provider_source = op->>'to', version = r.version + 1,
          updated_at = clock_timestamp()
      WHERE r.workspace_id = ws AND r.address = op->>'address'
        AND r.provider_source = op->>'from';
      GET DIAGNOSTICS n = ROW_COUNT;
      IF n <> 1 THEN
        PERFORM @S@.oxid__stale(ws, op->>'address', NULL::bigint);
      END IF;
      PERFORM @S@.oxid__history(ws, op->>'address', 'replace-provider'::text,
          jsonb_build_object('from', op->>'from', 'to', op->>'to'), run, NULL::text, scoped);
      moved := true;
      out := out || 'null'::jsonb;
    WHEN 'history' THEN
      IF scoped AND op->>'action' IS DISTINCT FROM 'deposed' THEN
        RAISE EXCEPTION USING ERRCODE = 'OXW04',
          MESSAGE = format('a history row %s needs a row change', op->>'action');
      END IF;
      PERFORM @S@.oxid__history(ws, op->>'address', op->>'action', op->'attributes', run,
          NULL::text, scoped);
      out := out || 'null'::jsonb;
    WHEN 'journal_add' THEN
      PERFORM @S@.oxid__journal_add(ws, run, scoped, op->'journal');
      out := out || 'null'::jsonb;
    WHEN 'journal_clear' THEN
      IF op ? 'id' THEN
        DELETE FROM @S@.pending_ops o WHERE o.id = op->>'id' AND o.workspace_id = ws;
      ELSE
        -- `"all": false` keeps the objects journaled there (deposed, replace-destroy).
        DELETE FROM @S@.pending_ops o WHERE o.workspace_id = ws AND o.address = op->>'address'
          AND (COALESCE((op->>'all')::boolean, true)
               OR NOT o.action IN ('deposed', 'replace-destroy'));
      END IF;
      GET DIAGNOSTICS n = ROW_COUNT;
      out := out || COALESCE(to_jsonb(n), 'null'::jsonb);
    WHEN 'deps' THEN
      IF scoped AND EXISTS (
          SELECT 1 FROM jsonb_array_elements(op->'depends_on') d
          WHERE NOT EXISTS (SELECT 1 FROM @S@.resources r
                            WHERE r.id = d->>0 AND r.workspace_id = ws)) THEN
        RAISE EXCEPTION USING ERRCODE = 'OXW01',
          MESSAGE = 'a dependency is not a resource of this workspace';
      END IF;
      DELETE FROM @S@.resource_dependencies d WHERE d.resource_id = op->>'resource_id';
      INSERT INTO @S@.resource_dependencies (resource_id, depends_on_id, dependency_type)
      SELECT op->>'resource_id', d->>0, d->>1 FROM jsonb_array_elements(op->'depends_on') d;
      out := out || 'null'::jsonb;
    END CASE;
  END LOOP;
  IF moved THEN
    UPDATE @S@.workspaces w SET serial = w.serial + 1 WHERE w.id = ws;
  END IF;
  RETURN out;
END $f$;

-- Outputs (design 22.5): `ops` is a JSON array of {"op":"set", module_path, name, value,
-- sensitive} (a sensitive value arrives encrypted), {"op":"retain", module_path, keep} and
-- {"op":"clear", module_path}. A scoped login needs its own running run, a lock it holds in
-- the workspace, and a whole-workspace scope for root outputs (a scope over the module, with
-- no type, for a module's), for every op that changes something: a `retain` or `clear` that
-- removes nothing is no write.
CREATE OR REPLACE FUNCTION @S@.oxid_set_outputs(ws text, run_id text, holder text,
    fenced boolean, ops jsonb) RETURNS void
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
DECLARE
  scoped boolean := NOT @S@.oxid__unscoped();
  checked boolean := false;
  op jsonb;
  mp text;
  n integer;
  keep text[];
  wsname text := (SELECT w.name FROM @S@.workspaces w WHERE w.id = ws);
BEGIN
  PERFORM @S@.oxid__guard();
  PERFORM @S@.oxid__note_client(ws);
  PERFORM @S@.oxid__migration_guard(ws, run_id, holder);
  FOR op IN SELECT e.value FROM jsonb_array_elements(ops) WITH ORDINALITY e ORDER BY e.ordinality
  LOOP
    mp := COALESCE(op->>'module_path', '');
    keep := ARRAY(SELECT jsonb_array_elements_text(COALESCE(op->'keep', '[]'::jsonb)));
    IF op->>'op' IS NULL OR NOT op->>'op' IN ('set', 'retain', 'clear') THEN
      RAISE EXCEPTION USING ERRCODE = 'OXW04', MESSAGE = format('unknown op %s', op->>'op');
    END IF;
    IF scoped AND op->>'op' <> 'set' AND NOT EXISTS (
        SELECT 1 FROM @S@.resource_outputs o WHERE o.workspace_id = ws AND o.module_path = mp
          AND (op->>'op' = 'clear' OR NOT o.output_name = ANY (keep))) THEN
      CONTINUE;
    END IF;
    IF scoped AND NOT (
        (mp = '' AND @S@.oxid__in_scope(ws, NULL::text))
        OR (mp <> '' AND wsname IS NOT NULL AND EXISTS (
            SELECT 1 FROM @S@.oxid__scopes() s
            WHERE s.type_glob IS NULL AND @S@.oxid__glob(s.workspace_glob, wsname)
              AND (s.module_prefix IS NULL OR (s.module_prefix <> '' AND (mp = s.module_prefix
                   OR starts_with(mp, s.module_prefix || '.')
                   OR starts_with(mp, s.module_prefix || '['))))))) THEN
      RAISE EXCEPTION USING ERRCODE = 'OXW01',
        MESSAGE = format('database login %s may not write the %s outputs of workspace %s',
                         session_user, CASE WHEN mp = '' THEN 'root' ELSE mp END,
                         COALESCE(wsname, ws));
    END IF;
    IF NOT checked THEN
      PERFORM @S@.oxid__run(ws, run_id, holder, scoped);
      IF scoped OR fenced THEN
        PERFORM 1 FROM (SELECT 1 FROM @S@.resource_locks l
                        WHERE l.workspace_id = ws AND l.locked_by = holder
                          AND (l.expires_at IS NULL OR l.expires_at >= clock_timestamp())
                          AND l.db_role = session_user::text
                        ORDER BY l.resource_address LIMIT 1 FOR KEY SHARE) s;
        IF NOT FOUND THEN
          RAISE EXCEPTION USING ERRCODE = 'OXW02',
            MESSAGE = 'the state locks of this run are gone, or are not held by this login',
            DETAIL = json_build_object('address', 'the workspace''s outputs')::text;
        END IF;
      END IF;
      checked := true;
    END IF;
    CASE op->>'op'
    WHEN 'set' THEN
      INSERT INTO @S@.resource_outputs AS t (id, workspace_id, module_path, output_name,
          output_value, sensitive, output_type)
      VALUES (gen_random_uuid()::text, ws, mp, op->>'name',
          op->>'value', (op->>'sensitive')::boolean, op->>'output_type')
      ON CONFLICT (workspace_id, module_path, output_name) DO UPDATE SET
          output_value = EXCLUDED.output_value, sensitive = EXCLUDED.sensitive,
          output_type = EXCLUDED.output_type;
      UPDATE @S@.workspaces w SET serial = w.serial + 1 WHERE w.id = ws;
    WHEN 'retain' THEN
      DELETE FROM @S@.resource_outputs o WHERE o.workspace_id = ws AND o.module_path = mp
        AND NOT (o.output_name = ANY (keep));
      GET DIAGNOSTICS n = ROW_COUNT;
      IF n > 0 THEN
        UPDATE @S@.workspaces w SET serial = w.serial + 1 WHERE w.id = ws;
      END IF;
    ELSE
      DELETE FROM @S@.resource_outputs o WHERE o.workspace_id = ws AND o.module_path = mp;
      UPDATE @S@.workspaces w SET serial = w.serial + 1 WHERE w.id = ws;
    END CASE;
  END LOOP;
END $f$;

-- oxid_set_outputs only while the workspace's serial is `expected_serial` (read before the rows
-- the values were evaluated from), checked under the workspace row's lock, which every row
-- write takes too: false, and nothing written, when another write came in between.
CREATE OR REPLACE FUNCTION @S@.oxid_set_outputs(ws text, run_id text, holder text,
    fenced boolean, ops jsonb, expected_serial bigint) RETURNS boolean
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
BEGIN
  PERFORM @S@.oxid__guard();
  IF (SELECT w.serial FROM @S@.workspaces w WHERE w.id = ws FOR UPDATE)
     IS DISTINCT FROM expected_serial THEN
    RETURN false;
  END IF;
  PERFORM @S@.oxid_set_outputs(ws, run_id, holder, fenced, ops);
  RETURN true;
END $f$;

-- Locks (design 22.5): all or nothing, under the per-workspace advisory lock, expired ones
-- reclaimed; the workspace lock conflicts with every lock. Each address must be in the
-- login's scopes (the workspace lock: a whole-workspace scope), else OXW01 naming every one
-- outside them. A conflict raises OXW09. `ttl` NULL: no expiry (unscoped logins only).
CREATE OR REPLACE FUNCTION @S@.oxid_lock(ws text, addresses text[], holder text,
    operation text, ttl double precision, info text)
RETURNS TABLE (resource_address text, lock_id text, locked_at timestamptz,
               expires_at timestamptz)
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
DECLARE
  addrs text[] := ARRAY(SELECT DISTINCT a FROM unnest(addresses) a ORDER BY a);
  outside text[];
  reclaimed text[];
  ts timestamptz;
  exp timestamptz;
  c record;
BEGIN
  PERFORM @S@.oxid__guard();
  IF cardinality(addrs) = 0 THEN
    RETURN;
  END IF;
  IF array_position(addrs, NULL) IS NOT NULL OR holder IS NULL THEN
    RAISE EXCEPTION USING ERRCODE = 'OXW04', MESSAGE = 'a lock needs an address and a holder';
  END IF;
  IF NOT @S@.oxid__unscoped() THEN
    -- A scoped login's locks always end (a lease, at most an hour: 6 run lock TTLs).
    IF ttl IS NULL OR NOT (ttl > 0 AND ttl <= 3600) THEN
      RAISE EXCEPTION USING ERRCODE = 'OXW04',
        MESSAGE = 'a lock of a scoped database login needs a TTL of at most 3600 seconds';
    END IF;
    outside := ARRAY(SELECT a FROM unnest(addrs) a WHERE NOT @S@.oxid__in_scope(ws, a));
    IF cardinality(outside) > 0 THEN
      RAISE EXCEPTION USING ERRCODE = 'OXW01',
        MESSAGE = format('database login %s may not write %s in workspace %s', session_user,
                         array_to_string(outside, ', '),
                         COALESCE((SELECT w.name FROM @S@.workspaces w WHERE w.id = ws), ws)),
        DETAIL = to_jsonb(outside)::text;
    END IF;
  END IF;
  PERFORM pg_advisory_xact_lock(hashtext(ws));
  -- The database's clock, read after the advisory lock (now() would be stale after a wait).
  ts := clock_timestamp();
  exp := CASE WHEN ttl IS NULL THEN NULL ELSE ts + make_interval(secs => ttl) END;
  WITH gone AS (
    DELETE FROM @S@.resource_locks l
    WHERE l.workspace_id = ws AND l.expires_at IS NOT NULL AND l.expires_at < ts
    RETURNING l.locked_by)
  SELECT ARRAY(SELECT DISTINCT g.locked_by FROM gone g) INTO reclaimed;
  -- A run whose locks all expired died, or lost its lease, where no one could tell (another
  -- host): crashed with error_code lease_expired (maybe still in flight), its completed_at
  -- unknown (NULL).
  UPDATE @S@.runs r SET status = 'crashed', error_code = 'lease_expired',
      error_message = 'its state locks expired (its process stopped renewing them) and '
                      'another run reclaimed them; operations it had sent to providers may '
                      'still have been running'
  WHERE r.workspace_id = ws AND r.status = 'running' AND r.holder = ANY (reclaimed)
    AND NOT EXISTS (SELECT 1 FROM @S@.resource_locks l
                    WHERE l.workspace_id = ws AND l.locked_by = r.holder);
  SELECT l.resource_address, l.locked_by, l.locked_at INTO c FROM @S@.resource_locks l
  WHERE l.workspace_id = ws
    AND ('__workspace__' = ANY (addrs) OR l.resource_address = '__workspace__'
         OR l.resource_address = ANY (addrs))
  ORDER BY l.resource_address LIMIT 1;
  IF FOUND THEN
    RAISE EXCEPTION USING ERRCODE = 'OXW09',
      MESSAGE = format('%s is locked by %s', c.resource_address, c.locked_by),
      DETAIL = json_build_object('address', c.resource_address, 'holder', c.locked_by,
                                 'acquired_at', c.locked_at)::text;
  END IF;
  RETURN QUERY
  INSERT INTO @S@.resource_locks AS l (resource_address, workspace_id, locked_at, locked_by,
      lock_id, operation, expires_at, info, db_role)
  SELECT a, ws, ts, holder, gen_random_uuid()::text,
      oxid_lock.operation, exp, oxid_lock.info, session_user::text
  FROM unnest(addrs) a
  RETURNING l.resource_address, l.lock_id, l.locked_at, l.expires_at;
END $f$;

-- Release locks by id: any for an unscoped login, else only the login's own.
CREATE OR REPLACE FUNCTION @S@.oxid_unlock(ids text[]) RETURNS integer
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
DECLARE
  n integer;
BEGIN
  PERFORM @S@.oxid__guard();
  DELETE FROM @S@.resource_locks l WHERE l.lock_id = ANY (ids)
    AND (l.db_role = session_user::text OR @S@.oxid__unscoped());
  GET DIAGNOSTICS n = ROW_COUNT;
  RETURN n;
END $f$;

-- Renew unexpired locks by id (as oxid_unlock: the login's own); returns how many.
CREATE OR REPLACE FUNCTION @S@.oxid_renew(ids text[], ttl double precision) RETURNS integer
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
DECLARE
  n integer;
BEGIN
  PERFORM @S@.oxid__guard();
  IF ttl IS NULL OR NOT ttl > 0 OR (ttl > 3600 AND NOT @S@.oxid__unscoped()) THEN
    RAISE EXCEPTION USING ERRCODE = 'OXW04',
      MESSAGE = 'a renewal needs a positive TTL (at most 3600 seconds for a scoped login)';
  END IF;
  UPDATE @S@.resource_locks l SET expires_at = clock_timestamp() + make_interval(secs => ttl)
  WHERE l.lock_id = ANY (ids) AND (l.expires_at IS NULL OR l.expires_at >= clock_timestamp())
    AND (l.db_role = session_user::text OR @S@.oxid__unscoped());
  GET DIAGNOSTICS n = ROW_COUNT;
  RETURN n;
END $f$;

-- `oxid state unlock ADDRESS`: the address must be in the login's scopes.
CREATE OR REPLACE FUNCTION @S@.oxid_force_unlock(ws text, address text) RETURNS boolean
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
DECLARE
  n integer;
BEGIN
  PERFORM @S@.oxid__guard();
  IF NOT @S@.oxid__unscoped() AND NOT @S@.oxid__in_scope(ws, address) THEN
    PERFORM @S@.oxid__refuse_scope(ws, address);
  END IF;
  DELETE FROM @S@.resource_locks l WHERE l.workspace_id = ws AND l.resource_address = address;
  GET DIAGNOSTICS n = ROW_COUNT;
  RETURN n > 0;
END $f$;

-- A dead holder's locks and runs: its locks that are the login's own, expired or in its
-- scopes are released; its running runs are marked crashed only when they are the login's own
-- (or the login is unscoped).
CREATE OR REPLACE FUNCTION @S@.oxid_release_holder(ws text, holder text) RETURNS integer
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
DECLARE
  unscoped boolean := @S@.oxid__unscoped();
  n integer;
BEGIN
  PERFORM @S@.oxid__guard();
  DELETE FROM @S@.resource_locks l WHERE l.workspace_id = ws AND l.locked_by = holder
    AND (unscoped OR l.db_role = session_user::text
         OR (l.expires_at IS NOT NULL AND l.expires_at < clock_timestamp())
         OR @S@.oxid__in_scope(ws, l.resource_address));
  GET DIAGNOSTICS n = ROW_COUNT;
  -- completed_at stays NULL: when it stopped is unknown.
  UPDATE @S@.runs r SET status = 'crashed'
  WHERE r.workspace_id = ws AND r.holder = oxid_release_holder.holder AND r.status = 'running'
    AND (unscoped OR r.db_user = session_user::text);
  -- Its runs whose lease expired are now known to be gone: no longer possibly in flight.
  UPDATE @S@.runs r SET error_code = 'unlocked'
  WHERE r.workspace_id = ws AND r.holder = oxid_release_holder.holder AND r.status = 'crashed'
    AND r.error_code = 'lease_expired' AND (unscoped OR r.db_user = session_user::text);
  RETURN n;
END $f$;

-- A run row (design 22.5): `run` holds its columns by name. db_user is the login and
-- started_at the database's clock; a scoped login needs a scope on the workspace and begins
-- only running runs.
CREATE OR REPLACE FUNCTION @S@.oxid_begin_run(ws text, run jsonb) RETURNS void
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
DECLARE
  r @S@.runs := jsonb_populate_record(NULL::@S@.runs, run);
BEGIN
  PERFORM @S@.oxid__guard();
  IF NOT @S@.oxid__unscoped() AND NOT @S@.oxid__any_scope(ws) THEN
    PERFORM @S@.oxid__refuse_scope(ws, NULL::text);
  END IF;
  -- The database's clock for every login: runners' clocks differ (the stale-branch guard
  -- compares these times with commit times).
  r.started_at := clock_timestamp();
  IF NOT @S@.oxid__unscoped() THEN
    -- Only a running run: it ends through oxid_finish_run, which stamps its end.
    IF r.status IS DISTINCT FROM 'running' THEN
      RAISE EXCEPTION USING ERRCODE = 'OXW04',
        MESSAGE = format('database login %s begins only running runs (not %s)', session_user,
                         COALESCE(r.status, 'NULL'));
    END IF;
    -- A retention-deleted run's id named by history or rows is not reused.
    IF r.id IS NULL OR r.id !~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
       OR EXISTS (SELECT 1 FROM @S@.resource_history h WHERE h.run_id = r.id)
       OR EXISTS (SELECT 1 FROM @S@.resources x WHERE x.config_run_id = r.id) THEN
      RAISE EXCEPTION USING ERRCODE = 'OXW04', MESSAGE = 'a run needs a new UUID';
    END IF;
  END IF;
  IF r.status IS NULL OR NOT r.status IN ('running', 'refused', 'succeeded') THEN
    RAISE EXCEPTION USING ERRCODE = 'OXW04',
      MESSAGE = format('a run cannot begin as %s', COALESCE(r.status, 'NULL'));
  END IF;
  INSERT INTO @S@.runs (id, workspace_id, started_at, completed_at, status, operation,
      resources_planned, error_code, error_message, holder, agent_id, invocation_id,
      initiator_kind, actor, actor_source, os_user, hostname, agent, agent_session, ci_system,
      ci_run_url, vcs_commit, reason, plan_sha256, trace_id, oxid_version, provenance_json,
      cloud_identities, config_commit, config_dirty, config_tree, config_worktree, config_hash,
      allow_stale, db_user)
  VALUES (r.id, ws, r.started_at, CASE WHEN r.status <> 'running' THEN r.started_at END,
      r.status, r.operation, COALESCE(r.resources_planned, 0), r.error_code, r.error_message,
      r.holder, r.agent_id, r.invocation_id, r.initiator_kind, r.actor, r.actor_source,
      r.os_user, r.hostname, r.agent, r.agent_session, r.ci_system, r.ci_run_url, r.vcs_commit,
      r.reason, r.plan_sha256, r.trace_id, r.oxid_version, r.provenance_json,
      r.cloud_identities, r.config_commit, r.config_dirty, r.config_tree, r.config_worktree,
      r.config_hash, r.allow_stale, session_user::text);
END $f$;

-- Complete a run: a running one only (a crashed or finished run stays as recorded), a scoped
-- login's own only, to a final status, at the database's clock (`completed_at` is ignored:
-- kept for older callers).
CREATE OR REPLACE FUNCTION @S@.oxid_finish_run(run_id text, status text, succeeded integer,
    failed integer, error_code text, error_message text, completed_at timestamptz)
RETURNS void
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
DECLARE
  scoped boolean := NOT @S@.oxid__unscoped();
  n integer;
BEGIN
  PERFORM @S@.oxid__guard();
  IF status IS NULL OR NOT status IN ('succeeded', 'failed', 'refused', 'cancelled', 'crashed')
  THEN
    RAISE EXCEPTION USING ERRCODE = 'OXW04', MESSAGE = 'a run finishes with a final status';
  END IF;
  UPDATE @S@.runs r SET completed_at = clock_timestamp(),
      status = oxid_finish_run.status, resources_succeeded = succeeded,
      resources_failed = failed, error_code = oxid_finish_run.error_code,
      error_message = oxid_finish_run.error_message
  WHERE r.id = run_id AND r.status = 'running'
    AND (NOT scoped OR r.db_user = session_user::text);
  GET DIAGNOSTICS n = ROW_COUNT;
  IF n = 0 THEN
    RAISE EXCEPTION USING ERRCODE = 'OXW03',
      MESSAGE = format('run %s is not a running run%s', run_id,
                       CASE WHEN scoped THEN ' of database login ' || session_user ELSE '' END);
  END IF;
END $f$;

-- Per-resource results of a run (a JSON array of rows with distinct addresses); a scoped
-- login: its own running run, and addresses in its scopes.
CREATE OR REPLACE FUNCTION @S@.oxid_run_results(run_id text, results jsonb) RETURNS void
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
DECLARE
  ws text;
  a text;
BEGIN
  PERFORM @S@.oxid__guard();
  IF jsonb_typeof(results) IS DISTINCT FROM 'array' THEN
    RAISE EXCEPTION USING ERRCODE = 'OXW04', MESSAGE = 'results must be a JSON array';
  END IF;
  IF NOT @S@.oxid__unscoped() THEN
    SELECT r.workspace_id INTO ws FROM @S@.runs r
    WHERE r.id = run_id AND r.db_user = session_user::text AND r.status = 'running';
    IF NOT FOUND THEN
      RAISE EXCEPTION USING ERRCODE = 'OXW03',
        MESSAGE = format('run %s is not a running run of database login %s', run_id,
                         session_user);
    END IF;
    SELECT x.resource_address INTO a FROM jsonb_to_recordset(results) AS x(resource_address text)
    WHERE x.resource_address IS NULL OR NOT @S@.oxid__in_scope(ws, x.resource_address)
    LIMIT 1;
    IF FOUND THEN
      PERFORM @S@.oxid__refuse_scope(ws, COALESCE(a, 'NULL'));
    END IF;
  END IF;
  INSERT INTO @S@.run_resources AS t (run_id, resource_address, action, status, started_at,
      completed_at, error_message, diff_json)
  SELECT oxid_run_results.run_id, x.resource_address, x.action, x.status, x.started_at,
      x.completed_at, x.error_message, x.diff_json
  FROM jsonb_to_recordset(results) AS x(resource_address text, action text, status text,
      started_at timestamptz, completed_at timestamptz, error_message text, diff_json jsonb)
  ON CONFLICT ON CONSTRAINT run_resources_pkey DO UPDATE SET
      status = EXCLUDED.status, completed_at = EXCLUDED.completed_at,
      error_message = EXCLUDED.error_message, diff_json = EXCLUDED.diff_json;
END $f$;

-- The revision pin (design 22.5): a scoped login needs the pin right on a whole-workspace
-- scope; to advance (`only_if`), also its running apply holding the workspace lock, whose
-- commit and tree are the new pin's. Whether the row changed; OXW06 when not permitted.
CREATE OR REPLACE FUNCTION @S@.oxid_set_pin(ws text, pin_commit text, pin_tree text,
    advance boolean, only_if text) RETURNS boolean
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
DECLARE
  n integer;
BEGIN
  PERFORM @S@.oxid__guard();
  PERFORM @S@.oxid__note_client(ws);
  PERFORM @S@.oxid__migration_guard(ws, NULL::text, NULL::text);
  IF NOT @S@.oxid__unscoped() THEN
    IF NOT @S@.oxid__in_scope(ws, NULL::text, true) THEN
      RAISE EXCEPTION USING ERRCODE = 'OXW06',
        MESSAGE = format('database login %s may not change the pin of workspace %s (it has '
                         'no pin right)', session_user,
                         COALESCE((SELECT w.name FROM @S@.workspaces w WHERE w.id = ws), ws));
    END IF;
    IF only_if IS NOT NULL AND NOT EXISTS (
        SELECT 1 FROM @S@.runs r
        WHERE r.workspace_id = ws AND r.db_user = session_user::text AND r.status = 'running'
          AND r.operation = 'apply' AND r.config_commit = pin_commit
          AND r.config_tree IS NOT DISTINCT FROM pin_tree
          AND EXISTS (SELECT 1 FROM @S@.resource_locks l
                      WHERE l.workspace_id = ws AND l.resource_address = '__workspace__'
                        AND l.locked_by = r.holder AND l.db_role = session_user::text
                        AND (l.expires_at IS NULL OR l.expires_at >= clock_timestamp()))) THEN
      RAISE EXCEPTION USING ERRCODE = 'OXW06',
        MESSAGE = format('database login %s may advance the pin only to the commit of its '
                         'own running apply, under the workspace lock', session_user);
    END IF;
  END IF;
  UPDATE @S@.workspaces w SET pin_commit = oxid_set_pin.pin_commit,
      pin_tree = oxid_set_pin.pin_tree, pin_advance = COALESCE(advance, false),
      updated_at = clock_timestamp()
  WHERE w.id = ws AND (only_if IS NULL OR (w.pin_commit = only_if AND w.pin_advance));
  GET DIAGNOSTICS n = ROW_COUNT;
  RETURN n > 0;
END $f$;

-- oxid_set_pin fenced (bundle 3 on): every login needs `holder`'s unexpired workspace lock,
-- held until the transaction ends.
CREATE OR REPLACE FUNCTION @S@.oxid_set_pin(ws text, pin_commit text, pin_tree text,
    advance boolean, only_if text, holder text) RETURNS boolean
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
BEGIN
  PERFORM @S@.oxid__guard();
  PERFORM @S@.oxid__fence(ws, holder, ARRAY['__workspace__'], NOT @S@.oxid__unscoped());
  RETURN @S@.oxid_set_pin(ws, pin_commit, pin_tree, advance, only_if);
END $f$;

CREATE OR REPLACE FUNCTION @S@.oxid_create_workspace(id text, name text, lineage text)
RETURNS void
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
BEGIN
  PERFORM @S@.oxid__guard();
  IF NOT @S@.oxid__unscoped() AND NOT @S@.oxid__any_scope(name, true) THEN
    RAISE EXCEPTION USING ERRCODE = 'OXW01',
      MESSAGE = format('database login %s may not create workspace %s', session_user, name);
  END IF;
  INSERT INTO @S@.workspaces (id, name, created_at, updated_at, lineage, serial)
  VALUES (id, name, clock_timestamp(), clock_timestamp(), lineage, 0);
END $f$;

-- Deleting a workspace is for unscoped logins (administrators) only.
CREATE OR REPLACE FUNCTION @S@.oxid_delete_workspace(name text) RETURNS void
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
BEGIN
  PERFORM @S@.oxid__guard();
  IF NOT @S@.oxid__unscoped() THEN
    RAISE EXCEPTION USING ERRCODE = 'OXW01',
      MESSAGE = format('database login %s may not delete workspace %s (administrators only)',
                       session_user, name);
  END IF;
  DELETE FROM @S@.workspaces w WHERE w.name = oxid_delete_workspace.name;
END $f$;

CREATE OR REPLACE FUNCTION @S@.oxid_register_provider(provider_id text, ws text,
    provider_source text, provider_version text) RETURNS void
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
BEGIN
  PERFORM @S@.oxid__guard();
  -- The workspace's provider list is shared by every module in it: a whole-workspace scope.
  IF NOT @S@.oxid__unscoped() AND NOT @S@.oxid__in_scope(ws, NULL::text) THEN
    PERFORM @S@.oxid__refuse_scope(ws, NULL::text);
  END IF;
  INSERT INTO @S@.providers AS t (id, workspace_id, source, version)
  VALUES (provider_id, ws, provider_source, provider_version)
  ON CONFLICT (workspace_id, source) DO UPDATE SET version = EXCLUDED.version;
END $f$;

-- An import's lineage and serial (design 0008, 10.3): the workspace's serial at least
-- `new_serial` (0 to 2^62), and its lineage `new_lineage` when given. A whole-workspace write: a
-- scoped login needs a whole-workspace scope and its own running run, and changes the lineage
-- only of a workspace that held no row before this transaction (an import into it). `fresh` is
-- ignored (kept for older callers): it set every version back to 1 and the serial below the
-- workspace's, so a saved plan could match again.
CREATE OR REPLACE FUNCTION @S@.oxid_adopt_lineage(ws text, run_id text, holder text,
    new_lineage text, new_serial bigint, fresh boolean) RETURNS void
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
DECLARE
  scoped boolean := NOT @S@.oxid__unscoped();
BEGIN
  PERFORM @S@.oxid__guard();
  PERFORM @S@.oxid__note_client(ws);
  PERFORM @S@.oxid__migration_guard(ws, run_id, holder);
  IF scoped AND NOT @S@.oxid__in_scope(ws, NULL::text) THEN
    PERFORM @S@.oxid__refuse_scope(ws, NULL::text);
  END IF;
  PERFORM @S@.oxid__run(ws, run_id, holder, scoped);
  IF scoped THEN
    PERFORM @S@.oxid__fence(ws, holder, ARRAY['__workspace__'], scoped);
  END IF;
  IF new_serial IS NULL OR new_serial < 0 OR new_serial > 4611686018427387904 THEN
    RAISE EXCEPTION USING ERRCODE = 'OXW04',
      MESSAGE = format('serial %s is out of range (0 to 2^62)', COALESCE(new_serial::text, 'NULL'));
  END IF;
  -- A row from an earlier transaction (its xmin is not this one's): history, or a resource.
  IF scoped AND NULLIF(new_lineage, '') IS NOT NULL
     AND new_lineage IS DISTINCT FROM (SELECT w.lineage FROM @S@.workspaces w WHERE w.id = ws)
     AND (EXISTS (SELECT 1 FROM @S@.resource_history h WHERE h.workspace_id = ws
                    AND h.xmin::text <> (txid_current() % 4294967296)::text)
          OR EXISTS (SELECT 1 FROM @S@.resources r WHERE r.workspace_id = ws
                       AND r.xmin::text <> (txid_current() % 4294967296)::text)) THEN
    RAISE EXCEPTION USING ERRCODE = 'OXW01',
      MESSAGE = format('database login %s may change the lineage only of an empty workspace '
                       '(an administrator adopts one for a workspace with state)', session_user);
  END IF;
  UPDATE @S@.workspaces w
  SET lineage = COALESCE(NULLIF(new_lineage, ''), w.lineage),
      serial = GREATEST(w.serial, new_serial),
      updated_at = clock_timestamp()
  WHERE w.id = ws;
END $f$;

-- oxid_adopt_lineage fenced (bundle 3 on): with `fenced`, every login needs `holder`'s
-- unexpired workspace lock, held until the transaction ends (a lease lost writes nothing).
CREATE OR REPLACE FUNCTION @S@.oxid_adopt_lineage(ws text, run_id text, holder text,
    new_lineage text, new_serial bigint, fresh boolean, fenced boolean) RETURNS void
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
BEGIN
  PERFORM @S@.oxid__guard();
  IF fenced THEN
    PERFORM @S@.oxid__fence(ws, holder, ARRAY['__workspace__'], NOT @S@.oxid__unscoped());
  END IF;
  PERFORM @S@.oxid_adopt_lineage(ws, run_id, holder, new_lineage, new_serial, fresh);
END $f$;

-- Re-encryption of a workspace's stored values (`oxid state encryption enable`, `rekey`,
-- `disable`): the value columns of the given rows replaced as they are, with no version,
-- serial or history change (the values do not change, only how they are stored). For
-- unscoped logins (administrators) only. History rows are not among them: no function
-- changes history; the administrator's own UPDATE privilege re-encrypts those.
CREATE OR REPLACE FUNCTION @S@.oxid_reseal(ws text, ops jsonb) RETURNS void
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
DECLARE
  op jsonb;
BEGIN
  PERFORM @S@.oxid__guard();
  IF NOT @S@.oxid__unscoped() THEN
    RAISE EXCEPTION USING ERRCODE = 'OXW01',
      MESSAGE = format('database login %s may not re-encrypt workspace state: an '
                       'administrator runs oxid state encryption', session_user);
  END IF;
  FOR op IN SELECT e.value FROM jsonb_array_elements(ops) e LOOP
    CASE op->>'table'
    WHEN 'resources' THEN
      UPDATE @S@.resources r SET attributes_json = op->'attributes_json',
          private = (op->>'private')::bytea
      WHERE r.id = op->>'id' AND r.workspace_id = ws;
    WHEN 'pending_ops' THEN
      UPDATE @S@.pending_ops p SET planned_json = op->'planned_json'
      WHERE p.id = op->>'id' AND p.workspace_id = ws;
    WHEN 'resource_outputs' THEN
      IF (op->>'delete')::boolean THEN
        DELETE FROM @S@.resource_outputs o WHERE o.id = op->>'id' AND o.workspace_id = ws;
      ELSE
        UPDATE @S@.resource_outputs o SET output_value = op->>'output_value'
        WHERE o.id = op->>'id' AND o.workspace_id = ws;
      END IF;
    ELSE
      RAISE EXCEPTION USING ERRCODE = 'OXW04', MESSAGE = format('unknown table %s', op->>'table');
    END CASE;
  END LOOP;
END $f$;

-- oxid_reseal fenced (0.11.2 on): the workspace lock of `holder` (the key change's) unexpired
-- and the login's, held until the transaction ends, and each resource at the `version` read
-- (OXW08 when it changed meanwhile). An expired lease fails with OXW02, writing nothing.
CREATE OR REPLACE FUNCTION @S@.oxid_reseal(ws text, holder text, ops jsonb) RETURNS void
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
DECLARE
  op jsonb;
BEGIN
  PERFORM @S@.oxid__guard();
  IF NOT @S@.oxid__unscoped() THEN
    RAISE EXCEPTION USING ERRCODE = 'OXW01',
      MESSAGE = format('database login %s may not re-encrypt workspace state: an '
                       'administrator runs oxid state encryption', session_user);
  END IF;
  PERFORM @S@.oxid__fence(ws, holder, ARRAY['__workspace__'], false);
  FOR op IN SELECT e.value FROM jsonb_array_elements(ops) e LOOP
    IF op->>'table' = 'resources' THEN
      UPDATE @S@.resources r SET attributes_json = op->'attributes_json',
          private = (op->>'private')::bytea
      WHERE r.id = op->>'id' AND r.workspace_id = ws AND r.version = (op->>'version')::bigint;
      IF NOT FOUND THEN
        PERFORM @S@.oxid__stale(ws, op->>'address', (op->>'version')::bigint);
      END IF;
    ELSE
      PERFORM @S@.oxid_reseal(ws, jsonb_build_array(op));
    END IF;
  END LOOP;
END $f$;

-- EXECUTE on these functions only for the login migrating and the roles that hold DML on
-- oxid's tables (they are SECURITY INVOKER until setup-roles); never PUBLIC.
DO $do$
DECLARE
  f regprocedure;
  g name;
BEGIN
  FOR f IN SELECT p.oid::regprocedure FROM pg_proc p
           WHERE p.pronamespace = '@S@'::regnamespace AND p.proname LIKE 'oxid\_%' LOOP
    EXECUTE format('REVOKE ALL ON FUNCTION %s FROM PUBLIC', f);
    FOR g IN SELECT DISTINCT r.rolname FROM pg_class c
             CROSS JOIN LATERAL aclexplode(c.relacl) a JOIN pg_roles r ON r.oid = a.grantee
             WHERE c.oid = '@S@.resources'::regclass
               AND a.privilege_type IN ('INSERT', 'UPDATE', 'DELETE') LOOP
      EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO %I', f, g);
    END LOOP;
  END LOOP;
  FOR g IN SELECT DISTINCT r.rolname FROM pg_class c
           CROSS JOIN LATERAL aclexplode(c.relacl) a JOIN pg_roles r ON r.oid = a.grantee
           WHERE c.oid = '@S@.resources'::regclass
             AND a.privilege_type IN ('INSERT', 'UPDATE', 'DELETE') LOOP
    EXECUTE format('GRANT SELECT ON @S@.enforcement TO %I', g);
  END LOOP;
END $do$;
