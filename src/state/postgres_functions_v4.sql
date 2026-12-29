
-- Version 4 (0.11.4, design 0010 section 4.5): new functions only. Every version 3 function
-- above keeps its name, signature and meaning; four of them gained the two lines that call
-- oxid__note_client and oxid__migration_guard. Same rules as above. The side tables these
-- read and write (`side_tables.rs`) are created in the same transaction, before this runs.

-- Whether a migration record may move from `from_state` to `to_state` (design 0010, 5.2).
-- Called only for a real state change: a put that keeps the state is always allowed.
-- `tests/functions_v4_test.rs` compares it, pair by pair, with `migration::record::allowed`.
CREATE OR REPLACE FUNCTION @S@.oxid__migration_edge(from_state text, to_state text)
RETURNS boolean
LANGUAGE sql IMMUTABLE SET search_path = pg_catalog, pg_temp AS $f$
SELECT (from_state, to_state) IN (
  ('assessed', 'snapshotted'),
  ('snapshotted', 'shadow_verified'),
  ('shadow_verified', 'shadow_verified'),
  ('shadow_verified', 'source_frozen'),
  ('source_frozen', 'shadow_verified'),
  ('source_frozen', 'final_sync'),
  ('final_sync', 'cutover_verified'),
  ('cutover_verified', 'oxid_owned'),
  ('assessed', 'aborted'),
  ('snapshotted', 'aborted'),
  ('shadow_verified', 'aborted'),
  ('source_frozen', 'aborted'),
  ('final_sync', 'aborted'),
  ('cutover_verified', 'aborted'),
  ('oxid_owned', 'source_written'),
  ('source_written', 'oxid_owned'),
  ('oxid_owned', 'hand_back_pending'),
  ('source_written', 'hand_back_pending'),
  ('hand_back_pending', 'oxid_owned'),
  ('hand_back_pending', 'source_owned'),
  ('final_sync', 'final_sync'),
  ('cutover_verified', 'final_sync'),
  ('final_sync', 'oxid_owned'),
  ('oxid_owned', 'source_owned'),
  ('source_written', 'source_owned'),
  ('oxid_owned', 'retired'),
  ('source_written', 'retired'))
$f$;

-- The workspace's active migration record as JSON (`to_jsonb` of the row), or NULL. Read by
-- every hook of a 0.11.4 run, planners and read-only logins included (design 0010, 4.5).
CREATE OR REPLACE FUNCTION @S@.oxid_migration_record(ws text) RETURNS jsonb
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $f$
SELECT to_jsonb(m) FROM @S@.migration_records m WHERE m.workspace_id = ws AND m.active
$f$;

-- The only writer of migration_records (design 0010, 5.1): compare and set on `version`.
-- `expected` NULL inserts a new `assessed` record; else the stored record must be at
-- `expected` (OXW11, detail {"found": version}, when not), and a change of state must be an
-- edge (OXW12, detail {"from", "to"}). The database's clock stamps updated_at and
-- last_event_at on every put, created_at on the insert, state_changed_at when the state
-- changes. A second active record in the workspace fails on the unique index (23505), which
-- the client reads as changed too. Unscoped logins and whole-workspace scopes only.
CREATE OR REPLACE FUNCTION @S@.oxid_put_migration_record(ws text, rec jsonb, expected bigint)
RETURNS bigint
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
DECLARE
  st text := rec->>'state';
  act boolean;
  t timestamptz := clock_timestamp();
  stored_state text;
  stored_version bigint;
  v bigint;
BEGIN
  PERFORM @S@.oxid__guard();
  IF NOT @S@.oxid__unscoped() AND NOT @S@.oxid__in_scope(ws, NULL::text) THEN
    PERFORM @S@.oxid__refuse_scope(ws, NULL::text);
  END IF;
  IF jsonb_typeof(rec) IS DISTINCT FROM 'object' OR rec->>'id' IS NULL
     OR rec->>'workspace_id' IS DISTINCT FROM ws
     OR jsonb_typeof(rec->'source_json') IS DISTINCT FROM 'object'
     OR st IS NULL OR NOT st IN ('assessed', 'snapshotted', 'shadow_verified', 'source_frozen',
       'final_sync', 'cutover_verified', 'oxid_owned', 'source_written', 'hand_back_pending',
       'source_owned', 'aborted', 'retired') THEN
    RAISE EXCEPTION USING ERRCODE = 'OXW04',
      MESSAGE = format('not a migration record of workspace %s', ws);
  END IF;
  act := NOT st IN ('aborted', 'source_owned', 'retired');
  IF jsonb_typeof(rec->'active') IS DISTINCT FROM 'boolean' OR (rec->>'active')::boolean <> act
  THEN
    RAISE EXCEPTION USING ERRCODE = 'OXW04',
      MESSAGE = format('a migration record in %s is %sactive', st,
                       CASE WHEN act THEN '' ELSE 'in' END);
  END IF;
  IF expected IS NULL THEN
    IF st <> 'assessed' THEN
      RAISE EXCEPTION USING ERRCODE = 'OXW12',
        MESSAGE = format('a migration record may not move from none to %s', st),
        DETAIL = json_build_object('from', 'none', 'to', st)::text;
    END IF;
    INSERT INTO @S@.migration_records (id, workspace_id, state, active, source_json,
        attestation_json, verify_json, last_event_run_id, last_event_at, created_at,
        updated_at, state_changed_at, version)
    VALUES (rec->>'id', ws, st, act, rec->'source_json',
        NULLIF(rec->'attestation_json', 'null'::jsonb), NULLIF(rec->'verify_json', 'null'::jsonb),
        rec->>'last_event_run_id', t, t, t, t, 1);
    RETURN 1;
  END IF;
  SELECT m.state, m.version INTO stored_state, stored_version FROM @S@.migration_records m
  WHERE m.id = rec->>'id' AND m.workspace_id = ws FOR UPDATE;
  IF NOT FOUND OR stored_version <> expected THEN
    RAISE EXCEPTION USING ERRCODE = 'OXW11',
      MESSAGE = format('the migration record of workspace %s changed meanwhile (expected '
                       'version %s, found %s)', ws, expected, COALESCE(stored_version::text, 'none')),
      DETAIL = json_build_object('found', stored_version)::text;
  END IF;
  IF stored_state <> st AND NOT @S@.oxid__migration_edge(stored_state, st) THEN
    RAISE EXCEPTION USING ERRCODE = 'OXW12',
      MESSAGE = format('a migration record may not move from %s to %s', stored_state, st),
      DETAIL = json_build_object('from', stored_state, 'to', st)::text;
  END IF;
  UPDATE @S@.migration_records m SET state = st, active = act,
      source_json = rec->'source_json',
      attestation_json = NULLIF(rec->'attestation_json', 'null'::jsonb),
      verify_json = NULLIF(rec->'verify_json', 'null'::jsonb),
      last_event_run_id = rec->>'last_event_run_id', last_event_at = t, updated_at = t,
      state_changed_at = CASE WHEN m.state = st THEN m.state_changed_at ELSE t END,
      version = m.version + 1
  WHERE m.id = rec->>'id' AND m.workspace_id = ws
  RETURNING m.version INTO v;
  RETURN v;
END $f$;

-- Whether `client` (`oxid.client`, set transaction-locally before every write function call
-- by oxid 0.11.4 and later) names 0.11.4 or later: NULL or unparsable is older.
-- (`WHERE m IS NOT NULL`: arrays compare NULL elements as greater than any number.)
CREATE OR REPLACE FUNCTION @S@.oxid__client_current(client text) RETURNS boolean
LANGUAGE sql IMMUTABLE SET search_path = pg_catalog, pg_temp AS $f$
SELECT COALESCE((
  SELECT ARRAY[m[1]::numeric, m[2]::numeric, m[3]::numeric] >= ARRAY[0, 11, 4]::numeric[]
  FROM regexp_match(client, '^([0123456789]{1,9})\.([0123456789]{1,9})\.([0123456789]{1,9})') m
  WHERE m IS NOT NULL), false)
$f$;

-- The older-runner signal (design 0010, 5.5): a write by an oxid older than 0.11.4 notes
-- (workspace, login, its oxid.client) in client_sightings, at most once an hour per row so
-- parallel commits do not queue on it. A current client returns before anything else; a
-- sighting that fails (no grant, a lock timeout, no such workspace) never fails the write.
CREATE OR REPLACE FUNCTION @S@.oxid__note_client(ws text) RETURNS void
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
DECLARE
  c text := COALESCE(current_setting('oxid.client', true), '');
  seen timestamptz;
BEGIN
  IF @S@.oxid__client_current(c) THEN
    RETURN;
  END IF;
  BEGIN
    SELECT s.last_seen INTO seen FROM @S@.client_sightings s
    WHERE s.workspace_id = ws AND s.db_user = session_user::text AND s.client = c;
    IF seen IS NULL OR seen < clock_timestamp() - interval '1 hour' THEN
      INSERT INTO @S@.client_sightings AS s (workspace_id, db_user, client, last_seen)
      VALUES (ws, session_user::text, c, clock_timestamp())
      ON CONFLICT (workspace_id, db_user, client) DO UPDATE SET last_seen = EXCLUDED.last_seen;
    END IF;
  EXCEPTION WHEN OTHERS THEN
    NULL;
  END;
END $f$;

-- Older clients' sightings in `ws` in the last `since_secs` seconds, on the database's clock.
CREATE OR REPLACE FUNCTION @S@.oxid_older_client_seen(ws text, since_secs double precision)
RETURNS TABLE (db_user text, client text, last_seen timestamptz)
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $f$
SELECT s.db_user, s.client, s.last_seen FROM @S@.client_sightings s
WHERE s.workspace_id = ws AND s.last_seen >= clock_timestamp() - make_interval(secs => since_secs)
$f$;

-- The commit guard (design 0010, 5.3), in oxid_commit, oxid_set_outputs, oxid_set_pin and
-- oxid_adopt_lineage: while the workspace's active record is hand_back_pending or
-- source_written, a write is refused (OXW10) unless its run is a sync or a state export (or,
-- in source_written, a state recover or pending reconcile), or `holder`'s earliest unexpired
-- lock in the workspace predates the record's move there (both the database's clock). The run
-- is `run_id`, else the holder's single running run; none, an unknown one, or no holder (a pin
-- change): refused. Otherwise one index probe and back.
CREATE OR REPLACE FUNCTION @S@.oxid__migration_guard(ws text, run_id text, holder text)
RETURNS void
LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
DECLARE
  rec record;
  run text := run_id;
  op text;
  earliest timestamptz;
BEGIN
  -- A login granted table rights after the version 4 install lacks the copied grant: say so.
  IF NOT has_table_privilege('@S@.migration_records', 'SELECT') THEN
    RAISE EXCEPTION USING ERRCODE = '42501',
      MESSAGE = format('database login %s needs SELECT on @S@.migration_records: grant it as '
                       'on resources, or run `oxid state migrate` again, which copies the '
                       'grants', session_user);
  END IF;
  SELECT m.id, m.state, m.state_changed_at INTO rec FROM @S@.migration_records m
  WHERE m.workspace_id = ws AND m.active AND m.state IN ('hand_back_pending', 'source_written');
  IF NOT FOUND THEN
    RETURN;
  END IF;
  IF holder IS NOT NULL THEN
    IF run IS NULL THEN
      run := @S@.oxid__run(ws, NULL::text, holder, false);
    END IF;
    SELECT r.operation INTO op FROM @S@.runs r WHERE r.id = run AND r.workspace_id = ws;
    IF op IN ('sync', 'state export')
       OR (rec.state = 'source_written' AND op IN ('state recover', 'state pending reconcile')) THEN
      RETURN;
    END IF;
    IF op IS NOT NULL THEN
      SELECT min(l.locked_at) INTO earliest FROM @S@.resource_locks l
      WHERE l.workspace_id = ws AND l.locked_by = holder
        AND (l.expires_at IS NULL OR l.expires_at >= clock_timestamp());
      IF earliest <= rec.state_changed_at THEN
        RETURN;
      END IF;
    END IF;
  END IF;
  RAISE EXCEPTION USING ERRCODE = 'OXW10',
    MESSAGE = format('workspace %s is in %s (migration %s): writes that began after %s are '
                     'refused; %s',
                     COALESCE((SELECT w.name FROM @S@.workspaces w WHERE w.id = ws), ws),
                     rec.state, rec.id, rec.state_changed_at,
                     CASE rec.state WHEN 'hand_back_pending'
                       THEN '`oxid sync` after the export is pushed ends it'
                       ELSE '`oxid migration reconfirm` (or `reconfirm -adopt-source`), `oxid '
                            'migration handback`, or `oxid migration retire` when the source is '
                            'gone or unreadable ends it' END),
    DETAIL = json_build_object('migration', rec.id, 'state', rec.state,
                               'since', rec.state_changed_at)::text;
END $f$;

-- The workspace's plan commitment key when encryption is off (design 0010, 12.4): the stored
-- one, or, with `new_key` (32 bytes from the client's random source), that one stored first
-- when there is none (two first calls agree on one). NULL when there is none and `new_key` is
-- NULL (a read-only database makes none) or the transaction is read-only. Scoped logins
-- (planners included) need a scope naming the workspace.
CREATE OR REPLACE FUNCTION @S@.oxid_plan_key(ws text, new_key bytea) RETURNS bytea
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
DECLARE
  k bytea;
BEGIN
  PERFORM @S@.oxid__guard();
  IF NOT @S@.oxid__unscoped() AND NOT @S@.oxid__any_scope(ws) THEN
    PERFORM @S@.oxid__refuse_scope(ws, NULL::text);
  END IF;
  SELECT p.key INTO k FROM @S@.plan_keys p WHERE p.workspace_id = ws;
  -- A read-only transaction (a read-only login or standby) makes none either.
  IF FOUND OR new_key IS NULL OR current_setting('transaction_read_only') = 'on' THEN
    RETURN k;
  END IF;
  IF octet_length(new_key) <> 32 THEN
    RAISE EXCEPTION USING ERRCODE = 'OXW04', MESSAGE = 'a plan key is 32 bytes';
  END IF;
  INSERT INTO @S@.plan_keys AS p (workspace_id, key, created_at)
  VALUES (ws, new_key, clock_timestamp())
  ON CONFLICT (workspace_id) DO NOTHING;
  RETURN (SELECT p.key FROM @S@.plan_keys p WHERE p.workspace_id = ws);
END $f$;

-- `oxid workspace delete` for 0.11.4 (design 0010, 4.5): refused (OXW10) while a record past
-- `assessed` is active; else the workspace's other records go, then the workspace, in one
-- call (migration_records restricts the delete otherwise). Administrators only, as in v3.
CREATE OR REPLACE FUNCTION @S@.oxid_delete_workspace_v4(name text) RETURNS void
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $f$
#variable_conflict error
DECLARE
  wid text;
  st text;
BEGIN
  PERFORM @S@.oxid__guard();
  IF NOT @S@.oxid__unscoped() THEN
    RAISE EXCEPTION USING ERRCODE = 'OXW01',
      MESSAGE = format('database login %s may not delete workspace %s (administrators only)',
                       session_user, name);
  END IF;
  SELECT w.id INTO wid FROM @S@.workspaces w WHERE w.name = oxid_delete_workspace_v4.name
  FOR UPDATE;
  IF NOT FOUND THEN
    RETURN;
  END IF;
  SELECT m.state INTO st FROM @S@.migration_records m
  WHERE m.workspace_id = wid AND m.active AND m.state <> 'assessed';
  IF FOUND THEN
    RAISE EXCEPTION USING ERRCODE = 'OXW10',
      MESSAGE = format('Workspace %s is being migrated (%s): finish or abort the migration '
                       '(`oxid migration status`) before deleting it. Nothing was deleted.',
                       name, st);
  END IF;
  DELETE FROM @S@.migration_records m WHERE m.workspace_id = wid;
  DELETE FROM @S@.workspaces w WHERE w.id = wid;
END $f$;

-- Grants for version 4 (the block above ran before these functions existed), as there:
-- EXECUTE for the roles that hold DML on resources, never PUBLIC; the record and sightings
-- reads also for every role that may read resources (a read-only login's `plan`). The side
-- tables get the rights each role holds on resources, so their INVOKER functions work for
-- every login before setup-roles; plan_keys and client_sightings only for roles that write.
DO $do$
DECLARE
  f regprocedure;
  fname name;
  g name;
  p text;
  t text;
BEGIN
  FOR f, fname IN SELECT x.oid::regprocedure, x.proname FROM pg_proc x
           WHERE x.pronamespace = '@S@'::regnamespace
             AND x.proname IN ('oxid__migration_edge', 'oxid_migration_record',
               'oxid_put_migration_record', 'oxid__client_current', 'oxid__note_client',
               'oxid_older_client_seen', 'oxid__migration_guard', 'oxid_plan_key',
               'oxid_delete_workspace_v4') LOOP
    EXECUTE format('REVOKE ALL ON FUNCTION %s FROM PUBLIC', f);
    FOR g IN SELECT DISTINCT r.rolname FROM pg_class c
             CROSS JOIN LATERAL aclexplode(c.relacl) a JOIN pg_roles r ON r.oid = a.grantee
             WHERE c.oid = '@S@.resources'::regclass
               AND (a.privilege_type IN ('INSERT', 'UPDATE', 'DELETE')
                    OR (a.privilege_type = 'SELECT'
                        AND fname IN ('oxid_migration_record', 'oxid_older_client_seen'))) LOOP
      EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO %I', f, g);
    END LOOP;
  END LOOP;
  FOR g, p IN SELECT DISTINCT r.rolname, a.privilege_type FROM pg_class c
           CROSS JOIN LATERAL aclexplode(c.relacl) a JOIN pg_roles r ON r.oid = a.grantee
           WHERE c.oid = '@S@.resources'::regclass
             AND a.privilege_type IN ('SELECT', 'INSERT', 'UPDATE', 'DELETE') LOOP
    EXECUTE format('GRANT %s ON @S@.migration_records TO %I', p, g);
  END LOOP;
  FOREACH t IN ARRAY ARRAY['plan_keys', 'client_sightings'] LOOP
    FOR g, p IN SELECT DISTINCT r.rolname, a.privilege_type FROM pg_class c
             CROSS JOIN LATERAL aclexplode(c.relacl) a JOIN pg_roles r ON r.oid = a.grantee
             WHERE c.oid = '@S@.resources'::regclass
               AND a.privilege_type IN ('SELECT', 'INSERT', 'UPDATE', 'DELETE')
               AND EXISTS (SELECT 1 FROM aclexplode(c.relacl) w WHERE w.grantee = a.grantee
                           AND w.privilege_type IN ('INSERT', 'UPDATE', 'DELETE')) LOOP
      EXECUTE format('GRANT %s ON @S@.%I TO %I', p, t, g);
    END LOOP;
  END LOOP;
END $do$;
