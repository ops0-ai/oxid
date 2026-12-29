-- Grants for version 4 (design 0010, 4.5, 5.1), after the functions (the version 3 block ran
-- before these existed), and again by `migrate` when a role that may write resources lacks
-- them (`postgres_schema::PG_V4_GRANTS_SQL`); idempotent. EXECUTE for the roles that hold DML
-- on resources, never PUBLIC; the record read also for every role that may read resources (a
-- read-only login's `plan`). The side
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
                    OR (a.privilege_type = 'SELECT' AND fname = 'oxid_migration_record')) LOOP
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
