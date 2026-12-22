-- Included once per database inside the view transaction in 002_ops_views.sql.
REVOKE ALL PRIVILEGES ON DATABASE :"DBNAME" FROM :"dataops_role";
REVOKE ALL PRIVILEGES ON SCHEMA public FROM :"dataops_role";
REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA public FROM :"dataops_role";
REVOKE ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public FROM :"dataops_role";
REVOKE ALL PRIVILEGES ON ALL ROUTINES IN SCHEMA public FROM :"dataops_role";
REVOKE ALL PRIVILEGES ON TABLE :dataops_views FROM PUBLIC, :"dataops_role";

GRANT CONNECT ON DATABASE :"DBNAME" TO :"dataops_role";
GRANT USAGE ON SCHEMA public TO :"dataops_role";
GRANT SELECT ON TABLE :dataops_views TO :"dataops_role";

SET LOCAL dataops.approved_views TO :'dataops_views';

-- PostgreSQL grants through PUBLIC are additive. Fail closed on effective access
-- outside the view allowlist, including inherited PUBLIC column grants.
DO $verify$
DECLARE
  reader oid := 'dataops_ops_ro'::regrole;
  approved oid[] := string_to_array(current_setting('dataops.approved_views'), ',')::regclass[];
  -- Preserve PUBLIC EXECUTE for these application routines. Match the exact
  -- database, schema, name, and argument list so other routines still fail.
  allowed_routine oid := CASE current_database()
    WHEN 'home_keep' THEN to_regprocedure('public.assign_member_apps()')
    WHEN 'ai_control' THEN to_regprocedure('public.ai_check_local()')
  END;
BEGIN
  IF has_database_privilege(reader, current_database(), 'CREATE')
    OR EXISTS (
      SELECT FROM pg_namespace
      WHERE has_schema_privilege(reader, oid, 'CREATE')
    ) THEN
    RAISE EXCEPTION 'dataops_ops_ro has database or schema CREATE';
  END IF;
  IF EXISTS (
    SELECT FROM pg_class AS c
    JOIN pg_namespace AS n ON n.oid = c.relnamespace
    WHERE n.nspname NOT IN ('information_schema', 'pg_catalog')
      AND n.nspname !~ '^pg_(temp|toast)'
      AND has_schema_privilege(reader, n.oid, 'USAGE')
      AND CASE
        WHEN c.relkind = 'S' THEN has_sequence_privilege(reader, c.oid, 'USAGE,SELECT,UPDATE')
        WHEN c.relkind IN ('r','p','v','m','f') THEN
          has_table_privilege(reader, c.oid, 'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
          OR has_any_column_privilege(reader, c.oid, 'INSERT,UPDATE,REFERENCES')
          OR (c.oid <> ALL (approved) AND has_any_column_privilege(reader, c.oid, 'SELECT'))
        ELSE false
      END
  ) THEN
    RAISE EXCEPTION 'dataops_ops_ro has unexpected relation privileges';
  END IF;
  IF EXISTS (
    SELECT FROM pg_proc AS p
    JOIN pg_namespace AS n ON n.oid = p.pronamespace
    WHERE n.nspname NOT IN ('information_schema', 'pg_catalog')
      AND n.nspname !~ '^pg_(temp|toast)'
      AND has_schema_privilege(reader, n.oid, 'USAGE')
      AND p.oid IS DISTINCT FROM allowed_routine
      AND has_function_privilege(reader, p.oid, 'EXECUTE')
  ) THEN
    RAISE EXCEPTION 'dataops_ops_ro can execute a non-system routine';
  END IF;
END
$verify$;
