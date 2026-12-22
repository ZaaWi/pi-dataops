-- PostgreSQL 15+ with psql. Run as a provisioning administrator in the source database.
-- Default: provision a NOLOGIN role. Optionally pass -v dataops_password_login=on
-- in an interactive terminal for psql's password prompt. Supply the password only there.
\set ON_ERROR_STOP on
\set dataops_role dataops_ops_ro
\if :{?dataops_password_login}
\else
  \set dataops_password_login off
\endif

BEGIN;
SET LOCAL search_path = pg_catalog;
DO $bootstrap$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'dataops_ops_ro') THEN
    CREATE ROLE dataops_ops_ro;
  END IF;
  IF EXISTS (SELECT FROM pg_auth_members WHERE member = 'dataops_ops_ro'::regrole) THEN
    RAISE EXCEPTION 'dataops_ops_ro must have no role memberships';
  END IF;
END
$bootstrap$;

ALTER ROLE :"dataops_role" WITH NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT
  NOREPLICATION NOBYPASSRLS NOLOGIN PASSWORD NULL;
ALTER ROLE :"dataops_role" SET default_transaction_read_only = on;
ALTER ROLE :"dataops_role" SET search_path = pg_catalog;
ALTER ROLE :"dataops_role" SET timezone = 'UTC';

REVOKE ALL PRIVILEGES ON DATABASE :"DBNAME" FROM :"dataops_role";
REVOKE ALL PRIVILEGES ON SCHEMA pi_mix, home_keep, appdb, ai_control, litellm, public FROM :"dataops_role";
REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA pi_mix, home_keep, appdb, ai_control, litellm, public FROM :"dataops_role";
REVOKE ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA pi_mix, home_keep, appdb, ai_control, litellm, public FROM :"dataops_role";
REVOKE ALL PRIVILEGES ON ALL ROUTINES IN SCHEMA pi_mix, home_keep, appdb, ai_control, litellm, public FROM :"dataops_role";

\ir 002_ops_views.sql

REVOKE ALL PRIVILEGES ON TABLE
  pi_mix.v_ops_cudy_wan_hourly, pi_mix.v_ops_cudy_radio_metrics,
  appdb.v_ops_backup_runs, appdb.v_ops_audit_activity,
  home_keep.v_ops_cassetto_sync_runs, ai_control.v_ops_task_runs,
  litellm.v_ops_daily_spend FROM PUBLIC, :"dataops_role";

GRANT CONNECT ON DATABASE :"DBNAME" TO :"dataops_role";
GRANT USAGE ON SCHEMA pi_mix, home_keep, appdb, ai_control, litellm TO :"dataops_role";
GRANT SELECT ON TABLE
  pi_mix.v_ops_cudy_wan_hourly, pi_mix.v_ops_cudy_radio_metrics,
  appdb.v_ops_backup_runs, appdb.v_ops_audit_activity,
  home_keep.v_ops_cassetto_sync_runs, ai_control.v_ops_task_runs,
  litellm.v_ops_daily_spend TO :"dataops_role";

-- PostgreSQL grants through PUBLIC are additive. Fail closed on effective access
-- outside the view allowlist, including inherited PUBLIC column grants.
DO $verify$
DECLARE
  reader oid := 'dataops_ops_ro'::regrole;
  approved oid[] := ARRAY[
    'pi_mix.v_ops_cudy_wan_hourly'::regclass, 'pi_mix.v_ops_cudy_radio_metrics'::regclass,
    'appdb.v_ops_backup_runs'::regclass, 'appdb.v_ops_audit_activity'::regclass,
    'home_keep.v_ops_cassetto_sync_runs'::regclass, 'ai_control.v_ops_task_runs'::regclass,
    'litellm.v_ops_daily_spend'::regclass
  ];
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
      AND has_function_privilege(reader, p.oid, 'EXECUTE')
  ) THEN
    RAISE EXCEPTION 'dataops_ops_ro can execute a non-system routine';
  END IF;
END
$verify$;

\if :dataops_password_login
  \password dataops_ops_ro
  ALTER ROLE :"dataops_role" LOGIN;
\endif
COMMIT;
