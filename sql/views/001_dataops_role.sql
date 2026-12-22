-- PostgreSQL 15+ with psql. Run as a provisioning administrator on the source cluster.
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

COMMIT;

\ir 002_ops_views.sql

\if :dataops_password_login
  BEGIN;
  \password dataops_ops_ro
  ALTER ROLE :"dataops_role" LOGIN;
  COMMIT;
\endif
