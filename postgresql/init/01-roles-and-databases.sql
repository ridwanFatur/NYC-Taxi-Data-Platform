-- Roles and databases for the whole platform. Run by the postgres-setup
-- service with psql variables from postgresql/.env. Idempotent: safe to re-run.
--
-- One Postgres server hosts three logically separate databases to keep the
-- local footprint small:
--   taxi_dw   - the analytical warehouse (owned by the ETL role)
--   airflow   - Airflow metadata
--   superset  - Superset metadata
-- A read-only role (bi_reader) is used by Superset to query the warehouse.

\set ON_ERROR_STOP on

-- Roles: create if missing, otherwise just (re)set the password.
SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', r.name, r.pw)
  FROM (VALUES (:'dw_etl_user', :'dw_etl_password'),
               (:'dw_reader_user', :'dw_reader_password'),
               (:'airflow_db_user', :'airflow_db_password'),
               (:'superset_db_user', :'superset_db_password')) AS r(name, pw)
 WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = r.name)
\gexec

SELECT format('ALTER ROLE %I LOGIN PASSWORD %L', r.name, r.pw)
  FROM (VALUES (:'dw_etl_user', :'dw_etl_password'),
               (:'dw_reader_user', :'dw_reader_password'),
               (:'airflow_db_user', :'airflow_db_password'),
               (:'superset_db_user', :'superset_db_password')) AS r(name, pw)
\gexec

-- Databases: CREATE DATABASE has no IF NOT EXISTS, so generate it conditionally.
SELECT format('CREATE DATABASE %I OWNER %I', d.name, d.owner)
  FROM (VALUES (:'dw_db', :'dw_etl_user'),
               ('airflow', :'airflow_db_user'),
               ('superset', :'superset_db_user')) AS d(name, owner)
 WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = d.name)
\gexec

SELECT format('REVOKE ALL ON DATABASE %I FROM PUBLIC', :'dw_db')
\gexec
SELECT format('GRANT CONNECT ON DATABASE %I TO %I', :'dw_db', :'dw_reader_user')
\gexec
