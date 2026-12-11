-- User runs with psql as PostgreSQL administrator against a new disposable environment.
-- Set passwords interactively with \password after this file. No embedded credentials.
CREATE ROLE m04_control LOGIN;
CREATE ROLE m04_catalog LOGIN;
CREATE ROLE m04_ingestion LOGIN;
CREATE ROLE m04_canonical LOGIN;
CREATE ROLE m04_worker LOGIN;
CREATE ROLE m04_readonly LOGIN;
CREATE DATABASE control OWNER m04_control;
CREATE DATABASE iceberg OWNER m04_catalog;
\connect control
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
\connect iceberg
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
GRANT USAGE, CREATE ON SCHEMA public TO m04_catalog;
GRANT USAGE ON SCHEMA public TO m04_worker, m04_readonly;
ALTER DEFAULT PRIVILEGES FOR ROLE m04_catalog IN SCHEMA public
    GRANT SELECT ON TABLES TO m04_worker, m04_readonly;
