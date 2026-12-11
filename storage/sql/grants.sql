-- Run as admin after `python -m storage init-control` creates the application tables.
\connect control
GRANT USAGE ON SCHEMA m04 TO m04_worker, m04_readonly, m04_ingestion, m04_canonical;
GRANT SELECT ON ALL TABLES IN SCHEMA m04 TO m04_worker, m04_readonly, m04_ingestion, m04_canonical;
REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA m04 FROM m04_worker, m04_readonly;
GRANT INSERT, UPDATE ON m04.sources, m04.publications, m04.batches TO m04_ingestion;
GRANT INSERT, UPDATE ON m04.operations, m04.heads, m04.dirty TO m04_canonical;
GRANT UPDATE ON m04.sources TO m04_canonical;
-- init-control reconciles owners grants/RLS via owner-access.sql on every run.
\connect iceberg
GRANT SELECT ON ALL TABLES IN SCHEMA public TO m04_worker, m04_readonly;
