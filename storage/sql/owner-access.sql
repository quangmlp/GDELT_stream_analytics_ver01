-- Run by the application schema owner through init-control, inside its transaction.
-- Fresh initialization and existing installations share this reconciliation path.
-- Only this table's known grants/policies are managed; payloads are never rewritten.
GRANT SELECT ON m04.owners TO m04_ingestion, m04_canonical, m04_worker, m04_readonly;
GRANT INSERT, UPDATE ON m04.owners TO m04_ingestion, m04_canonical;
REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON m04.owners FROM m04_worker, m04_readonly;
ALTER TABLE m04.owners ENABLE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS ingestion_owners ON m04.owners;
DROP POLICY IF EXISTS canonical_owners ON m04.owners;
DROP POLICY IF EXISTS owner_inspection ON m04.owners;
-- ALL covers SELECT and both sides of INSERT ... ON CONFLICT DO UPDATE.
CREATE POLICY ingestion_owners ON m04.owners FOR ALL TO m04_ingestion
    USING (id LIKE 'publication:%') WITH CHECK (id LIKE 'publication:%');
CREATE POLICY canonical_owners ON m04.owners FOR ALL TO m04_canonical
    USING (id = 'canonical') WITH CHECK (id = 'canonical');
CREATE POLICY owner_inspection ON m04.owners FOR SELECT TO m04_worker, m04_readonly
    USING (true);
