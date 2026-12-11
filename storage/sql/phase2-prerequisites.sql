-- Additive Phase 2 prerequisites only. Run as m04_control, not runtime identities.
-- Existing sources/batches/operations/heads/owners and catalog tables are untouched.
CREATE TABLE IF NOT EXISTS m04.selections (
 id text PRIMARY KEY, payload jsonb NOT NULL,
 updated_at timestamptz NOT NULL DEFAULT now(),
 CHECK (payload ?& ARRAY['id','state','bound','created_at'] AND payload->>'id'=id AND payload->>'state'='FROZEN' AND jsonb_typeof(payload->'bound')='object'));
CREATE TABLE IF NOT EXISTS m04.coverage (
 id text PRIMARY KEY, payload jsonb NOT NULL,
 updated_at timestamptz NOT NULL DEFAULT now(),
 selection_id text GENERATED ALWAYS AS (payload->>'selection_id') STORED REFERENCES m04.selections(id),
 CHECK (payload ?& ARRAY['id','selection_id','revision','acquisition'] AND selection_id IS NOT NULL AND payload->>'id'=id AND (payload->>'revision')::bigint>=0),
 CHECK (payload->>'acquisition' IN ('EXPECTED','MISSING','UNAVAILABLE','REJECTED','REGISTERED','EMPTY')));
CREATE INDEX IF NOT EXISTS coverage_selection ON m04.coverage(selection_id);
CREATE TABLE IF NOT EXISTS m04.repairs (
 id text PRIMARY KEY, payload jsonb NOT NULL,
 updated_at timestamptz NOT NULL DEFAULT now(),
 CHECK (payload ?& ARRAY['id','revision','state'] AND payload->>'id'=id AND (payload->>'revision')::bigint>=1),
 CHECK (payload->>'state' IN ('PENDING','RUNNING','COMPLETE')));
CREATE OR REPLACE FUNCTION m04.keep_selection_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.payload IS DISTINCT FROM OLD.payload THEN RAISE EXCEPTION 'Frozen selection cannot be changed'; END IF;
 RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS selection_immutable ON m04.selections;
CREATE TRIGGER selection_immutable BEFORE UPDATE ON m04.selections
 FOR EACH ROW EXECUTE FUNCTION m04.keep_selection_immutable();
CREATE OR REPLACE FUNCTION m04.advance_contract_revision() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.payload->'source' IS DISTINCT FROM OLD.payload->'source' OR
    NEW.payload->>'selection_id' IS DISTINCT FROM OLD.payload->>'selection_id' THEN
   RAISE EXCEPTION 'Expected slot identity cannot change';
 END IF;
 IF NEW.payload IS DISTINCT FROM OLD.payload AND
    (NEW.payload->>'revision')::bigint <> (OLD.payload->>'revision')::bigint+1 THEN
   RAISE EXCEPTION 'Contract revision must advance exactly once';
 END IF;
 RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS coverage_revision ON m04.coverage;
CREATE TRIGGER coverage_revision BEFORE UPDATE ON m04.coverage
 FOR EACH ROW EXECUTE FUNCTION m04.advance_contract_revision();
-- Repair revision counts invalidations; attempt/progress changes keep the same revision.
CREATE OR REPLACE FUNCTION m04.keep_repair_revision() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF (NEW.payload->>'revision')::bigint NOT IN ((OLD.payload->>'revision')::bigint,(OLD.payload->>'revision')::bigint+1) THEN
   RAISE EXCEPTION 'Repair revision cannot regress or skip';
 END IF;
 RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS repair_revision ON m04.repairs;
CREATE TRIGGER repair_revision BEFORE UPDATE ON m04.repairs
 FOR EACH ROW EXECUTE FUNCTION m04.keep_repair_revision();
GRANT SELECT ON m04.selections,m04.coverage,m04.repairs TO m04_ingestion,m04_canonical,m04_worker,m04_readonly;
GRANT INSERT,UPDATE ON m04.selections,m04.coverage TO m04_ingestion;
GRANT INSERT,UPDATE ON m04.repairs TO m04_ingestion,m04_canonical;
REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON m04.selections,m04.coverage,m04.repairs FROM m04_worker,m04_readonly;
