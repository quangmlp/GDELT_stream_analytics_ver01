-- B′ slot ledger (data flow §3), shared by the M6 bootstrap and the incremental path. Additive only.
-- The incremental-only stream batch markers are in bprime-stream.sql (apply after this file).
-- Run as the application schema owner (m04_control), like phase2-prerequisites.sql. Existing tables are untouched.
-- Not applied to any cluster: applying it there needs owner approval (cluster operations §3).
CREATE TABLE IF NOT EXISTS m04.slot_ledger (
 ledger_id text NOT NULL,              -- the Kafka destination: topic prefix + publication epoch
 file_id text NOT NULL,                -- logical source identity of (dataset, feed, slot), as Source.file_id
 dataset text NOT NULL CHECK (dataset IN ('events','mentions','gkg')),
 feed text NOT NULL CHECK (feed IN ('main','translingual')),
 slot text NOT NULL CHECK (slot ~ '^[0-9]{14}$'),
 file_version_id text,                 -- NULL only while MISSING
 state text NOT NULL,
 acquisition jsonb,                    -- Bronze URI, SHA-256, size, registration evidence
 marker jsonb,                         -- publication id, counts, output digest, parser rejects, partition ranges
 consumed jsonb,                       -- stream, batch, landed rows, reject/quarantine counts
 history jsonb NOT NULL DEFAULT '[]'::jsonb,
 updated_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY (ledger_id, dataset, feed, slot),
 CHECK ((state = 'MISSING') = (file_version_id IS NULL)),
 CHECK (state NOT IN ('PUBLISHED','CONSUMED') OR marker IS NOT NULL),
 CHECK (state <> 'CONSUMED' OR consumed IS NOT NULL));
CREATE INDEX IF NOT EXISTS slot_ledger_state ON m04.slot_ledger (ledger_id, state);
-- Named so that re-running this file updates it. HISTORICAL_COMMITTED: committed by the M6 bootstrap (data flow §6.1).
ALTER TABLE m04.slot_ledger DROP CONSTRAINT IF EXISTS slot_ledger_state_check;
ALTER TABLE m04.slot_ledger ADD CONSTRAINT slot_ledger_state_check
 CHECK (state IN ('MISSING','ACQUIRED','PUBLISHED','CONSUMED','HISTORICAL_COMMITTED'));

-- Allowed transitions. Anything else raises, whichever role or code path attempts it.
--   insert: MISSING, ACQUIRED, or HISTORICAL_COMMITTED (bootstrap completion; terminal, never left)
--   MISSING -> ACQUIRED (late upstream arrival)
--   ACQUIRED -> PUBLISHED (marker written after the producer flush)
--   PUBLISHED -> CONSUMED (stream evidence)
--   a repeated write in the same state is accepted only if it changes nothing recorded.
-- Identity never changes; a file version, once bound, never changes (a revised upstream version is a conflict).
CREATE OR REPLACE FUNCTION m04.slot_ledger_transition() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP = 'INSERT' THEN
   IF NEW.state NOT IN ('MISSING','ACQUIRED','HISTORICAL_COMMITTED') THEN
     RAISE EXCEPTION 'Ledger rows start MISSING, ACQUIRED or HISTORICAL_COMMITTED';
   END IF;
   RETURN NEW;
 END IF;
 IF (NEW.ledger_id, NEW.file_id, NEW.dataset, NEW.feed, NEW.slot) IS DISTINCT FROM
    (OLD.ledger_id, OLD.file_id, OLD.dataset, OLD.feed, OLD.slot) THEN
   RAISE EXCEPTION 'Ledger identity is immutable';
 END IF;
 IF OLD.file_version_id IS NOT NULL AND NEW.file_version_id IS DISTINCT FROM OLD.file_version_id THEN
   RAISE EXCEPTION 'Ledger file version conflict for %: % vs %', OLD.file_id, OLD.file_version_id, NEW.file_version_id;
 END IF;
 IF NEW.state = OLD.state THEN
   IF (NEW.acquisition, NEW.marker, NEW.consumed) IS DISTINCT FROM (OLD.acquisition, OLD.marker, OLD.consumed) THEN
     RAISE EXCEPTION 'Repeated ledger transition differs from the recorded one (%, %)', OLD.file_id, OLD.state;
   END IF;
   RETURN NEW;
 END IF;
 IF NOT ((OLD.state, NEW.state) IN (('MISSING','ACQUIRED'), ('ACQUIRED','PUBLISHED'), ('PUBLISHED','CONSUMED'))) THEN
   RAISE EXCEPTION 'Invalid ledger transition % -> % for %', OLD.state, NEW.state, OLD.file_id;
 END IF;
 IF OLD.marker IS NOT NULL AND NEW.marker IS DISTINCT FROM OLD.marker THEN
   RAISE EXCEPTION 'Ledger marker is immutable once written';
 END IF;
 IF OLD.acquisition IS NOT NULL AND NEW.acquisition IS DISTINCT FROM OLD.acquisition THEN
   RAISE EXCEPTION 'Ledger acquisition evidence is immutable once written';
 END IF;
 NEW.updated_at := now();
 RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS slot_ledger_transition ON m04.slot_ledger;
CREATE TRIGGER slot_ledger_transition BEFORE INSERT OR UPDATE ON m04.slot_ledger
 FOR EACH ROW EXECUTE FUNCTION m04.slot_ledger_transition();
CREATE OR REPLACE FUNCTION m04.slot_ledger_no_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'Ledger rows are never deleted'; END $$;
DROP TRIGGER IF EXISTS slot_ledger_no_delete ON m04.slot_ledger;
CREATE TRIGGER slot_ledger_no_delete BEFORE DELETE ON m04.slot_ledger
 FOR EACH ROW EXECUTE FUNCTION m04.slot_ledger_no_delete();

GRANT SELECT ON m04.slot_ledger TO m04_ingestion, m04_canonical, m04_worker, m04_readonly;
GRANT INSERT, UPDATE ON m04.slot_ledger TO m04_ingestion;
GRANT INSERT, UPDATE ON m04.slot_ledger TO m04_canonical;   -- INSERT: bootstrap completion rows
