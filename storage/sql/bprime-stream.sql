-- B′ stream batch markers (data flow §7.2 step 3), used only by the incremental path. Additive only.
-- Requires bprime-ledger.sql. Run as the application schema owner (m04_control).
-- Not applied to any cluster: applying it there needs owner approval (cluster operations §3).
-- One row per (stream, Spark batchId): written in the same transaction as the CONSUMED transitions.
CREATE TABLE IF NOT EXISTS m04.stream_batches (
 stream_id text NOT NULL,
 batch_id bigint NOT NULL CHECK (batch_id >= 0),
 plan jsonb NOT NULL,                  -- query identity, batchId, start/end offsets
 result jsonb NOT NULL,                -- Silver operation, receipts, Q*, consumed versions
 created_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY (stream_id, batch_id));
CREATE OR REPLACE FUNCTION m04.stream_batches_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'Stream batch markers are immutable'; END $$;
DROP TRIGGER IF EXISTS stream_batches_immutable ON m04.stream_batches;
CREATE TRIGGER stream_batches_immutable BEFORE UPDATE OR DELETE ON m04.stream_batches
 FOR EACH ROW EXECUTE FUNCTION m04.stream_batches_immutable();

GRANT SELECT ON m04.stream_batches TO m04_ingestion, m04_canonical, m04_worker, m04_readonly;
GRANT INSERT ON m04.stream_batches TO m04_canonical;
