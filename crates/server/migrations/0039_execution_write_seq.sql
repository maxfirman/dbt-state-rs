-- Client-requested copies (#271): when the server granted and confirmed
-- each write, in one server-wide order, so a copy's recorded build can be
-- trusted only while no other write to its relation may have come between
-- (`Store::write_between`).
--
-- `granted_seq`: taken when a pending row (a Submit grant or a
-- RegisterClone) is inserted. The client writes only after the grant
-- returns, so its write starts after this value was taken. NULL for a
-- recorded outcome (RecordExecutions), which has no grant: when it started
-- is unknown.
-- `confirmed_seq`: taken when the row is confirmed, or when a recorded
-- outcome is received. The client finished writing before it sent either,
-- so its write ended before this value was taken.
--
-- A sequence value is taken while the statement runs, between the request
-- arriving and the response leaving, whenever its transaction commits, so
-- comparing two values orders the requests that took them. Epochs are never
-- compared across writers here: a client's epochs do not order overlapping
-- writes.
--
-- Rows written before this migration have no grant value: when they
-- started is unknown, as for a recorded outcome. A row already confirmed
-- finished before every later grant, so it takes confirmed_seq 0, below
-- every value the sequence issues. A row still pending keeps neither and
-- takes its confirmed_seq when it confirms.
CREATE SEQUENCE execution_write_seq;
ALTER TABLE executions
    ADD COLUMN granted_seq BIGINT,
    ADD COLUMN confirmed_seq BIGINT;
UPDATE executions SET confirmed_seq = 0 WHERE status = 'confirmed';

-- Every write of one relation, across statuses (the physical-target index
-- covers confirmed rows only). The namespace is compared through NULLIF and
-- filtered after the lookup.
CREATE INDEX executions_writes_by_relation_idx
    ON executions (org_id, warehouse_family, physical_target_key);
