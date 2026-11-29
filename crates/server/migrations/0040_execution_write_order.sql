-- Copies (#271): the order in which writes to a relation became known to
-- the server, as transaction visibility, so a copy's held build can be told
-- from another write that may have supplied the copy's rows instead.
--
-- `inserted_pending`: the row was written by a submit or registration the
-- client confirms later (true), or as a confirmed outcome by
-- RecordExecutions (false). A recorded outcome can describe an older write
-- whenever it arrives, so only its epoch places it.
-- `inserted_xid`, `confirmed_xid`: the transactions that inserted and
-- confirmed the row (a recorded outcome: both its insert).
-- `grant_snapshot`: for a pending row, the snapshot its grant was decided
-- in. A write confirmed before it was visible there finished before this
-- row's client was told to write.
-- `confirm_snapshot`: the snapshot its confirmation was decided in. A write
-- inserted after it was not visible there: its client was told to write
-- after this copy's client had read its source.
--
-- Read by `Store::source_overwritten` only. Rows written before this
-- migration keep NULL: an insert or confirmation then was before every
-- snapshot recorded since, and a snapshot then is unknown. No backfill.
ALTER TABLE executions
    ADD COLUMN inserted_pending BOOLEAN,
    ADD COLUMN inserted_xid xid8,
    ADD COLUMN confirmed_xid xid8,
    ADD COLUMN grant_snapshot pg_snapshot,
    ADD COLUMN confirm_snapshot pg_snapshot;
-- Set after the column exists, so rows written before keep NULL.
ALTER TABLE executions ALTER COLUMN inserted_xid SET DEFAULT pg_current_xact_id();
