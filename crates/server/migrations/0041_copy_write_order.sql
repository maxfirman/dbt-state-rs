-- Copies (#271): what shows which writes to a copy's source came after it.
--
-- `inserted_pending`: whether the row was written by a submit or
-- registration the client confirms later (true), or as a confirmed outcome
-- by RecordExecutions (false). A write granted after a copy confirmed cannot
-- have supplied its rows; a recorded outcome can describe an older write
-- whenever it arrives, so only its epoch decides.
--
-- `confirmed_through_id`: on a copy, the greatest `executions.id` when it
-- confirmed. A row with a greater id was written after the copy confirmed.
--
-- `clone_source_pending_writes` (migration 0040) is now captured when a copy
-- is registered or granted, and extended when it confirms; an empty array
-- means none was pending. NULL, on a copy recorded before these migrations,
-- means it was never captured: every write to the source still pending then
-- counts against the copy (`Store::source_overwritten`).
--
-- NULL on every row written before this migration (no backfill).
ALTER TABLE executions ADD COLUMN inserted_pending BOOLEAN;
ALTER TABLE executions ADD COLUMN confirmed_through_id BIGINT;
