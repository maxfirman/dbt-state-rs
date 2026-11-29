-- Copies (#271): the order in which the server learned of each write, so a
-- copy's held build can be told from another write that may have supplied
-- the copy's rows instead. A client's epochs do not order overlapping
-- writes; the server's own order does.
--
-- `write_order` holds one counter per organization. Every grant (a pending
-- submit or registration), recorded outcome (RecordExecutions) and
-- confirmation takes the next value in the same statement that writes it.
-- The row lock serializes those statements, so the order is commit order
-- within the organization, and it is plain data a dump and restore keeps.
--
-- `granted_seq`: when the row was granted or recorded.
-- `confirmed_seq`: when it was confirmed (a recorded outcome: when it was
-- recorded).
-- `inserted_pending`: granted pending (true), or recorded already confirmed
-- (false). A recorded outcome can describe an older write, so its record
-- does not show when it wrote.
--
-- Read by `Store::source_overwritten` and `Store::overlapping_write` only.
-- A row without a value has no known order and is never ruled out by it.
CREATE TABLE write_order (
    org_id TEXT PRIMARY KEY,
    seq BIGINT NOT NULL
);
ALTER TABLE executions
    ADD COLUMN inserted_pending BOOLEAN,
    ADD COLUMN granted_seq BIGINT,
    ADD COLUMN confirmed_seq BIGINT;
