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
-- `order_epoch`: the epoch the relation's writes are ordered by: the
-- reported epoch, raised above the highest `order_epoch` of every write of
-- the relation confirmed (or recorded) before this one was granted. A write
-- the server knows came later orders above every one it followed, whatever
-- epoch it reports; writes that overlapped keep their reported order. Set
-- when the row is confirmed (a recorded outcome: its own epoch). Read by
-- the relation's physical order (`store::history::PHYSICAL_ORDER`).
--
-- A row without a value has no known order and is never ruled out by it.
CREATE TABLE write_order (
    org_id TEXT PRIMARY KEY,
    seq BIGINT NOT NULL
);
ALTER TABLE executions
    ADD COLUMN inserted_pending BOOLEAN,
    ADD COLUMN granted_seq BIGINT,
    ADD COLUMN confirmed_seq BIGINT,
    ADD COLUMN order_epoch BIGINT;

-- Rows written before this migration have no grant the server can order
-- by, so they are kept like recorded outcomes: ordered by their reported
-- epochs, recorded in the order they were confirmed.
UPDATE executions SET inserted_pending = false;
WITH ordered AS (
    SELECT id, row_number() OVER (PARTITION BY org_id ORDER BY confirmed_at, id) AS seq
    FROM executions WHERE status = 'confirmed'
)
UPDATE executions e
SET granted_seq = ordered.seq, confirmed_seq = ordered.seq, order_epoch = e.last_modified_epoch
FROM ordered WHERE e.id = ordered.id;
INSERT INTO write_order (org_id, seq)
SELECT org_id, max(confirmed_seq) FROM executions
WHERE confirmed_seq IS NOT NULL GROUP BY org_id;
