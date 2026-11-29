-- A relation's writes (#271), across statuses, latest first by the epoch
-- they are ordered by (`order_epoch`, migration 0040): the relation's
-- current state reads the first, and the overlap reads
-- (`Store::overlapping_write`, `Store::source_overwritten`) every write of
-- one relation, which `executions_physical_target_key_idx` (confirmed rows
-- only) does not cover. The namespace is compared through NULLIF and
-- filtered after the lookup.
CREATE INDEX executions_writes_by_relation_idx
    ON executions (org_id, warehouse_family, physical_target_key, order_epoch DESC NULLS FIRST);
