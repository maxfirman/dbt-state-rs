-- Overlapping writes (#271): whether another write to a relation, pending or
-- confirmed, may have come after a copy or its source build
-- (`Store::overlapping_write`, `Store::source_overwritten`). Those reads
-- span both statuses, which `executions_physical_target_key_idx` (confirmed
-- rows only) does not cover, so without this index each read scanned the
-- organization's history. The namespace is compared through NULLIF and
-- filtered after the lookup.
CREATE INDEX executions_writes_by_relation_idx
    ON executions (org_id, warehouse_family, physical_target_key, last_modified_epoch);
