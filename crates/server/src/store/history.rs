//! Scoped State history reads. Physical reuse always selects current state before
//! eligibility; Snowflake data tests use their history key and other data tests
//! the logical UID scope, and provenance walks historical state at the child's
//! submission time. Keep these distinctions explicit.

use super::*;
use crate::query_cache::ModelExecutionType;
use crate::warehouse::Warehouse;
use sqlx::{FromRow, Postgres, QueryBuilder, Row};
use std::collections::HashMap;

/// Namespace range for diagnostic-only query evidence. `All` is used only
/// for an omitted namespace's rejection/Explain contract, never physical reuse.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum QueryDiagnosticNamespaces<'a> {
    All,
    Exact(Option<&'a str>),
}

/// A name for a refused optimization's explanation. This intentionally cannot
/// carry cached results, epochs, producers or execution IDs into a candidate.
pub(crate) struct QueryDiagnosticReference {
    pub source_name: String,
}

// The columns a write's logic identity is made of
// (`ExecutionRow::producer_identity`): one row per logic among them; a
// write without either hash is an identity of its own.
const LOGIC_COLUMNS: &str = "node_sql_hash, node_namespace_logic_hash, values_hash, \
    producer_revision, CASE WHEN node_sql_hash IS NULL AND node_namespace_logic_hash IS NULL \
    THEN id END";

// The order of a relation's confirmed writes, latest first, over
// `executions` rows (pending rows are filtered out first): by `order_epoch`
// (migration 0040, #271), the reported epoch raised above that of every
// write that had finished before this one was granted, so a write the
// server knows came later orders above every one it followed, whatever
// epoch it reports. Writes that overlapped, and recorded outcomes, which
// have no grant, keep the order of their reported epochs: physical
// completion order, independent of confirmation delivery order, also
// between writes raised to the same order epoch. Equal reported epochs go
// to the later confirmation. A confirmed row without an epoch is
// deliberately a permanent cold miss: neither a late confirmation nor
// historical Record delivery can prove that it replaced the unknown result.
const PHYSICAL_ORDER: &str = "order_epoch DESC NULLS FIRST, last_modified_epoch DESC NULLS FIRST, \
    confirmed_seq DESC NULLS LAST, confirmed_at DESC NULLS LAST, id DESC";

/// The physical warehouse family a dialect's history is scoped by; matches the
/// generated `executions.warehouse_family` column.
pub(crate) fn warehouse_family(dialect: &str) -> String {
    crate::warehouse::Warehouse::from_dialect(dialect).family_key(dialect)
}

/// A single target or all targets within the same physical warehouse scope.
/// Callers append eligibility conditions outside the limited/distinct selection.
/// This builds one query, preserving each caller's existing read/error ordering.
fn current_physical_state<'a>(
    org_id: &'a str,
    namespace: Option<&'a str>,
    dialect: &str,
    target: Option<&'a str>,
) -> QueryBuilder<'a, Postgres> {
    let mut query = QueryBuilder::new("WITH current_state AS (");
    query.push(if target.is_some() {
        "SELECT * FROM executions"
    } else {
        "SELECT DISTINCT ON (physical_target_key) * FROM executions"
    });
    query
        .push(" WHERE org_id = ")
        .push_bind(org_id)
        .push(" AND status = 'confirmed' AND warehouse_family = ")
        .push_bind(warehouse_family(dialect))
        .push(" AND NULLIF(table_namespace, '') IS NOT DISTINCT FROM ")
        .push_bind(crate::execution::non_blank_namespace(namespace));
    if let Some(target) = target {
        query
            .push(" AND physical_target_key = ")
            .push_bind(Warehouse::physical_scope_key(dialect, target));
    }
    query.push(" ORDER BY ");
    if target.is_none() {
        query.push("physical_target_key, ");
    }
    query.push(PHYSICAL_ORDER);
    if target.is_some() {
        query.push(" LIMIT 1");
    }
    query.push(") ");
    query
}

impl Store {
    /// The CURRENT physical state of a target: its latest confirmed execution
    /// within the org, warehouse family and connection namespace, whatever its
    /// provenance, execution type or dialect options. `None` means the target
    /// has no confirmed build in this scope.
    ///
    /// PHYSICAL-STATE INVARIANT: an older execution cannot describe a target
    /// overwritten later, so identity, provenance and eligibility are checked on
    /// THIS row only (see `reuse_candidate`), never by filtering before the
    /// latest-row selection (review issue #1 P0#2).
    pub async fn current_target_state(
        &self,
        org_id: &str,
        target_table: &str,
        table_namespace: Option<&str>,
        dialect: &str,
    ) -> sqlx::Result<Option<ExecutionRow>> {
        let mut query =
            current_physical_state(org_id, table_namespace, dialect, Some(target_table));
        query
            .push("SELECT ")
            .push(ExecutionRow::COLUMNS)
            .push(" FROM current_state");
        query
            .build_query_as::<ExecutionRow>()
            .fetch_optional(&self.pool)
            .await
    }

    /// The writes of `target_table`'s relation in State history a
    /// historical read at `epoch` may have seen (#271), from one snapshot:
    /// every confirmed one at exactly that epoch, one of each logic among
    /// those confirmed at a later epoch no later than `until` (when known),
    /// and every one no epoch places (pending, or confirmed without one).
    pub(crate) async fn writes_read_at(
        &self,
        org_id: &str,
        target_table: &str,
        table_namespace: Option<&str>,
        dialect: &str,
        epoch: i64,
        until: Option<i64>,
    ) -> sqlx::Result<WritesReadAt> {
        let rows = sqlx::query(&format!(
            r#"
            WITH relation AS (
                SELECT * FROM executions
                WHERE org_id = $1 AND warehouse_family = $2
                  AND NULLIF(table_namespace, '') IS NOT DISTINCT FROM $3
                  AND physical_target_key = $4
            )
            SELECT 'at' AS kind, {columns} FROM relation
            WHERE status = 'confirmed' AND last_modified_epoch = $5
            UNION ALL
            SELECT 'later' AS kind, {columns} FROM (
                SELECT DISTINCT ON ({logic}) * FROM relation
                WHERE status = 'confirmed' AND last_modified_epoch > $5
                  AND ($6::bigint IS NULL OR last_modified_epoch <= $6)
                ORDER BY {logic}, id
            ) later
            UNION ALL
            SELECT 'unplaced' AS kind, {columns} FROM relation
            WHERE last_modified_epoch IS NULL
            "#,
            columns = ExecutionRow::COLUMNS,
            logic = LOGIC_COLUMNS,
        ))
        .bind(org_id)
        .bind(warehouse_family(dialect))
        .bind(crate::execution::non_blank_namespace(table_namespace))
        .bind(Warehouse::physical_scope_key(dialect, target_table))
        .bind(epoch)
        .bind(until)
        .fetch_all(&self.pool)
        .await?;
        let mut writes = WritesReadAt::default();
        for row in rows {
            let kind: String = row.try_get("kind")?;
            let write = ExecutionRow::from_row(&row)?;
            match kind.as_str() {
                "at" => writes.at.push(write),
                "later" => writes.later.push(write),
                _ => writes.unplaced.push(write),
            }
        }
        Ok(writes)
    }

    /// The logic of each write of `input`'s relation other than the one
    /// whose rows it was read as (`held`), that may have supplied a read of
    /// it at `input`'s epoch (#271), from one snapshot: one granted before
    /// the read (by `input.read_seq`; any, when unknown) or recorded at an
    /// epoch no later than `finished`, the reading run's completion (any,
    /// when unknown), and confirmed with an order epoch after the read's. A
    /// write granted after the read did not supply it; one completed after
    /// the run did not either. A pending build is not waited for, as for a
    /// reused relation: once confirmed it counts.
    pub(crate) async fn other_suppliers(
        &self,
        org_id: &str,
        dialect: &str,
        table_namespace: Option<&str>,
        input: &InputTable,
        held: i64,
        finished: Option<i64>,
    ) -> sqlx::Result<Vec<String>> {
        let Some(epoch) = input.last_modified_epoch else {
            return Ok(Vec::new());
        };
        let rows = sqlx::query(&format!(
            r#"
            SELECT DISTINCT ON ({logic}) {columns} FROM executions
            WHERE org_id = $1 AND warehouse_family = $2
              AND NULLIF(table_namespace, '') IS NOT DISTINCT FROM $3
              AND physical_target_key = $4
              AND id <> $5 AND clone_source_execution_id IS DISTINCT FROM $5
              AND status = 'confirmed' AND (order_epoch IS NULL OR order_epoch > $6)
              AND ((inserted_pending AND ($7::bigint IS NULL OR granted_seq <= $7))
                   OR (inserted_pending IS NOT TRUE
                       AND ($8::bigint IS NULL OR last_modified_epoch <= $8)))
            ORDER BY {logic}, id
            "#,
            columns = ExecutionRow::COLUMNS,
            logic = LOGIC_COLUMNS,
        ))
        .bind(org_id)
        .bind(warehouse_family(dialect))
        .bind(crate::execution::non_blank_namespace(table_namespace))
        .bind(Warehouse::physical_scope_key(dialect, &input.name))
        .bind(held)
        .bind(epoch)
        .bind(input.read_seq)
        .bind(finished)
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|row| Ok(ExecutionRow::from_row(row)?.producer_identity()))
            .collect()
    }

    /// Every confirmed build of a target in its physical scope, newest first
    /// (the first row is [`Store::current_target_state`]). Older rows never
    /// describe the target's current contents; they are read only to report
    /// which earlier build would have qualified (rejection codes), and to find
    /// the build of the workload's own execution type that an execution type
    /// change is judged against (never reused).
    pub async fn target_history(
        &self,
        org_id: &str,
        target_table: &str,
        table_namespace: Option<&str>,
        dialect: &str,
    ) -> sqlx::Result<Vec<ExecutionRow>> {
        let mut query = QueryBuilder::new("SELECT ");
        query
            .push(ExecutionRow::COLUMNS)
            .push(" FROM executions WHERE org_id = ")
            .push_bind(org_id)
            .push(" AND status = 'confirmed' AND warehouse_family = ")
            .push_bind(warehouse_family(dialect))
            .push(" AND NULLIF(table_namespace, '') IS NOT DISTINCT FROM ")
            .push_bind(crate::execution::non_blank_namespace(table_namespace))
            .push(" AND physical_target_key = ")
            .push_bind(Warehouse::physical_scope_key(dialect, target_table))
            .push(" ORDER BY ")
            .push(PHYSICAL_ORDER)
            .push(" LIMIT 50");
        query
            .build_query_as::<ExecutionRow>()
            .fetch_all(&self.pool)
            .await
    }

    /// Diagnostic query evidence for one physical name across namespaces.
    /// Returns only a boolean: these rows must never become reuse/copy
    /// candidates, producer evidence, or freshness anchors.
    pub(crate) async fn has_target_query_diagnostic(
        &self,
        org_id: &str,
        target_table: &str,
        dialect: &str,
        matches: impl Fn(&ExecutionRow) -> bool,
    ) -> sqlx::Result<bool> {
        let mut query = QueryBuilder::new("SELECT ");
        query
            .push(ExecutionRow::COLUMNS)
            .push(" FROM executions WHERE org_id = ")
            .push_bind(org_id)
            .push(" AND status = 'confirmed' AND warehouse_family = ")
            .push_bind(warehouse_family(dialect))
            .push(" AND physical_target_key = ")
            .push_bind(Warehouse::physical_scope_key(dialect, target_table))
            .push(" ORDER BY confirmed_at DESC NULLS LAST, id DESC LIMIT 50");
        let rows = query
            .build_query_as::<ExecutionRow>()
            .fetch_all(&self.pool)
            .await?;
        Ok(rows
            .into_iter()
            .filter_map(|row| row.into_checked(false).ok())
            .any(|row| matches(&row)))
    }

    /// Current query evidence under another physical name, only for rejection
    /// diagnostics. Latest physical state is selected before the identity
    /// predicate. The return type contains a name, never an execution row.
    pub(crate) async fn other_target_query_diagnostic(
        &self,
        org_id: &str,
        target_table: &str,
        dialect: &str,
        namespaces: QueryDiagnosticNamespaces<'_>,
        matches: impl Fn(&ExecutionRow) -> bool,
    ) -> sqlx::Result<Option<QueryDiagnosticReference>> {
        let mut query = QueryBuilder::new("WITH diagnostic_current AS (SELECT DISTINCT ON (NULLIF(table_namespace, ''), physical_target_key) * FROM executions WHERE org_id = ");
        query
            .push_bind(org_id)
            .push(" AND status = 'confirmed' AND warehouse_family = ")
            .push_bind(warehouse_family(dialect));
        if let QueryDiagnosticNamespaces::Exact(namespace) = namespaces {
            query
                .push(" AND NULLIF(table_namespace, '') IS NOT DISTINCT FROM ")
                .push_bind(crate::execution::non_blank_namespace(namespace));
        }
        query
            .push(" ORDER BY NULLIF(table_namespace, ''), physical_target_key, ")
            .push(PHYSICAL_ORDER)
            .push(") SELECT ")
            .push(ExecutionRow::COLUMNS)
            .push(" FROM diagnostic_current WHERE physical_target_key <> ")
            .push_bind(Warehouse::physical_scope_key(dialect, target_table))
            .push(" ORDER BY confirmed_at DESC NULLS LAST, id DESC LIMIT 50");
        let rows = query
            .build_query_as::<ExecutionRow>()
            .fetch_all(&self.pool)
            .await?;
        Ok(rows
            .into_iter()
            .filter_map(|row| row.into_checked(false).ok())
            .find(|row| matches(row))
            .map(|row| QueryDiagnosticReference {
                source_name: row.raw_target_table.unwrap_or(row.target_table),
            }))
    }

    /// Historical same-scope query evidence for an absent FULL target's
    /// refusal codes only. It never supplies a physical candidate, source,
    /// producer or freshness/Explain anchor.
    pub(crate) async fn has_other_target_history_diagnostic(
        &self,
        org_id: &str,
        target_table: &str,
        dialect: &str,
        table_namespace: Option<&str>,
        matches: impl Fn(&ExecutionRow) -> bool,
    ) -> sqlx::Result<bool> {
        let mut query = QueryBuilder::new("SELECT ");
        query.push(ExecutionRow::COLUMNS)
            .push(" FROM executions WHERE org_id = ").push_bind(org_id)
            .push(" AND status = 'confirmed' AND warehouse_family = ").push_bind(warehouse_family(dialect))
            .push(" AND NULLIF(table_namespace, '') IS NOT DISTINCT FROM ")
            .push_bind(crate::execution::non_blank_namespace(table_namespace))
            .push(" AND physical_target_key <> ")
            .push_bind(Warehouse::physical_scope_key(dialect, target_table))
            .push(" AND last_modified_epoch IS NOT NULL ORDER BY confirmed_at DESC NULLS LAST, id DESC LIMIT 50");
        let rows = query
            .build_query_as::<ExecutionRow>()
            .fetch_all(&self.pool)
            .await?;
        Ok(rows
            .into_iter()
            .filter_map(|row| row.into_checked(false).ok())
            .any(|row| matches(&row)))
    }

    /// Last definition in the absent namespace, solely for the explanation of
    /// a fresh named scope. Never return its execution as physical evidence.
    pub(crate) async fn absent_scope_query_definition_changed(
        &self,
        org_id: &str,
        target_table: &str,
        dialect: &str,
        execution_type: i32,
        current_hash: Option<&str>,
    ) -> sqlx::Result<bool> {
        let mut query = current_physical_state(org_id, None, dialect, Some(target_table));
        query
            .push("SELECT ")
            .push(ExecutionRow::COLUMNS)
            .push(" FROM current_state");
        let row = query
            .build_query_as::<ExecutionRow>()
            .fetch_optional(&self.pool)
            .await?;
        Ok(row
            .filter(|row| row.execution_type == execution_type)
            .is_some_and(|row| {
                row.node_sql_hash
                    .as_deref()
                    .zip(current_hash)
                    .is_some_and(|(prior, current)| prior != current)
            }))
    }

    /// The CURRENT physical state of each named target (see
    /// [`Store::current_target_state`]), keyed by target. Targets with no
    /// confirmed build in this scope are absent. Used to resolve which build
    /// produced each input a submit reads (ADR 0007).
    pub async fn current_target_states(
        &self,
        org_id: &str,
        targets: &[String],
        table_namespace: Option<&str>,
        dialect: &str,
    ) -> sqlx::Result<HashMap<String, ExecutionRow>> {
        if targets.is_empty() {
            return Ok(HashMap::new());
        }
        let requested: HashMap<_, _> = targets
            .iter()
            .map(|name| (Warehouse::physical_scope_key(dialect, name), name.clone()))
            .collect();
        let keys: Vec<_> = targets
            .iter()
            .map(|name| Warehouse::physical_scope_key(dialect, name))
            .collect();
        let mut query = QueryBuilder::new("SELECT DISTINCT ON (physical_target_key) ");
        query
            .push(ExecutionRow::COLUMNS)
            .push(" FROM executions WHERE org_id = ")
            .push_bind(org_id)
            .push(" AND status = 'confirmed' AND warehouse_family = ")
            .push_bind(warehouse_family(dialect))
            .push(" AND NULLIF(table_namespace, '') IS NOT DISTINCT FROM ")
            .push_bind(crate::execution::non_blank_namespace(table_namespace))
            .push(" AND physical_target_key = ANY(")
            .push_bind(keys)
            .push(") ORDER BY physical_target_key, ")
            .push(PHYSICAL_ORDER);
        let rows = query
            .build_query_as::<ExecutionRow>()
            .fetch_all(&self.pool)
            .await?;
        Ok(rows
            .into_iter()
            .map(|r| {
                let key = Warehouse::physical_scope_key(dialect, &r.target_table);
                (
                    requested
                        .get(&key)
                        .cloned()
                        .unwrap_or_else(|| r.target_table.clone()),
                    r,
                )
            })
            .collect())
    }

    /// Data tests have no physical target. Their latest confirmed outcome is
    /// scoped by node UID, project, namespace and warehouse family; identity is
    /// compared on that row rather than resurrecting older history.
    pub async fn latest_data_test(
        &self,
        org_id: &str,
        node_unique_id: &str,
        project_id: Option<&str>,
        table_namespace: Option<&str>,
        dialect: &str,
    ) -> sqlx::Result<Option<ExecutionRow>> {
        sqlx::query_as::<_, ExecutionRow>(&format!(
            r#"
            SELECT {} FROM executions
            WHERE org_id = $1 AND node_unique_id = $2 AND execution_type = $6
              AND project_id IS NOT DISTINCT FROM $3
              AND NULLIF(table_namespace, '') IS NOT DISTINCT FROM $4
              AND warehouse_family = $5
              AND status = 'confirmed'
            ORDER BY confirmed_at DESC NULLS LAST, id DESC LIMIT 1
            "#,
            ExecutionRow::COLUMNS
        ))
        .bind(org_id)
        .bind(node_unique_id)
        .bind(project_id)
        .bind(crate::execution::non_blank_namespace(table_namespace))
        .bind(warehouse_family(dialect))
        .bind(ModelExecutionType::DbtDataTest as i32)
        .fetch_optional(&self.pool)
        .await
    }

    /// The latest confirmed run under a Snowflake data test's history key
    /// (#200, ADR 0007 "Data-test history key"), whatever its unique id,
    /// project or Target, within the organization, warehouse family and
    /// connection namespace. Only this run in the key is ever reused: an
    /// older run in the key is never resurrected. Runs recorded before the
    /// key have none and are never returned.
    pub async fn latest_data_test_by_key(
        &self,
        org_id: &str,
        data_test_key: &str,
        table_namespace: Option<&str>,
        dialect: &str,
    ) -> sqlx::Result<Option<ExecutionRow>> {
        sqlx::query_as::<_, ExecutionRow>(&format!(
            r#"
            SELECT {} FROM executions
            WHERE org_id = $1 AND data_test_key = $2 AND execution_type = $5
              AND NULLIF(table_namespace, '') IS NOT DISTINCT FROM $3
              AND warehouse_family = $4
              AND status = 'confirmed'
            ORDER BY confirmed_at DESC NULLS LAST, id DESC LIMIT 1
            "#,
            ExecutionRow::COLUMNS
        ))
        .bind(org_id)
        .bind(data_test_key)
        .bind(crate::execution::non_blank_namespace(table_namespace))
        .bind(warehouse_family(dialect))
        .bind(ModelExecutionType::DbtDataTest as i32)
        .fetch_optional(&self.pool)
        .await
    }

    /// One execution of the organization, by id; `None` when it belongs to
    /// no row of this organization.
    pub(crate) async fn execution_by_id(
        &self,
        org_id: &str,
        id: i64,
    ) -> sqlx::Result<Option<ExecutionRow>> {
        sqlx::query_as::<_, ExecutionRow>(&format!(
            "SELECT {} FROM executions WHERE org_id = $1 AND id = $2",
            ExecutionRow::COLUMNS
        ))
        .bind(org_id)
        .bind(id)
        .fetch_optional(&self.pool)
        .await
    }

    /// The ordinary build whose result `row` holds: `row` itself when it is a
    /// build, else, for a copy this server recorded (a Result copy on submit or a
    /// RegisterClone), the build it was copied from, through any copies between
    /// (`clone_source_execution_id`, each a confirmed row of the organization).
    /// A copy holds exactly its source's result, so what that build recorded at
    /// build time is what the copy was computed from (#264). `None` when the
    /// chain is broken or longer than 16 copies, or another write to a
    /// source may have come between its build and the copy
    /// ([`Store::source_overwritten`], #271).
    pub(crate) async fn held_build(
        &self,
        org_id: &str,
        row: ExecutionRow,
    ) -> sqlx::Result<Option<ExecutionRow>> {
        const HELD_BUILD_HOPS: usize = 16;
        let mut row = row;
        for _ in 0..=HELD_BUILD_HOPS {
            if row.clone_source_table.is_none() {
                return Ok(Some(row));
            }
            let Some(source_id) = row.clone_source_execution_id else {
                return Ok(None);
            };
            match self.execution_by_id(org_id, source_id).await? {
                Some(source)
                    if source.status == "confirmed"
                        && !self.source_overwritten(org_id, &row, &source).await? =>
                {
                    row = source
                }
                _ => return Ok(None),
            }
        }
        Ok(None)
    }

    /// Current seed loads with a seed's reuse identity under other names
    /// (#91): the latest confirmed row of each other target in the physical
    /// scope, kept only when it is a seed with these values and this seed
    /// logic hash. As for [`Store::find_copy_candidates`], a load since
    /// superseded in its own target is never returned.
    pub async fn find_seed_copy_candidates(
        &self,
        org_id: &str,
        q: &SeedCopyCandidateQuery<'_>,
    ) -> sqlx::Result<Vec<CopyCandidate>> {
        let mut query = current_physical_state(org_id, Some(q.table_namespace), q.dialect, None);
        query
            .push("SELECT id, target_table, execution_type, table_type, last_modified_epoch, execution_runtime_ms, node_namespace_logic_hash, input_tables FROM current_state WHERE last_modified_epoch IS NOT NULL AND physical_target_key <> '' AND execution_type = ")
            .push_bind(ModelExecutionType::Values as i32)
            .push(" AND node_sql_hash = ")
            .push_bind(q.seed_logic_hash)
            .push(" AND values_hash = ")
            .push_bind(q.values_hash)
            .push(" AND physical_target_key <> ")
            .push_bind(Warehouse::physical_scope_key(q.dialect,q.exclude_target))
            .push(" ORDER BY last_modified_epoch DESC NULLS LAST, target_table LIMIT ")
            .push_bind(q.limit)
            .push(" OFFSET ")
            .push_bind(q.offset);
        query
            .build_query_as::<CopyCandidate>()
            .fetch_all(&self.pool)
            .await
    }

    /// Find confirmed "equivalent models under another name" to clone FROM, in
    /// preference order (newest build first), with any of the query's logic
    /// identities. Which logic identity admits which candidate is for the
    /// caller (`result_copy::EquivalentLookup::admits`).
    ///
    /// VERIFIED LIVE: a SQL submit for a target that does not yet exist, when an
    /// equivalent model (same `table_namespace` + schema-abstracted logic) was
    /// already built under a DIFFERENT physical target, is answered with
    /// `ready_to_clone` cloning that equivalent into the submit target
    /// ("an equivalent model exists under another name so we cloned that one").
    /// Returns each source's physical name, warehouse table type and build epoch
    /// so the service can emit the clone DDL + `clone_required_last_modified_epoch`.
    /// Which candidates qualify beyond that is for the warehouse rules.
    pub async fn find_copy_candidates(
        &self,
        org_id: &str,
        q: &CopyCandidateQuery<'_>,
    ) -> sqlx::Result<Vec<CopyCandidate>> {
        // PHYSICAL-STATE INVARIANT: a candidate source may only be cloned if its
        // CURRENT physical contents match the requested logic. We reduce to the
        // latest confirmed row PER target in this physical warehouse scope
        // (DISTINCT ON), then filter the current states by logic and (when asked)
        // execution type. Another connection's same-named target is a different object.
        let mut query = current_physical_state(org_id, Some(q.table_namespace), q.dialect, None);
        query.push("SELECT id, target_table, execution_type, table_type, last_modified_epoch, execution_runtime_ms, node_namespace_logic_hash, input_tables FROM current_state WHERE last_modified_epoch IS NOT NULL AND physical_target_key <> '' AND node_namespace_logic_hash = ANY(")
            .push_bind(
                q.node_namespace_logic_hashes
                    .iter()
                    .map(|h| h.to_string())
                    .collect::<Vec<String>>(),
            )
            .push(")");
        if let Some(execution_type) = q.execution_type {
            query
                .push(" AND execution_type = ")
                .push_bind(execution_type);
        }
        query
            .push(" AND physical_target_key <> ")
            .push_bind(Warehouse::physical_scope_key(q.dialect, q.exclude_target))
            .push(" ORDER BY last_modified_epoch DESC NULLS LAST, target_table LIMIT ")
            .push_bind(q.limit);
        query
            .build_query_as::<CopyCandidate>()
            .fetch_all(&self.pool)
            .await
    }

    /// The copy-chain depth behind `target`: how many copy ancestors its
    /// current state has (0: a build). `None` when history is missing or the
    /// chain has more than `max_ancestors` ancestors.
    ///
    /// Follows immutable provenance at each copy's submission time. Later
    /// rebuilds of an ancestor cannot shorten an already completed copy chain.
    pub async fn copy_chain_depth(
        &self,
        org_id: &str,
        namespace: &str,
        dialect: &str,
        target: &str,
        max_ancestors: usize,
    ) -> sqlx::Result<Option<usize>> {
        let family = warehouse_family(dialect);
        let mut name = target.to_owned();
        let mut cutoff: Option<chrono::DateTime<chrono::Utc>> = None;
        let mut child_id: Option<i64> = None;
        for depth in 0..=max_ancestors {
            // The head is current physical state. Ancestors remain immutable
            // snapshots bounded by their child's submission, not current rows.
            let order = if depth == 0 {
                PHYSICAL_ORDER
            } else {
                "confirmed_at DESC NULLS LAST, id DESC"
            };
            let row: Option<(i64, Option<String>, chrono::DateTime<chrono::Utc>)> = sqlx::query_as(
                &format!("SELECT id, clone_source_table, created_at FROM executions WHERE org_id=$1 AND NULLIF(table_namespace, '') IS NOT DISTINCT FROM $2 AND warehouse_family=$6 AND physical_target_key=$3 AND status='confirmed' AND ($4::timestamptz IS NULL OR confirmed_at <= $4) AND ($5::bigint IS NULL OR id < $5) ORDER BY {order} LIMIT 1")
            ).bind(org_id).bind(crate::execution::non_blank_namespace(Some(namespace))).bind(Warehouse::physical_scope_key(dialect,&name)).bind(cutoff).bind(child_id).bind(&family).fetch_optional(&self.pool).await?;
            let Some((id, source, created_at)) = row else {
                return Ok(None);
            };
            match source {
                None => return Ok(Some(depth)),
                Some(source) => {
                    name = source;
                    cutoff = Some(created_at);
                    child_id = Some(id);
                }
            }
        }
        Ok(None)
    }

    /// A client-requested copy's source must be current: select physical
    /// history first, so a later incompatible write hides an older eligible
    /// source. `None`: no eligible source. `Some(logic)`: eligible, with the
    /// source's (optional) logic identity.
    pub async fn find_current_copy_source(
        &self,
        org_id: &str,
        q: &CopySourceQuery<'_>,
    ) -> sqlx::Result<Option<CopySource>> {
        let mut query =
            current_physical_state(org_id, Some(q.table_namespace), q.dialect, Some(q.source));
        query
            .push("SELECT node_namespace_logic_hash, id FROM current_state WHERE execution_type = ")
            .push_bind(q.execution_type)
            .push(" AND last_modified_epoch = ")
            .push_bind(q.last_modified_epoch)
            .push(" AND table_type = ")
            .push_bind(q.table_type)
            .push(" AND clone_source_table IS NULL AND node_hash = ")
            .push_bind(q.node_hash);
        let row = query
            .build_query_as::<(Option<String>, i64)>()
            .fetch_optional(&self.pool)
            .await?;
        Ok(row.map(|(logic, execution_id)| CopySource {
            node_namespace_logic_hash: logic,
            execution_id,
        }))
    }

    /// Latest physical source, before qualification. Incompatible/unknown
    /// latest state must never expose an older eligible source.
    /// Any pending write is a barrier: submission IDs cannot establish which
    /// write will physically complete last.
    pub(crate) async fn current_direct_copy_source(
        &self,
        org_id: &str,
        source: &str,
        namespace: &str,
        dialect: &str,
    ) -> sqlx::Result<Option<ExecutionRow>> {
        self.current_delta_state_without_pending_writes(org_id, source, Some(namespace), dialect)
            .await
    }

    /// The latest confirmed Delta-compatible row at a source, provided no
    /// pending State write can account for the observed physical contents,
    /// nor another write that may have replaced its rows
    /// ([`Store::rows_unknown`], #271).
    /// Its recorded inputs and cached results are proven decodable: corrupt
    /// recorded evidence on it fails the lookup.
    pub(crate) async fn current_delta_state_without_pending_writes(
        &self,
        org_id: &str,
        source: &str,
        namespace: Option<&str>,
        dialect: &str,
    ) -> sqlx::Result<Option<ExecutionRow>> {
        let mut query = current_physical_state(org_id, namespace, dialect, Some(source));
        query
            .push("SELECT ")
            .push(ExecutionRow::COLUMNS)
            .push(" FROM current_state WHERE (table_type IS NULL OR upper(table_type) IN ('DELTA', 'DELTA TABLE')) AND NOT EXISTS (SELECT 1 FROM executions pending WHERE pending.org_id = current_state.org_id AND pending.warehouse_family = current_state.warehouse_family AND NULLIF(pending.table_namespace, '') IS NOT DISTINCT FROM NULLIF(current_state.table_namespace, '') AND pending.physical_target_key = current_state.physical_target_key AND pending.status = 'pending')");
        let Some(row) = query
            .build_query_as::<ExecutionRow>()
            .fetch_optional(&self.pool)
            .await?
        else {
            return Ok(None);
        };
        if self.rows_unknown(org_id, &row).await? {
            return Ok(None);
        }
        row.into_checked(true).map(Some)
    }

    /// The clone source's current confirmed build, by its physical target name
    /// within a namespace: what a client-requested copy of it inherits
    /// ([`CopySourceBuild`]). `None` when the source has no confirmed build in
    /// scope.
    pub async fn find_copy_source_build(
        &self,
        org_id: &str,
        source_table: &str,
        table_namespace: Option<&str>,
        dialect: &str,
    ) -> sqlx::Result<Option<CopySourceBuild>> {
        // Select the latest source row within the requested physical warehouse
        // scope. The namespace identifies the warehouse connection; a same-named
        // relation in another namespace cannot overwrite this source. A NULL
        // hash (for example template mode or empty SQL) inherits nothing.
        let mut query =
            current_physical_state(org_id, table_namespace, dialect, Some(source_table));
        query
            .push("SELECT ")
            .push(ExecutionRow::COLUMNS)
            .push(" FROM current_state");
        let row = query
            .build_query_as::<ExecutionRow>()
            .fetch_optional(&self.pool)
            .await?;
        // Corrupt recorded evidence on the source row fails the lookup.
        Ok(row
            .filter(|row| row.last_modified_epoch.is_some() && !row.target_table.is_empty())
            .map(|r| r.into_checked(true))
            .transpose()?
            .map(CopySourceBuild::of))
    }

    /// Whether a write W other than `row` to `row`'s Target relation, in its
    /// physical scope, may have come after `row`'s write, so the relation may
    /// hold W's rows instead (#271). W is ruled out only when the server's
    /// write order shows it confirmed before `row` was granted (W's client
    /// had finished writing before `row`'s was told to write), or, for a
    /// recorded outcome or a recorded `row`, which have no grant, when W
    /// confirmed at an epoch before `row`'s and was not granted after `row`
    /// finished. A client's epochs do not order
    /// overlapping writes: W granted after `row` finished can report an
    /// earlier epoch. Every pending W counts, except, for a copy on a
    /// Warehouse whose copy outlasts them, a pending build
    /// (`Warehouse::copy_outlasts_pending_builds`).
    pub(crate) async fn overlapping_write(
        &self,
        org_id: &str,
        row: &ExecutionRow,
    ) -> sqlx::Result<bool> {
        if row.last_modified_epoch.is_none() {
            return Ok(true);
        }
        sqlx::query_scalar(
            r#"
            SELECT EXISTS (
                SELECT 1
                FROM executions r
                JOIN executions w
                  ON w.org_id = r.org_id
                 AND w.warehouse_family = r.warehouse_family
                 AND NULLIF(w.table_namespace, '') IS NOT DISTINCT FROM NULLIF(r.table_namespace, '')
                 AND w.physical_target_key = r.physical_target_key
                 AND w.id <> r.id
                WHERE r.org_id = $1 AND r.id = $2
                  AND NOT ($3 AND w.status = 'pending' AND w.clone_source_table IS NULL)
                  AND NOT (
                    w.status = 'confirmed' AND (
                        -- Confirmed before `row` was granted.
                        (r.inserted_pending AND w.confirmed_seq < r.granted_seq)
                        -- No grant to order by: the epochs, unless W was
                        -- granted after `row` finished.
                        OR ((r.inserted_pending IS NOT TRUE OR w.inserted_pending IS NOT TRUE)
                            AND NOT (w.inserted_pending AND w.granted_seq > r.confirmed_seq)
                            AND w.last_modified_epoch < r.last_modified_epoch)))
            )
            "#,
        )
        .bind(org_id)
        .bind(row.id)
        .bind(
            row.clone_source_table.is_some()
                && Warehouse::from_dialect(&row.dialect).copy_outlasts_pending_builds(),
        )
        .fetch_one(&self.pool)
        .await
    }

    /// Whether `row`'s Target relation may hold rows other than `row`'s,
    /// although `row` is its current state (#271): the one overlap rule for
    /// a relation reused, read as an upstream, or offered as a copy source.
    /// For a copy, another write may have come after it
    /// ([`Store::overlapping_write`]). For a build, a copy into the
    /// relation is pending, whenever it was granted (no request id shows it
    /// was abandoned), or is confirmed in an order with `row` the server's
    /// write order does not establish (neither finished before the other was
    /// granted; a recorded `row` has no grant, so only a copy granted after
    /// it was recorded follows it). Builds are ordered by their epochs
    /// (`PHYSICAL_ORDER`): a pending build of a reused relation is not
    /// waited for (`pending_row_does_not_hide_the_latest_confirmed_build`),
    /// and a write that changes its rows changes its epoch. A copy can keep
    /// its source's metadata epoch. A data test has no Target relation:
    /// never.
    pub(crate) async fn rows_unknown(
        &self,
        org_id: &str,
        row: &ExecutionRow,
    ) -> sqlx::Result<bool> {
        if row.target_table.is_empty() {
            return Ok(false);
        }
        if row.clone_source_table.is_some() {
            return self.overlapping_write(org_id, row).await;
        }
        sqlx::query_scalar(
            r#"
            SELECT EXISTS (
                SELECT 1
                FROM executions r
                JOIN executions w
                  ON w.org_id = r.org_id
                 AND w.warehouse_family = r.warehouse_family
                 AND NULLIF(w.table_namespace, '') IS NOT DISTINCT FROM NULLIF(r.table_namespace, '')
                 AND w.physical_target_key = r.physical_target_key
                 AND w.id <> r.id
                WHERE r.org_id = $1 AND r.id = $2
                  AND w.clone_source_table IS NOT NULL
                  AND (w.status = 'pending' OR (
                      w.status = 'confirmed'
                      AND NOT (r.inserted_pending AND w.confirmed_seq < r.granted_seq)
                      AND NOT (w.inserted_pending AND r.confirmed_seq < w.granted_seq)))
            )
            "#,
        )
        .bind(org_id)
        .bind(row.id)
        .fetch_one(&self.pool)
        .await
    }

    /// The organization's latest write order value (#271), 0 before its
    /// first write.
    pub(crate) async fn write_seq(&self, org_id: &str) -> sqlx::Result<i64> {
        Ok(
            sqlx::query_scalar::<_, i64>("SELECT seq FROM write_order WHERE org_id = $1")
                .bind(org_id)
                .fetch_optional(&self.pool)
                .await?
                .unwrap_or(0),
        )
    }

    /// The writes to `target_table`'s relation still pending (#271):
    /// whether a copy is, and each build, with its grant and logic.
    pub(crate) async fn pending_writes_to(
        &self,
        org_id: &str,
        target_table: &str,
        table_namespace: Option<&str>,
        dialect: &str,
    ) -> sqlx::Result<PendingWrites> {
        let mut query = QueryBuilder::new("SELECT ");
        query
            .push(ExecutionRow::COLUMNS)
            .push(" FROM executions WHERE org_id = ")
            .push_bind(org_id)
            .push(" AND status = 'pending' AND warehouse_family = ")
            .push_bind(warehouse_family(dialect))
            .push(" AND NULLIF(table_namespace, '') IS NOT DISTINCT FROM ")
            .push_bind(crate::execution::non_blank_namespace(table_namespace))
            .push(" AND physical_target_key = ")
            .push_bind(Warehouse::physical_scope_key(dialect, target_table))
            .push(" ORDER BY id");
        let rows = query
            .build_query_as::<ExecutionRow>()
            .fetch_all(&self.pool)
            .await?;
        Ok(PendingWrites {
            copy: rows.iter().any(|row| row.clone_source_table.is_some()),
            builds: rows
                .iter()
                .filter(|row| row.clone_source_table.is_none())
                .filter_map(|row| {
                    Some(PendingBuild {
                        grant: row.granted_seq?,
                        producer: row.producer_identity(),
                    })
                })
                .collect(),
        })
    }

    /// Whether another write W to `source`'s Target relation may have come
    /// between `source`'s write and `copy`'s read of it, so the copy may hold
    /// W's rows instead (#271). The server's write order rules W out when it
    /// shows W did not overlap: W was granted after the copy confirmed
    /// (W's client was told to write after the copy's had read), or W
    /// confirmed before `source` was granted (W's client had finished
    /// writing). So does an epoch after the copy's, which shows W completed
    /// after it. An epoch before the build's does not: a client's epochs do
    /// not order overlapping writes. Every other W, pending or confirmed,
    /// counts, whichever confirmation arrived first.
    ///
    /// A recorded outcome (RecordExecutions) has no grant and can describe
    /// an older write whenever it arrives. It is ruled out when recorded
    /// before `source` was granted, or at an epoch outside the one from
    /// `source`'s through the copy's (in either order). A recorded `source`
    /// has no grant either: epochs rule W out, unless W was granted after
    /// `source` was recorded.
    ///
    /// A Warehouse whose client checks the source's evidence in the
    /// transaction that reads its rows (`Warehouse::copy_validates_source`:
    /// DuckDB) proves the copy read the build at the required epoch: none.
    pub(crate) async fn source_overwritten(
        &self,
        org_id: &str,
        copy: &ExecutionRow,
        source: &ExecutionRow,
    ) -> sqlx::Result<bool> {
        if Warehouse::from_dialect(&copy.dialect).copy_validates_source() {
            return Ok(false);
        }
        if source.last_modified_epoch.is_none() || copy.last_modified_epoch.is_none() {
            return Ok(true);
        }
        sqlx::query_scalar(
            r#"
            SELECT EXISTS (
                SELECT 1
                FROM executions a
                JOIN executions c ON c.org_id = a.org_id AND c.id = $3
                JOIN executions w
                  ON w.org_id = a.org_id
                 AND w.warehouse_family = a.warehouse_family
                 AND NULLIF(w.table_namespace, '') IS NOT DISTINCT FROM NULLIF(a.table_namespace, '')
                 AND w.physical_target_key = a.physical_target_key
                 AND w.id <> a.id
                WHERE a.org_id = $1 AND a.id = $2
                  AND NOT (
                    -- Granted after the copy confirmed.
                    (w.inserted_pending AND w.granted_seq > c.confirmed_seq)
                    -- Confirmed (or recorded) before the build was granted.
                    OR (a.inserted_pending AND w.status = 'confirmed'
                        AND w.confirmed_seq < a.granted_seq)
                    -- Completed after the copy: by its epoch, unless the
                    -- server knows it finished before the copy was granted.
                    OR (w.status = 'confirmed'
                        AND NOT (c.inserted_pending AND w.confirmed_seq < c.granted_seq)
                        AND w.last_modified_epoch > GREATEST(a.last_modified_epoch, c.last_modified_epoch))
                    -- A recorded outcome, or a recorded build: the epochs,
                    -- unless W was granted after the build finished.
                    OR ((w.inserted_pending IS NOT TRUE OR a.inserted_pending IS NOT TRUE)
                        AND NOT (w.inserted_pending AND w.granted_seq > a.confirmed_seq)
                        AND w.status = 'confirmed'
                        AND w.last_modified_epoch < LEAST(a.last_modified_epoch, c.last_modified_epoch))
                  )
            )
            "#,
        )
        .bind(org_id)
        .bind(source.id)
        .bind(copy.id)
        .fetch_one(&self.pool)
        .await
    }
}

/// The current build a DuckDB incremental copy is made from
/// ([`Store::find_current_copy_source`]).
#[derive(Debug, Clone, PartialEq)]
pub struct CopySource {
    /// Its schema-abstracted logic identity, inherited by the copy.
    pub node_namespace_logic_hash: Option<String>,
    /// The build itself (`executions.id`): the copy holds its result (#271).
    pub execution_id: i64,
}

/// What a client-requested copy (RegisterClone) inherits from its source's
/// current confirmed build (#93, VERIFIED LIVE 2026-11-11,
/// explain_post_copy_identity.jsonl).
#[derive(Debug, Clone, PartialEq)]
pub struct CopySourceBuild {
    /// Its schema-abstracted logic identity, which a later submit must have to
    /// adopt the copy.
    pub node_namespace_logic_hash: Option<String>,
    /// Its runtime: hosted reports the source build's runtime when it reuses
    /// the copy, although the copy's confirmation reports none.
    pub execution_runtime_ms: Option<i64>,
    /// The upstream relations it recorded, by physical name. `dbt state
    /// explain` gives a FRESH verdict only to an upstream the source recorded.
    pub input_names: Vec<String>,
    /// The build itself (`executions.id`) and its epoch: a data test reads
    /// the copy, while unchanged, as this build (#200).
    pub execution_id: i64,
    pub last_modified_epoch: Option<i64>,
}

impl CopySourceBuild {
    /// A source that is itself a client-requested copy passes on what it
    /// inherited.
    fn of(source: ExecutionRow) -> Self {
        let input_names = match &source.clone_source_inputs {
            Some(inherited) if source.node_sql_hash.is_none() => inherited.clone(),
            _ => source
                .input_tables
                .iter()
                .filter(|t| t.name != source.target_table)
                .map(|t| t.name.clone())
                .collect(),
        };
        Self {
            node_namespace_logic_hash: source.node_namespace_logic_hash,
            execution_runtime_ms: source.execution_runtime_ms,
            input_names,
            execution_id: source.id,
            last_modified_epoch: source.last_modified_epoch,
        }
    }
}
