//! Execution evidence and publication shared by Submit, Record and result copies.
//! Workload analysis supplies identities and inputs; copy_lifecycle freezes copies.
//! `submit_decision` selects candidates and writes
//! Submit's pending rows (its selector writes are best effort), decision remains
//! pure, and the gRPC adapter owns wire responses. Record publishes its complete
//! batch and selector state in one transaction.
//!
//! [`ExecutionEvidence`] is the only way to build an [`ExecutionWrite`], the one
//! write type for pending (Submit, RegisterClone) and confirmed
//! (RecordExecutions) rows, so identity fields are set the same way for each.

use crate::analyzed_workload::Purpose;
use crate::query_cache as qc;
use crate::store::{producer_identity, HeldRows, InputTable, Producer, Store};
use crate::warehouse::Warehouse;
use dbt_state_auth::PrincipalId;
use std::collections::HashMap;

/// A blank `table_namespace` is read as absent when scoping State history
/// lookups.
pub(crate) fn non_blank_namespace(value: Option<&str>) -> Option<&str> {
    value.filter(|s| !s.is_empty())
}

/// Older clients publish identity only in labels.
fn node_unique_id(
    state: Option<&qc::DbtNodeState>,
    labels: &std::collections::HashMap<String, String>,
) -> Option<String> {
    state
        .map(|s| s.node_unique_id.as_str())
        .filter(|s| !s.is_empty())
        .or_else(|| {
            labels
                .get("dbt_node_unique_id")
                .map(String::as_str)
                .filter(|s| !s.is_empty())
        })
        .map(str::to_owned)
}

pub(crate) use crate::analyzed_workload::inputs::sql_inputs;

/// The identity and inputs of one execution, as submitted, recorded or
/// registered as a copy. Reuse candidate selection and Result copy planning
/// read it; [`ExecutionEvidence::pending`] and [`ExecutionEvidence::confirmed`]
/// turn it into the row to write. Execution and copy-lifecycle constructors
/// share this evidence type.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ExecutionEvidence {
    pub(crate) org_id: String,
    /// The Principal whose request writes the row (`executions.principal_id`);
    /// `None` in `none` mode. Not identity: reuse and copies never read it.
    pub(crate) principal: Option<PrincipalId>,
    pub(crate) project_id: Option<String>,
    /// Logical named scope for clients that omit project_id. Deferral reads
    /// only confirmed executions; this never participates in reuse identity.
    pub(crate) node_profile_name: Option<String>,
    pub(crate) node_project_name: Option<String>,
    pub(crate) node_target_name: Option<String>,
    pub(crate) target_table: String,
    /// Original SQL target spelling for persistence/deferral/DDL. Decision
    /// evidence uses the Warehouse's physical spelling independently.
    pub(crate) raw_target_table: Option<String>,
    pub(crate) execution_type: i32,
    pub(crate) node_hash: Option<String>,
    pub(crate) node_body_hash: Option<String>,
    pub(crate) node_sql_hash: Option<String>,
    /// Witness of the input producer transition on an ordinary FULL build (#213).
    pub(crate) producer_revision: Option<crate::store::ProducerRevision>,
    pub(crate) analyzed_copy_proof: Option<crate::analyzed_workload::query::CopyProof>,
    pub(crate) direct_copy_provenance: Option<crate::copy_lifecycle::DirectCopyProvenance>,
    pub(crate) submit_copy_provenance: Option<crate::copy_lifecycle::Provenance>,
    pub(crate) node_namespace_logic_hash: Option<String>,
    /// The physical binding identity (Snowflake, #264,
    /// [`crate::analyzed_workload::physical_binding`]).
    pub(crate) node_binding_hash: Option<String>,
    /// The unrendered-template logic hash, set only in `compare_unrendered_code`
    /// mode (NULL otherwise). Reuse matches when EITHER `node_sql_hash` (rendered)
    /// OR `node_template_hash` (template) equals the submit's.
    pub(crate) node_template_hash: Option<String>,
    pub(crate) node_configs_hash: Option<String>,
    pub(crate) node_macros_hash: Option<String>,
    pub(crate) node_contract_hash: Option<String>,
    pub(crate) node_unique_id: Option<String>,
    pub(crate) table_namespace: Option<String>,
    pub(crate) dialect: String,
    pub(crate) input_tables: Vec<InputTable>,
    /// Whether the workload's SQL reads a relation (from its analysis); not
    /// persisted. `None` for seeds and copies, or SQL that is not one query.
    pub(crate) sql_reads_relation: Option<bool>,
    /// Original wire inputs when the decision removes redundant current
    /// evidence. Persist these, so no recorded duplicate is reinterpreted.
    pub(crate) raw_input_tables: Option<Vec<InputTable>>,
    /// A pending Result copy's submit inputs, which its fallback build reads
    /// when the copy fails (#264): recorded at a `failed_to_clone`
    /// confirmation in place of the held build's inputs.
    pub(crate) fallback_input_tables: Option<Vec<InputTable>>,
    /// Submit instant for Explain display only; never freshness evidence.
    pub(crate) display_submitted_at_ms: Option<i64>,
    pub(crate) values_hash: Option<String>,
    /// Set only for copy-origin rows: the physical source this target is
    /// copied from. NULL for ordinary SQL/seed executions.
    pub(crate) clone_source_table: Option<String>,
    /// A client-requested copy's inherited source build runtime, written on
    /// its pending row ([`ExecutionEvidence::copy_registration`]).
    pub(crate) inherited_runtime_ms: Option<i64>,
    /// A client-requested copy's inherited source build upstream names.
    pub(crate) clone_source_inputs: Option<Vec<String>>,
    /// A Snowflake copy's source build (#200), written on its pending row.
    pub(crate) clone_source_execution_id: Option<i64>,
    /// A Snowflake data test's history key (#200,
    /// [`crate::analyzed_workload::identity::data_test_history_key`]); a
    /// submit's is recomputed once its inputs are read through copies
    /// ([`crate::data_test_history::read_through_copies`]).
    pub(crate) data_test_key: Option<String>,
    /// The genuine inputs that had no confirmed State in scope when their
    /// producers were resolved (`submit_decision::resolve_producers`): no
    /// recorded build or copy ever produced them, so they are sources, not
    /// External modifications of a dbt-built relation (#211). Not persisted.
    pub(crate) inputs_without_state: Vec<String>,
    sealed: (),
}

/// A row to write to `executions`: pending (Submit, RegisterClone) or
/// confirmed (RecordExecutions). Only [`ExecutionEvidence`] builds one.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ExecutionWrite {
    /// The row's `executions.id`, when allocated before the write
    /// ([`Store::allocate_execution_ids`]): a recorded batch's consumers
    /// name the batch's builds they read (#271). `None`: the next one.
    pub(crate) id: Option<i64>,
    pub(crate) evidence: ExecutionEvidence,
    pub(crate) request_id: String,
    pub(crate) execution_decision_id: String,
    pub(crate) status: WriteStatus,
    sealed: (),
}

/// Whether a written row awaits its ConfirmExecution or carries its outcome.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum WriteStatus {
    Pending,
    Confirmed(qc::ExecutionOutcome),
}

impl WriteStatus {
    /// The `executions.status` value.
    pub(crate) fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Confirmed(_) => "confirmed",
        }
    }

    pub(crate) fn outcome(&self) -> Option<&qc::ExecutionOutcome> {
        match self {
            Self::Pending => None,
            Self::Confirmed(outcome) => Some(outcome),
        }
    }
}

impl ExecutionEvidence {
    pub(crate) fn sql_submit(org_id: &str, req: &qc::SubmitEnrichedSqlRequest) -> Self {
        // Template mode retains rendered identity and additionally matches the template.
        let raw_target = req.target_table.clone();
        let raw_inputs = sql_inputs(&sql_execution(req));
        let raw_count = req.tables.len();
        let req = crate::warehouse::Warehouse::from_dialect(&req.dialect).resolve_submit(req);
        let mut evidence = Self::sql(
            org_id,
            &sql_execution(&req),
            Purpose::Submit {
                compare_unrendered_code: req.compare_unrendered_code,
            },
        );
        evidence.raw_target_table = raw_target;
        if raw_count != req.tables.len() {
            evidence.raw_input_tables = Some(raw_inputs);
        }
        evidence
    }

    pub(crate) fn sql_record(org_id: &str, req: &qc::SqlExecution) -> Self {
        // Record has no template comparison flag and computes the supplied SQL identity.
        let raw_target = req.target_table.clone();
        let req = crate::warehouse::Warehouse::from_dialect(&req.dialect).resolve_record(req);
        // #138 actual write-only Record retains declared body/config evidence
        // (`Purpose::Record`). A false Submit still does not publish a
        // template alternative.
        let mut evidence = Self::sql(org_id, &req, Purpose::Record);
        evidence.raw_target_table = raw_target;
        evidence
    }

    fn sql(org_id: &str, req: &qc::SqlExecution, purpose: Purpose) -> Self {
        let analysis = crate::analyzed_workload::analyze(req, purpose);
        Self {
            node_unique_id: node_unique_id(req.dbt_node_state.as_ref(), &req.labels),
            node_sql_hash: Some(analysis.rendered_hash),
            analyzed_copy_proof: analysis.copy_proof,
            direct_copy_provenance: analysis.direct_provenance,
            submit_copy_provenance: None,
            node_namespace_logic_hash: analysis.copy_hash,
            node_binding_hash: analysis.binding_hash,
            node_template_hash: analysis.template_hash,
            input_tables: analysis.inputs,
            sql_reads_relation: analysis.reads_relation,
            data_test_key: crate::analyzed_workload::identity::data_test_history_key(req, &[]),
            ..Self::node(
                org_id,
                req.target_table.clone().unwrap_or_default(),
                req.dialect.clone(),
                req.table_namespace.clone(),
                req.execution_type,
                req.dbt_node_state.as_ref(),
            )
        }
    }

    pub(crate) fn node(
        org_id: &str,
        target_table: String,
        dialect: String,
        table_namespace: Option<String>,
        execution_type: i32,
        state: Option<&qc::DbtNodeState>,
    ) -> Self {
        Self {
            org_id: org_id.to_owned(),
            principal: None,
            target_table,
            raw_target_table: None,
            dialect,
            table_namespace,
            execution_type,
            project_id: state.and_then(|s| s.project_id.clone()),
            node_profile_name: state.map(|s| s.profile_name.clone()),
            node_project_name: state.map(|s| s.project_name.clone()),
            node_target_name: state.map(|s| s.target_name.clone()),
            node_hash: state.map(|s| s.node_hash.clone()),
            node_body_hash: state.and_then(|s| s.node_body_hash.clone()),
            node_configs_hash: state.and_then(|s| s.node_configs_hash.clone()),
            node_macros_hash: state.and_then(|s| s.node_macros_hash.clone()),
            node_contract_hash: state.and_then(|s| s.node_contract_hash.clone()),
            node_unique_id: state.map(|s| s.node_unique_id.clone()),
            node_sql_hash: None,
            producer_revision: None,
            analyzed_copy_proof: None,
            direct_copy_provenance: None,
            submit_copy_provenance: None,
            node_namespace_logic_hash: None,
            node_binding_hash: None,
            node_template_hash: None,
            input_tables: Vec::new(),
            sql_reads_relation: None,
            raw_input_tables: None,
            fallback_input_tables: None,
            display_submitted_at_ms: None,
            values_hash: None,
            clone_source_table: None,
            inherited_runtime_ms: None,
            clone_source_inputs: None,
            clone_source_execution_id: None,
            data_test_key: None,
            inputs_without_state: Vec::new(),
            sealed: (),
        }
    }

    pub(crate) fn values_submit(org_id: &str, req: &qc::SubmitValuesRequest) -> Self {
        Self {
            // Submit supports older clients publishing UID only in labels.
            node_unique_id: node_unique_id(req.dbt_node_state.as_ref(), &req.labels),
            ..Self::values_record(
                org_id,
                &qc::ValuesExecution {
                    target_table: req.target_table.clone(),
                    dialect: req.dialect.clone(),
                    default_catalog: req.default_catalog.clone(),
                    semantic_extras: req.semantic_extras.clone(),
                    values_hash: req.values_hash.clone(),
                    dbt_node_state: req.dbt_node_state.clone(),
                    table_namespace: req.table_namespace.clone(),
                    ..Default::default()
                },
            )
        }
    }

    pub(crate) fn values_record(org_id: &str, req: &qc::ValuesExecution) -> Self {
        Self {
            node_sql_hash: Some(crate::analyzed_workload::identity::seed_logic_hash(
                &req.dialect,
                &req.default_catalog,
                &req.semantic_extras,
            )),
            values_hash: (!req.values_hash.is_empty()).then(|| req.values_hash.clone()),
            ..Self::node(
                org_id,
                req.target_table.clone(),
                req.dialect.clone(),
                req.table_namespace.clone(),
                qc::ModelExecutionType::Values as i32,
                req.dbt_node_state.as_ref(),
            )
        }
    }

    /// The pending row for a decision the client will confirm: keyed on the
    /// minted `request_id`, finalized by its ConfirmExecution.
    pub(crate) fn pending(&self, request_id: &str, execution_decision_id: &str) -> ExecutionWrite {
        ExecutionWrite {
            id: None,
            evidence: self.clone(),
            request_id: request_id.to_owned(),
            execution_decision_id: execution_decision_id.to_owned(),
            status: WriteStatus::Pending,
            sealed: (),
        }
    }

    /// A confirmed row carrying its recorded outcome (RecordExecutions). It has
    /// no Submit, so its ids are minted here.
    pub(crate) fn confirmed(self, outcome: qc::ExecutionOutcome) -> ExecutionWrite {
        ExecutionWrite {
            id: None,
            evidence: self,
            request_id: uuid::Uuid::now_v7().to_string(),
            execution_decision_id: uuid::Uuid::now_v7().to_string(),
            status: WriteStatus::Confirmed(outcome),
            sealed: (),
        }
    }
}

/// Build the `NodeStateUpsert` for a node's selector comparison state,
/// or `None` when the node_state lacks the scope keys (project_id/target_name/
/// node_unique_id) the selector needs. Pure — performs no I/O.
pub(crate) fn node_state_upsert(
    org_id: &str,
    node_state: Option<&qc::DbtNodeState>,
    target_table: Option<&str>,
) -> Option<crate::store::NodeStateUpsert> {
    let ns = node_state?;
    let (project_id, target_name) = (ns.project_id.clone()?, ns.target_name.clone());
    if project_id.is_empty() || target_name.is_empty() || ns.node_unique_id.is_empty() {
        return None;
    }
    Some(crate::store::NodeStateUpsert {
        org_id: org_id.to_string(),
        project_id,
        target_name,
        node_unique_id: ns.node_unique_id.clone(),
        node_body_hash: ns.node_body_hash.clone(),
        node_configs_hash: ns.node_configs_hash.clone(),
        node_persisted_descriptions_hash: ns.node_persisted_descriptions_hash.clone(),
        node_macros_hash: ns.node_macros_hash.clone(),
        node_contract_hash: ns.node_contract_hash.clone(),
        node_database_representation: ns.node_database_representation.clone(),
        // Retained selector snapshot metadata. Deferral independently reads
        // confirmed executions with their persisted logical scope.
        target_table: target_table.filter(|s| !s.is_empty()).map(str::to_owned),
    })
}

/// Why a RecordExecutions batch was not published. Nothing is written either
/// way.
#[derive(Debug)]
pub(crate) enum RecordError {
    /// A record has no `input` (the batch is invalid).
    MissingInput {
        index: usize,
    },
    /// SQL explicitly named an empty relation rather than omitting it.
    InvalidTarget,
    /// Physical target and completion epoch presence disagree.
    InvalidOutcome,
    Store(sqlx::Error),
}

/// Publish a RecordExecutions batch: every record's confirmed row and its
/// selector snapshot, in one transaction, each row naming `principal`.
/// Returns the rows stored.
pub(crate) async fn record_batch(
    store: &Store,
    org_id: &str,
    principal: Option<&PrincipalId>,
    records: &[qc::ExecutionRecord],
    received_ms: i64,
) -> Result<u32, RecordError> {
    let mut rows: Vec<ExecutionWrite> = Vec::with_capacity(records.len());
    // Collect selector state upserts to apply in the SAME
    // transaction as the executions insert. Review #2 finding 5: writing
    // node_states per-record inside this loop (before full validation and
    // outside the batch transaction) leaked logical state when a later
    // record was invalid or the batch insert failed, and committing the
    // executions batch BEFORE a best-effort node_states write left a durable
    // execution row with no logical state on a node_states failure. Both are
    // now written atomically (insert_confirmed_batch_with_node_states): a
    // rejected request or any write failure has NO persisted side effect.
    let mut node_state_upserts: Vec<crate::store::NodeStateUpsert> = Vec::new();
    let mut batch: Vec<(ExecutionEvidence, qc::ExecutionOutcome)> =
        Vec::with_capacity(records.len());
    for (index, record) in records.iter().enumerate() {
        let outcome = record.outcome.clone().unwrap_or_default();
        let input = record
            .input
            .as_ref()
            .ok_or(RecordError::MissingInput { index })?;

        if matches!(input, qc::execution_record::Input::EnrichedSql(sql)
            if crate::warehouse::Warehouse::from_dialect(&sql.dialect).rejects_empty_sql_target(sql.target_table.as_deref()))
        {
            return Err(RecordError::InvalidTarget);
        }

        let mut evidence = match input {
            qc::execution_record::Input::EnrichedSql(sql) => {
                ExecutionEvidence::sql_record(org_id, sql)
            }
            qc::execution_record::Input::Values(values) => {
                ExecutionEvidence::values_record(org_id, values)
            }
        };
        evidence.principal = principal.cloned();
        // Validate the entire batch before producer reads or publication.
        // Omitted targets represent result-only executions, not physical rows.
        if evidence.target_table.is_empty() == outcome.last_modified_epoch.is_some() {
            return Err(RecordError::InvalidOutcome);
        }
        batch.push((evidence, outcome));

        // Collect each node's comparison state for `state:*` selectors; the
        // actual write happens in the SAME transaction as the executions
        // insert so a rejected/failed batch leaves no logical state behind.
        let node_state = match input {
            qc::execution_record::Input::EnrichedSql(sql) => sql.dbt_node_state.as_ref(),
            qc::execution_record::Input::Values(values) => values.dbt_node_state.as_ref(),
        };
        let node_target = match input {
            qc::execution_record::Input::EnrichedSql(sql) => sql.target_table.as_deref(),
            qc::execution_record::Input::Values(values) => Some(values.target_table.as_str()),
        };
        if let Some(upsert) = node_state_upsert(org_id, node_state, node_target) {
            node_state_upserts.push(upsert);
        }
    }

    retain_recorded_producer_revisions(store, org_id, &mut batch)
        .await
        .map_err(RecordError::Store)?;

    // Producers are resolved against State history AND the batch itself: a
    // consumer recorded alongside the upstream build it read records that
    // build, as the batch's builds are not yet in history (ADR 0007). Each
    // row's id is allocated first, so a consumer can name the batch's build
    // it read (#271).
    let ids = store
        .allocate_execution_ids(batch.len())
        .await
        .map_err(RecordError::Store)?;
    let built_in_batch = batch_builds(&batch, &ids);
    for ((mut evidence, outcome), id) in batch.into_iter().zip(ids) {
        crate::submit_decision::resolve_producers(store, &mut evidence)
            .await
            .map_err(RecordError::Store)?;
        let run = RecordedRun {
            finished: outcome.last_modified_epoch,
            // When it started, by its warehouse's clock.
            started: outcome
                .last_modified_epoch
                .zip(outcome.execution_runtime_ms)
                .map(|(finished, runtime)| finished - runtime),
            // The latest it can have started, by the server's: it had
            // finished when the record arrived.
            started_by_ms: outcome
                .execution_runtime_ms
                .map(|runtime| received_ms - runtime),
        };
        resolve_recorded_reads(store, &mut evidence, &run, &built_in_batch)
            .await
            .map_err(RecordError::Store)?;
        let mut row = evidence.confirmed(outcome);
        row.id = Some(id);
        rows.push(row);
    }

    // Write the executions batch AND the selector/deferral node_states in a
    // SINGLE transaction (review #2 finding 5, full atomicity): a successful
    // RecordExecutions publishes execution and logical state consistently,
    // and a node_states write failure rolls the WHOLE request back (no
    // partial publish, no durable execution row without its logical state).
    let stored = store
        .insert_confirmed_batch_with_node_states(&rows, &node_state_upserts)
        .await
        .map_err(RecordError::Store)?;

    Ok(stored)
}

/// RecordExecutions carries existing producer revisions forward for the
/// same rendered identity where the Warehouse retains them
/// (`Warehouse::retains_producer_revision`). A historical record predating
/// the current build cannot inherit its revision.
async fn retain_recorded_producer_revisions(
    store: &Store,
    org_id: &str,
    batch: &mut [(ExecutionEvidence, qc::ExecutionOutcome)],
) -> sqlx::Result<()> {
    let eligible = |e: &ExecutionEvidence| {
        !e.target_table.is_empty()
            && Warehouse::from_dialect(&e.dialect).retains_producer_revision(e.execution_type)
    };
    // Each scope's targets, with a dialect of that warehouse family.
    let mut targets_by_scope: HashMap<BatchScope, (String, Vec<String>)> = HashMap::new();
    for (e, _) in batch.iter().filter(|(e, _)| eligible(e)) {
        targets_by_scope
            .entry(BatchScope::of(e))
            .or_insert_with(|| (e.dialect.clone(), Vec::new()))
            .1
            .push(e.target_table.clone());
    }
    let mut history = HashMap::new();
    for (scope, (dialect, targets)) in targets_by_scope {
        let builds = store
            .current_target_states(org_id, &targets, scope.table_namespace.as_deref(), &dialect)
            .await?;
        history.insert(scope, builds);
    }
    for (e, outcome) in batch.iter_mut().filter(|(e, _)| eligible(e)) {
        e.producer_revision = history
            .get(&BatchScope::of(e))
            .and_then(|builds| builds.get(&e.target_table))
            .filter(|build| {
                build.is_ordinary_build_of(e.execution_type)
                    && build
                        .built_relative_to(outcome.last_modified_epoch)
                        .is_some_and(std::cmp::Ordering::is_le)
            })
            .and_then(|build| build.retained_producer_revision(e.node_sql_hash.as_deref()));
    }
    Ok(())
}

/// The physical scope a producer is resolved in: connection namespace and
/// warehouse family (the organization is the batch's).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct BatchScope {
    table_namespace: Option<String>,
    warehouse_family: String,
}

impl BatchScope {
    fn of(evidence: &ExecutionEvidence) -> Self {
        Self {
            table_namespace: non_blank_namespace(evidence.table_namespace.as_deref())
                .map(str::to_owned),
            warehouse_family: crate::warehouse::Warehouse::from_dialect(&evidence.dialect)
                .family_key(&evidence.dialect),
        }
    }
}

/// A relation's builds in a batch: logic identity, build epoch and
/// `executions.id`, in record order.
type BatchBuilds = Vec<(String, Option<i64>, i64)>;

/// Each relation built in a batch, by name and scope: the logic identity,
/// build epoch and allocated id of every record of it, in record order.
fn batch_builds(
    batch: &[(ExecutionEvidence, qc::ExecutionOutcome)],
    ids: &[i64],
) -> HashMap<(String, BatchScope), BatchBuilds> {
    let mut builds: HashMap<_, Vec<_>> = HashMap::new();
    for ((e, outcome), id) in batch.iter().zip(ids) {
        if e.target_table.is_empty() {
            continue;
        }
        let Some(identity) = producer_identity(
            e.node_sql_hash.as_deref(),
            e.node_namespace_logic_hash.as_deref(),
            e.values_hash.as_deref(),
            e.producer_revision,
        ) else {
            continue;
        };
        builds
            .entry((e.target_table.clone(), BatchScope::of(e)))
            .or_default()
            .push((identity, outcome.last_modified_epoch, *id));
    }
    builds
}

/// What a record shows about when its execution ran.
struct RecordedRun {
    /// Its completion epoch.
    finished: Option<i64>,
    /// When it started, on its warehouse's clock: completion less runtime.
    started: Option<i64>,
    /// The latest it can have started on the server's clock: the record's
    /// receipt less its runtime.
    started_by_ms: Option<i64>,
}

impl RecordedRun {
    /// Whether a write that completed at `epoch` (and, for a granted write,
    /// whose confirmation the server learned of at `confirmed_ms`) is shown
    /// to precede the run's reads: completed no later than the run started
    /// on the warehouse's clock, and confirmed no later than it started by
    /// both clocks. A run without a known start shows nothing.
    fn follows(&self, epoch: i64, confirmed_ms: Option<Option<i64>>) -> bool {
        let Some(started) = self.started else {
            return false;
        };
        epoch <= started
            && match confirmed_ms {
                None => true,
                Some(confirmed) => confirmed.is_some_and(|confirmed| {
                    confirmed <= started && self.started_by_ms.is_some_and(|by| confirmed <= by)
                }),
            }
    }
}

/// Which write each input of a recorded execution read (#271, ADR 0007). A
/// record has no grant, and may arrive after later writes of its inputs,
/// so a read names a producer only from writes shown to precede it: the
/// relation's confirmed writes in State history and the batch's builds at
/// exactly the read's epoch, as hosted reads a recorded consumer whose
/// producers confirmed minutes before it started
/// (`databricks_producer_policy.jsonl` entries 39, 44). A write precedes
/// the read when it completed before the run started, and, granted, the
/// server learned of its confirmation before then too, by the warehouse's
/// clock and, from the record's receipt less its runtime, by the server's
/// ([`RecordedRun::follows`]). On a Warehouse whose epochs order its writes
/// (DuckDB's ordinals, `Warehouse::epochs_order_writes`), a write at the
/// read's epoch is the one read, and no other write supplied it.
///
/// Otherwise these may be what was read too: other writes at the epoch,
/// writes no epoch places (pending, or confirmed without one), and writes at
/// a later epoch up to the run's completion, which a client reporting a
/// metadata epoch behind the write could have read (218 ms behind in
/// `docs/reports/snowflake-register-clone-input-origin-2026-11-28.md`).
/// With writes shown to precede the read, the producer is the one logic
/// every shown and possible write shares: the rows read are the one shown
/// write's, or unknown with several or with possible ones, a change of data
/// under the same logic, which Lag tolerance covers. Otherwise the producer
/// is unknown ([`Producer::Unknown`], a change from every producer, never
/// an External modification). With no write at the epoch, later or
/// unplaced, the read saw no recorded write's rows: a source, or an
/// External modification. A read at an unknown epoch read no recorded
/// build, as a later submit would also conclude ([`Producer::of`]). The
/// read precedes every write granted after the record arrived
/// ([`InputTable::read_seq`], set by `resolve_producers`).
async fn resolve_recorded_reads(
    store: &Store,
    evidence: &mut ExecutionEvidence,
    run: &RecordedRun,
    batch: &HashMap<(String, BatchScope), BatchBuilds>,
) -> sqlx::Result<()> {
    let scope = BatchScope::of(evidence);
    let target = evidence.target_table.clone();
    let org_id = evidence.org_id.clone();
    let namespace = non_blank_namespace(evidence.table_namespace.as_deref()).map(str::to_owned);
    let dialect = evidence.dialect.clone();
    let epochs_order_writes = Warehouse::from_dialect(&dialect).epochs_order_writes();
    for input in evidence
        .input_tables
        .iter_mut()
        .filter(|t| t.name != target)
    {
        input.producer = Producer::NoBuild;
        input.held = HeldRows::NoWrite;
        input.pending_builds.clear();
        let Some(read) = input.last_modified_epoch else {
            continue;
        };
        let history = store
            .writes_read_at(
                &org_id,
                &input.name,
                namespace.as_deref(),
                &dialect,
                read,
                run.finished,
            )
            .await?;
        // The writes at the epoch shown to precede the read: logic and rows.
        let mut shown: Vec<(String, HeldRows)> = Vec::new();
        // The other writes that may be what was read: logic, when known.
        let mut possible: Vec<Option<String>> = Vec::new();
        for write in &history.at {
            let confirmed = (write.inserted_pending == Some(true)).then_some(write.confirmed_at_ms);
            if epochs_order_writes || run.follows(read, confirmed) {
                let held = crate::submit_decision::held_by(store, &org_id, write).await?;
                shown.push((write.producer_identity(), held));
            } else {
                possible.push(Some(write.producer_identity()));
            }
        }
        possible.extend(
            history
                .later
                .iter()
                .map(|write| Some(write.producer_identity())),
        );
        possible.extend(history.unplaced.iter().map(|write| {
            (write.status == "pending" && write.clone_source_table.is_none())
                .then(|| write.producer_identity())
        }));
        let mut later = !history.later.is_empty();
        for (identity, built, id) in batch
            .get(&(input.name.clone(), scope.clone()))
            .into_iter()
            .flatten()
        {
            match built {
                Some(built) if *built == read => {
                    if epochs_order_writes || run.follows(read, None) {
                        shown.push((identity.clone(), HeldRows::Of(*id)));
                    } else {
                        possible.push(Some(identity.clone()));
                    }
                }
                Some(built) if *built > read => {
                    later = true;
                    if run.finished.is_none_or(|finished| *built <= finished) {
                        possible.push(Some(identity.clone()));
                    }
                }
                Some(_) => {}
                None => possible.push(None),
            }
        }
        // A DuckDB ordinal identifies its writer: no other write supplied it,
        // and the ordinal itself shows whether the rows changed since.
        if epochs_order_writes {
            possible.clear();
            later = false;
            input.read_seq = None;
        }
        let unknown = (Producer::Unknown, HeldRows::Unknown);
        (input.producer, input.held) = match shown.first() {
            None if possible.is_empty() && !later => continue,
            None => unknown,
            Some((logic, held)) => {
                let one_logic = shown.iter().all(|(other, _)| other == logic)
                    && possible.iter().all(|other| other.as_ref() == Some(logic));
                match (one_logic, shown.len(), possible.is_empty()) {
                    (true, 1, true) => (Producer::Build(logic.clone()), *held),
                    (true, _, _) => (Producer::Build(logic.clone()), HeldRows::Unknown),
                    (false, _, _) => unknown,
                }
            }
        };
        if epochs_order_writes && matches!(input.producer, Producer::Build(_)) {
            input.held = HeldRows::Unrecorded;
        }
    }
    Ok(())
}

/// Convert a `SubmitEnrichedSqlRequest` into the `SqlExecution` the fingerprint
/// functions consume. Exposed so an upgrade regression can compute a frozen
/// prior-version fingerprint for the exact request (review #2 9th follow-up P2).
pub fn sql_execution(req: &qc::SubmitEnrichedSqlRequest) -> qc::SqlExecution {
    qc::SqlExecution {
        target_table: req.target_table.clone(),
        dialect: req.dialect.clone(),
        default_catalog: req.default_catalog.clone(),
        default_schema: req.default_schema.clone(),
        execution_type: req.execution_type,
        sql: req.sql.clone(),
        tables: req.tables.clone(),
        query_dependencies: req.query_dependencies.clone(),
        semantic_extras: req.semantic_extras.clone(),
        labels: req.labels.clone(),
        dbt_node_state: req.dbt_node_state.clone(),
        table_namespace: req.table_namespace.clone(),
        from_speculative_submit: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query_cache::ModelExecutionType;
    use crate::store::CopySourceBuild;

    // Frozen from the unmodified eff5727 implementation, before extraction.
    // This is not a production hasher invoked with a historical version tag.
    #[test]
    fn analyzed_workloads_preserve_frozen_execution_identities() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("fixtures/analysis_eff5727.json")).unwrap();
        for case in fixture["cases"].as_array().unwrap() {
            let request: qc::SqlExecution =
                serde_json::from_value(case["request"].clone()).unwrap();
            // Every frozen case has SQL: a rendered submit publishes its copy
            // evidence, and a template-mode submit its template identity.
            let analysis = crate::analyzed_workload::analyze(
                &request,
                Purpose::Submit {
                    compare_unrendered_code: false,
                },
            );
            let template = crate::analyzed_workload::analyze(
                &request,
                Purpose::Submit {
                    compare_unrendered_code: true,
                },
            );
            assert_eq!(serde_json::json!(analysis.rendered_hash), case["rendered"]);
            assert_eq!(serde_json::json!(template.rendered_hash), case["rendered"]);
            assert_eq!(serde_json::json!(template.template_hash), case["template"]);
            if request.dialect == "databricks"
                && request.execution_type == 1
                && !case["copy"].is_null()
            {
                // Explicit v1 -> v2 persistence transition. The old fixture is
                // immutable; the new literal pins framing, not SQL semantics.
                assert_ne!(serde_json::json!(analysis.copy_hash), case["copy"]);
                assert_eq!(analysis.copy_proof.as_ref().unwrap().version, 2);
                assert_eq!(
                    analysis.copy_hash.as_deref(),
                    Some("7b07b39a37199cae7ec0a599467f3a11294ed0861c58cba184731ac6eda2eb7c")
                );
            } else if request.dialect == "databricks"
                && request.execution_type == 1
                && request.query_dependencies.len() == 1
            {
                // Reviewed #186 safety correction: SELECT id from a physical
                // leaf without column-presence evidence may resolve a session
                // variable. Preserve the original opaque frozen expectation.
                assert!(case["copy"].is_null());
                assert!(analysis.copy_proof.is_none());
                assert!(analysis.copy_hash.is_none());
            } else {
                assert_eq!(serde_json::json!(analysis.copy_hash), case["copy"]);
            }
            if request.dialect == "databricks"
                && (!case["direct"].is_null() || request.sql == "select * from cdo.`raw`.input")
            {
                // Reviewed #185 origin transition; preserve every other frozen
                // field exactly, and keep the actual old-server fixture intact.
                let mut expected = if case["direct"].is_null() {
                    serde_json::json!({"default_catalog":"cdo", "default_schema":"dev",
                        "source_execution_id":null, "source_epoch":null, "source_physical_key":null})
                } else {
                    case["direct"].clone()
                };
                expected["version"] = serde_json::json!(2);
                expected["published"] = serde_json::json!(false);
                expected["identity"] =
                    serde_json::json!(if request.sql == "select * from cdo.`raw`.input" {
                        "f935f2593c38aec84a5b6810173b7bbcb219b326168cf87b6f636188ecae4921"
                    } else if request.sql.contains('`') {
                        "eb0432b7927899fffb2723af5146e90694a20c5edb3ef55cdad7f14aa4a5db9e"
                    } else {
                        "c8faf1f6423f33e3c677901614065d8a299404f64358d1f50104dfc5452c4593"
                    });
                assert_eq!(serde_json::json!(analysis.direct_provenance), expected);
            } else {
                assert_eq!(
                    serde_json::json!(analysis.direct_provenance),
                    case["direct"]
                );
            }
        }
    }

    fn databricks_audit() -> qc::SqlExecution {
        qc::SqlExecution {
            dialect: "databricks".into(),
            default_catalog: "cdo_demo_db".into(),
            default_schema: Some("audit".into()),
            execution_type: ModelExecutionType::DbtDataTest as i32,
            sql: "SELECT id, v FROM `cdo_demo_db`.`prod`.`inputs` WHERE v < 0".into(),
            semantic_extras: HashMap::from([("store_failures".into(), "true".into())]),
            tables: vec![
                qc::TableModifiedInfo {
                    name: "`cdo_demo_db`.`prod`.`inputs`".into(),
                    last_modified_epoch: Some(100),
                },
                qc::TableModifiedInfo {
                    name: "`cdo_demo_db`.`audit`.`configured_alias`".into(),
                    last_modified_epoch: Some(200),
                },
            ],
            ..Default::default()
        }
    }

    #[test]
    fn databricks_audit_requires_positive_direct_read_proof() {
        let request = databricks_audit();
        assert_eq!(sql_inputs(&request).len(), 1);
        assert_eq!(sql_inputs(&request)[0].name, request.tables[0].name);
        for sql in [
            "SELECT id, v FROM cdo_demo_db.audit.configured_alias WHERE v < 0",
            "WITH s AS (SELECT id,v FROM cdo_demo_db.prod.inputs) SELECT id,v FROM s WHERE v < 0",
            "SELECT id,v FROM (SELECT id,v FROM cdo_demo_db.prod.inputs) s WHERE v < 0",
            "SELECT id,v FROM cdo_demo_db.prod.inputs WHERE v < (SELECT v FROM cdo_demo_db.audit.configured_alias)",
            "SELECT id, mystery(v) FROM cdo_demo_db.prod.inputs WHERE v < 0",
            "SELECT id,v FROM cdo_demo_db.prod.inputs WHERE mystery(v) < 0",
            "SELECT id,v FROM mystery() WHERE v < 0",
            "SELECT id,v FROM cdo_demo_db.prod.inputs JOIN cdo_demo_db.audit.configured_alias USING (id) WHERE v < 0",
        ] {
            let mut changed = request.clone();
            changed.sql = sql.into();
            assert_eq!(sql_inputs(&changed).len(), 2, "{sql}");
        }
        for changed in [
            {
                let mut r = request.clone();
                r.query_dependencies.push(qc::QueryDependency {
                    name: "v".into(),
                    query: "SELECT * FROM cdo_demo_db.audit.configured_alias".into(),
                    ..Default::default()
                });
                r
            },
            {
                let mut r = request.clone();
                r.tables.push(qc::TableModifiedInfo {
                    name: "cdo_demo_db.audit.second".into(),
                    last_modified_epoch: Some(100),
                });
                r
            },
            {
                let mut r = request.clone();
                r.tables[1] = r.tables[0].clone();
                r
            },
            {
                let mut r = request.clone();
                r.tables[1].name = "cdo_demo_db.foreign.configured_alias".into();
                r
            },
            {
                let mut r = request.clone();
                r.tables[1].name = "cdo_demo_db.audit.`quoted.dot`".into();
                r
            },
            {
                let mut r = request.clone();
                r.execution_type = ModelExecutionType::Full as i32;
                r
            },
            {
                let mut r = request.clone();
                r.semantic_extras.clear();
                r
            },
            {
                let mut r = request.clone();
                r.default_schema = None;
                r
            },
        ] {
            assert_eq!(sql_inputs(&changed).len(), changed.tables.len());
        }
        let mut same_schema = request;
        same_schema.tables[0].name = "cdo_demo_db.audit.genuine".into();
        same_schema.sql = "SELECT id,v FROM cdo_demo_db.audit.genuine WHERE v < 0".into();
        assert_eq!(sql_inputs(&same_schema)[0].name, same_schema.tables[0].name);
        same_schema.tables[0].last_modified_epoch = None;
        assert_eq!(sql_inputs(&same_schema)[0].last_modified_epoch, None);
    }

    #[test]
    fn databricks_pinned_transitive_view_reports_never_prove_an_audit_output() {
        let rows = include_str!("../../../golden/fixtures/databricks_identifiers.jsonl");
        let submit = rows
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .find(|row| {
                row["method"] == "SubmitEnrichedSQL"
                    && row["request"]["query_dependencies"]
                        .as_array()
                        .is_some_and(|deps| !deps.is_empty())
            })
            .unwrap();
        let request: qc::SubmitEnrichedSqlRequest =
            serde_json::from_value(submit["request"].clone()).unwrap();
        let mut execution = sql_execution(&request);
        execution.execution_type = ModelExecutionType::DbtDataTest as i32;
        execution.target_table = None;
        execution
            .semantic_extras
            .insert("store_failures".into(), "true".into());
        execution.default_schema = Some("audit".into());
        execution.tables[1].name = "cdo_demo_db.audit.alias".into();
        // The pinned client reports the base leaf and publishes the direct view
        // as a definition; the view itself is not a physical input table.
        assert_eq!(sql_inputs(&execution).len(), 2);
        execution.query_dependencies.clear();
        // Even an incomplete definition list cannot turn the nonmatching base
        // leaf into the directly parsed view name.
        execution.sql = format!("{} WHERE v < 0", execution.sql.trim());
        assert_eq!(sql_inputs(&execution).len(), 2);
    }

    const TARGET: &str = "\"DB\".\"DEV\".\"M\"";
    const UPSTREAM: &str = "\"DB\".\"DEV\".\"UP\"";

    fn node_state() -> qc::DbtNodeState {
        qc::DbtNodeState {
            node_unique_id: "model.p.m".into(),
            target_name: "dev".into(),
            node_hash: "node".into(),
            node_body_hash: Some("body".into()),
            node_configs_hash: Some("configs".into()),
            node_contract_hash: Some("contract".into()),
            project_id: Some("project".into()),
            ..Default::default()
        }
    }

    /// A Snowflake model submission with one upstream input.
    fn sql_submit() -> qc::SubmitEnrichedSqlRequest {
        qc::SubmitEnrichedSqlRequest {
            target_table: Some(TARGET.into()),
            dialect: "snowflake".into(),
            default_catalog: "DB".into(),
            default_schema: Some("DEV".into()),
            execution_type: ModelExecutionType::Full as i32,
            sql: "select * from \"DB\".\"DEV\".\"UP\"".into(),
            tables: vec![qc::TableModifiedInfo {
                name: UPSTREAM.into(),
                last_modified_epoch: Some(500),
            }],
            dbt_node_state: Some(node_state()),
            table_namespace: Some("ns".into()),
            ..Default::default()
        }
    }

    #[test]
    fn sql_submit_pending_row_carries_the_submitted_identity() {
        let row = ExecutionEvidence::sql_submit("org", &sql_submit()).pending("req-1", "dec-1");

        assert_eq!(row.request_id, "req-1");
        assert_eq!(row.execution_decision_id, "dec-1");
        assert_eq!(row.status, WriteStatus::Pending);
        let e = &row.evidence;
        assert_eq!(e.org_id, "org");
        assert_eq!(e.target_table, TARGET);
        assert_eq!(e.dialect, "snowflake");
        assert_eq!(e.table_namespace.as_deref(), Some("ns"));
        assert_eq!(e.execution_type, ModelExecutionType::Full as i32);
        assert_eq!(e.project_id.as_deref(), Some("project"));
        assert_eq!(e.node_unique_id.as_deref(), Some("model.p.m"));
        assert_eq!(e.node_hash.as_deref(), Some("node"));
        assert_eq!(e.node_body_hash.as_deref(), Some("body"));
        assert_eq!(e.node_configs_hash.as_deref(), Some("configs"));
        assert_eq!(e.node_contract_hash.as_deref(), Some("contract"));
        assert!(e.node_sql_hash.is_some(), "rendered SQL identity");
        assert!(
            e.node_namespace_logic_hash.is_some(),
            "Snowflake records the schema-abstracted logic identity"
        );
        assert_eq!(e.node_template_hash, None, "no template comparison");
        assert_eq!(
            e.input_tables,
            vec![InputTable {
                name: UPSTREAM.into(),
                last_modified_epoch: Some(500),
                ..Default::default()
            }]
        );
        assert_eq!(e.values_hash, None);
        assert_eq!(e.clone_source_table, None);
    }

    #[test]
    fn sql_submit_in_template_mode_records_the_template_identity_and_no_copy_identity() {
        let mut req = sql_submit();
        req.compare_unrendered_code = true;
        let e = ExecutionEvidence::sql_submit("org", &req);

        assert!(e.node_sql_hash.is_some(), "rendered identity is retained");
        assert!(e.node_template_hash.is_some());
        assert_ne!(e.node_template_hash, e.node_sql_hash);
        assert_eq!(e.node_namespace_logic_hash, None);
    }

    #[test]
    fn sql_submit_reads_the_unique_id_from_labels_for_older_clients() {
        let mut req = sql_submit();
        req.dbt_node_state = None;
        req.labels
            .insert("dbt_node_unique_id".into(), "model.p.legacy".into());
        let e = ExecutionEvidence::sql_submit("org", &req);

        assert_eq!(e.node_unique_id.as_deref(), Some("model.p.legacy"));
        assert_eq!(e.project_id, None);
        assert_eq!(e.node_hash, None);
    }

    const SOURCE: &str = "\"CDO_DEMO_DB\".\"PROD_STATE_DEMO\".\"T75SRC\"";
    const AUDIT: &str = "\"CDO_DEMO_DB\".\"PROD_STATE_DEMO\".\"T75S\"";

    /// A `store_failures` singular data test as client 2.0.11 submits it once
    /// its audit relation exists (explain_data_test_history.jsonl entry 18):
    /// no target, the test's database and schema as the defaults, and the
    /// audit relation reported next to the tested source.
    fn store_failures_test(tables: &[&str]) -> qc::SubmitEnrichedSqlRequest {
        qc::SubmitEnrichedSqlRequest {
            target_table: None,
            dialect: "snowflake".into(),
            default_catalog: "CDO_DEMO_DB".into(),
            default_schema: Some("prod_state_demo".into()),
            execution_type: ModelExecutionType::DbtDataTest as i32,
            sql: "select id from CDO_DEMO_DB.prod_state_demo.t75src where id < 0".into(),
            tables: tables
                .iter()
                .map(|name| qc::TableModifiedInfo {
                    name: (*name).into(),
                    last_modified_epoch: Some(500),
                })
                .collect(),
            semantic_extras: [
                ("store_failures".to_string(), "true".to_string()),
                ("store_failures_as".to_string(), "\"table\"".to_string()),
            ]
            .into(),
            labels: [("dbt_node_name".to_string(), "t75s".to_string())].into(),
            dbt_node_state: Some(qc::DbtNodeState {
                node_unique_id: "test.p.t75s".into(),
                ..node_state()
            }),
            ..Default::default()
        }
    }

    fn input_names(e: &ExecutionEvidence) -> Vec<&str> {
        e.input_tables.iter().map(|t| t.name.as_str()).collect()
    }

    /// The audit relation is the test's own write, not something it reads
    /// (#88): neither the submitted nor the recorded evidence lists it.
    #[test]
    fn store_failures_test_audit_relation_is_not_an_input() {
        let req = store_failures_test(&[SOURCE, AUDIT]);
        let submitted = ExecutionEvidence::sql_submit("org", &req);
        assert_eq!(input_names(&submitted), vec![SOURCE]);
        let recorded = ExecutionEvidence::sql_record("org", &sql_execution(&req));
        assert_eq!(input_names(&recorded), vec![SOURCE]);
    }

    /// Unquoted identifiers fold to upper case on Snowflake, so the test's
    /// lower-case name and schema name the upper-case quoted relation; an
    /// unquoted reported name folds the same way.
    #[test]
    fn audit_relation_matches_under_snowflake_identifier_folding() {
        let unquoted = "cdo_demo_db.prod_state_demo.t75s";
        let req = store_failures_test(&[SOURCE, unquoted]);
        assert_eq!(
            input_names(&ExecutionEvidence::sql_submit("org", &req)),
            vec![SOURCE]
        );
    }

    /// Only the test's own relation is excluded by the exact-name rule (#88).
    /// The same name in another schema or database, or the same name for a
    /// test that does not store its failures, a model or another warehouse,
    /// still counts as an input. A lookalike in the test's own schema is the
    /// unnamed-table rule's case (#123, tests below).
    #[test]
    fn relations_resembling_the_audit_relation_still_count() {
        let lookalikes = [
            "\"CDO_DEMO_DB\".\"OTHER_SCHEMA\".\"T75S\"",
            "\"OTHER_DB\".\"PROD_STATE_DEMO\".\"T75S\"",
            "\"PROD_STATE_DEMO\".\"T75S\"",
            "\"X\".\"CDO_DEMO_DB\".\"PROD_STATE_DEMO\".\"T75S\"",
        ];
        for name in lookalikes {
            let e = ExecutionEvidence::sql_submit("org", &store_failures_test(&[SOURCE, name]));
            assert_eq!(input_names(&e), vec![SOURCE, name], "{name}");
        }

        type Edit = fn(&mut qc::SubmitEnrichedSqlRequest);
        let variants: [(&str, Edit); 5] = [
            ("store_failures false", |r| {
                r.semantic_extras
                    .insert("store_failures".into(), "false".into());
            }),
            ("store_failures unset", |r| {
                r.semantic_extras.remove("store_failures");
            }),
            ("a model", |r| {
                r.execution_type = ModelExecutionType::Full as i32;
            }),
            ("another warehouse", |r| r.dialect = "databricks".into()),
            ("no default schema", |r| r.default_schema = None),
        ];
        for (what, edit) in variants {
            let mut req = store_failures_test(&[SOURCE, AUDIT]);
            edit(&mut req);
            let e = ExecutionEvidence::sql_submit("org", &req);
            assert_eq!(input_names(&e), vec![SOURCE, AUDIT], "{what}");
        }

        // Without the test's name the exact rule cannot match, so its audit
        // relation is only an unnamed table in its schema (#123).
        let mut req = store_failures_test(&[SOURCE, AUDIT]);
        req.labels.remove("dbt_node_name");
        assert_eq!(inputs_of(&req), [SOURCE]);
    }

    /// The audit relation's name is the test's database, schema and name only
    /// when no alias is configured, and the request does not carry the alias.
    /// A same-named relation the test reads, directly or through a view it
    /// reads, is therefore a genuine input and stays one.
    #[test]
    fn a_relation_the_test_reads_is_never_its_audit_relation() {
        // Codex review on #109: a test named `orders` with alias
        // `orders_audit` that reads `orders` reports the upstream under
        // exactly the name the audit relation would have without the alias.
        let upstream = "\"CDO_DEMO_DB\".\"PROD_STATE_DEMO\".\"ORDERS\"";
        let reads = [
            "select id from CDO_DEMO_DB.prod_state_demo.orders where id < 0",
            "select id from \"ORDERS\" where id < 0",
            "select id from prod_state_demo.Orders where id < 0",
        ];
        for sql in reads {
            let mut req = store_failures_test(&[upstream]);
            req.labels.insert("dbt_node_name".into(), "orders".into());
            req.sql = sql.into();
            let e = ExecutionEvidence::sql_submit("org", &req);
            assert_eq!(input_names(&e), vec![upstream], "{sql}");
            let recorded = ExecutionEvidence::sql_record("org", &sql_execution(&req));
            assert_eq!(input_names(&recorded), vec![upstream], "{sql}");
        }

        // Read through a view: the client reports the view's upstream in
        // `tables` and the view's definition as a query dependency.
        let mut req = store_failures_test(&[upstream]);
        req.labels.insert("dbt_node_name".into(), "orders".into());
        req.sql = "select id from CDO_DEMO_DB.prod_state_demo.orders_v where id < 0".into();
        req.query_dependencies = vec![qc::QueryDependency {
            name: "\"CDO_DEMO_DB\".\"PROD_STATE_DEMO\".\"ORDERS_V\"".into(),
            query: "select * from CDO_DEMO_DB.prod_state_demo.orders".into(),
            default_catalog: "CDO_DEMO_DB".into(),
            default_schema: "prod_state_demo".into(),
        }];
        assert_eq!(
            input_names(&ExecutionEvidence::sql_submit("org", &req)),
            vec![upstream],
            "read through a view"
        );

        // The name only as part of a longer identifier is not a read.
        let mut req = store_failures_test(&[SOURCE, AUDIT]);
        req.sql = "select id from CDO_DEMO_DB.prod_state_demo.t75src where t75s_id < 0".into();
        assert_eq!(
            input_names(&ExecutionEvidence::sql_submit("org", &req)),
            vec![SOURCE]
        );
    }

    /// The test's schema when a schema macro puts its audit relation outside
    /// the target schema (dbt's default `<target>_dbt_test__audit`).
    const AUDIT_SCHEMA: &str = "prod_state_demo_dbt_test__audit";
    const SEPARATE_AUDIT: &str = "\"CDO_DEMO_DB\".\"PROD_STATE_DEMO_DBT_TEST__AUDIT\".\"T75S\"";

    /// Client 2.0.11 sends the test's own schema as `default_schema`, also when
    /// that is a separate audit schema (#106,
    /// explain_store_failures_audit_schema.jsonl entries 10 and 11), so the
    /// audit relation there is named exactly by the request.
    #[test]
    fn audit_relation_in_a_separate_audit_schema_is_not_an_input() {
        let mut req = store_failures_test(&[SOURCE, SEPARATE_AUDIT]);
        req.default_schema = Some(AUDIT_SCHEMA.into());
        assert_eq!(
            input_names(&ExecutionEvidence::sql_submit("org", &req)),
            vec![SOURCE]
        );
        assert_eq!(
            input_names(&ExecutionEvidence::sql_record("org", &sql_execution(&req))),
            vec![SOURCE]
        );
    }

    /// With the audit schema as `default_schema`, the test's name in any other
    /// schema (the target schema included) is not its audit relation, and a
    /// relation of its name in the audit schema that its SQL reads stays an
    /// input.
    #[test]
    fn with_a_separate_audit_schema_lookalikes_and_reads_still_count() {
        let mut req = store_failures_test(&[SOURCE, AUDIT]);
        req.default_schema = Some(AUDIT_SCHEMA.into());
        assert_eq!(
            input_names(&ExecutionEvidence::sql_submit("org", &req)),
            vec![SOURCE, AUDIT]
        );

        let mut req = store_failures_test(&[SOURCE, SEPARATE_AUDIT]);
        req.default_schema = Some(AUDIT_SCHEMA.into());
        req.sql = "select id from CDO_DEMO_DB.prod_state_demo_dbt_test__audit.t75s".into();
        assert_eq!(
            input_names(&ExecutionEvidence::sql_submit("org", &req)),
            vec![SOURCE, SEPARATE_AUDIT]
        );
    }

    /// The audit relation under a configured alias (`<test>_aud`), as client
    /// 2.0.11 reports it (explain_store_failures_audit_alias.jsonl entry 9).
    const ALIASED: &str = "\"CDO_DEMO_DB\".\"PROD_STATE_DEMO\".\"T75S_AUD\"";

    /// Input names of the submitted and the recorded evidence, which must
    /// agree.
    fn inputs_of(req: &qc::SubmitEnrichedSqlRequest) -> Vec<String> {
        let submitted = ExecutionEvidence::sql_submit("org", req);
        let recorded = ExecutionEvidence::sql_record("org", &sql_execution(req));
        assert_eq!(input_names(&submitted), input_names(&recorded));
        input_names(&submitted)
            .into_iter()
            .map(Into::into)
            .collect()
    }

    /// A configured `alias` names the audit relation, and no request field
    /// carries it (#106, explain_store_failures_audit_alias.jsonl). The one
    /// reported table in the test's own schema that neither its SQL nor a
    /// query dependency mentions is its audit relation, and is not an input
    /// (#123, ADR 0008), so the unchanged rerun SKIPs as hosted does.
    #[test]
    fn an_aliased_audit_relation_is_not_an_input() {
        assert_eq!(
            inputs_of(&store_failures_test(&[SOURCE, ALIASED])),
            [SOURCE]
        );
        // Snowflake identifier folding, as for the #88 rule.
        let unquoted = "cdo_demo_db.prod_state_demo.t75s_aud";
        assert_eq!(
            inputs_of(&store_failures_test(&[SOURCE, unquoted])),
            [SOURCE]
        );
        // The audit relation is reported whichever kind it is.
        let mut view = store_failures_test(&[SOURCE, ALIASED]);
        view.semantic_extras
            .insert("store_failures_as".into(), "\"view\"".into());
        assert_eq!(inputs_of(&view), [SOURCE]);
    }

    /// Two or more reported tables qualify: the request is ambiguous, so none
    /// is dropped. That includes a relation named exactly as the #88 audit
    /// relation, which that rule still drops.
    #[test]
    fn two_unnamed_tables_in_the_test_schema_are_both_kept() {
        let other = "\"CDO_DEMO_DB\".\"PROD_STATE_DEMO\".\"T75S_OTHER\"";
        assert_eq!(
            inputs_of(&store_failures_test(&[SOURCE, ALIASED, other])),
            [SOURCE, ALIASED, other]
        );
        assert_eq!(
            inputs_of(&store_failures_test(&[SOURCE, AUDIT, ALIASED])),
            [SOURCE, ALIASED],
            "the exact audit relation is dropped, the other unnamed table kept"
        );
        assert_eq!(
            inputs_of(&store_failures_test(&[SOURCE, ALIASED, ALIASED])),
            [SOURCE, ALIASED, ALIASED],
            "a table reported twice is two qualifying entries"
        );
    }

    /// Only a table in the test's own schema can be its audit relation.
    #[test]
    fn an_unnamed_table_in_another_schema_is_kept() {
        for name in [
            "\"CDO_DEMO_DB\".\"OTHER_SCHEMA\".\"T75S_AUD\"",
            "\"OTHER_DB\".\"PROD_STATE_DEMO\".\"T75S_AUD\"",
            "\"PROD_STATE_DEMO\".\"T75S_AUD\"",
            "\"X\".\"CDO_DEMO_DB\".\"PROD_STATE_DEMO\".\"T75S_AUD\"",
            "\"CDO_DEMO_DB\".\"prod_state_demo\".\"T75S_AUD\"",
        ] {
            assert_eq!(
                inputs_of(&store_failures_test(&[SOURCE, name])),
                [SOURCE, name],
                "{name}"
            );
        }
        let mut no_schema = store_failures_test(&[SOURCE, ALIASED]);
        no_schema.default_schema = None;
        assert_eq!(inputs_of(&no_schema), [SOURCE, ALIASED]);
    }

    /// A table the test's SQL or one of its query dependencies mentions is
    /// something the test reads, never its audit relation.
    #[test]
    fn an_unnamed_table_rule_keeps_a_table_the_test_names() {
        let named = "\"CDO_DEMO_DB\".\"PROD_STATE_DEMO\".\"T75S_AUD\"";
        for sql in [
            "select id from t75s_aud where id < 0",
            "select id from \"T75S_AUD\" where id < 0",
            "select id from prod_state_demo.T75S_Aud where id < 0",
            "select id from CDO_DEMO_DB.\"PROD_STATE_DEMO\".\"T75S_AUD\" where id < 0",
        ] {
            let mut req = store_failures_test(&[named]);
            req.sql = sql.into();
            assert_eq!(inputs_of(&req), [named], "{sql}");
        }

        // Read through a view: the client reports the view's upstream in
        // `tables` and the view's definition as a query dependency.
        let mut req = store_failures_test(&[named]);
        req.sql = "select id from CDO_DEMO_DB.prod_state_demo.t75s_v where id < 0".into();
        req.query_dependencies = vec![qc::QueryDependency {
            name: "\"CDO_DEMO_DB\".\"PROD_STATE_DEMO\".\"T75S_V\"".into(),
            query: "select * from \"CDO_DEMO_DB\".\"PROD_STATE_DEMO\".\"T75S_AUD\"".into(),
            default_catalog: "CDO_DEMO_DB".into(),
            default_schema: "prod_state_demo".into(),
        }];
        assert_eq!(inputs_of(&req), [named], "read through a view");
    }

    /// The rule applies only to a Snowflake data test that stores its
    /// failures.
    #[test]
    fn an_unnamed_table_is_kept_outside_a_snowflake_store_failures_test() {
        type Edit = fn(&mut qc::SubmitEnrichedSqlRequest);
        let variants: [(&str, Edit); 5] = [
            ("store_failures false", |r| {
                r.semantic_extras
                    .insert("store_failures".into(), "false".into());
            }),
            ("store_failures unset", |r| {
                r.semantic_extras.remove("store_failures");
            }),
            ("a model", |r| {
                r.execution_type = ModelExecutionType::Full as i32;
                r.target_table = Some("\"CDO_DEMO_DB\".\"PROD_STATE_DEMO\".\"M\"".into());
            }),
            ("DuckDB", |r| {
                r.dialect = "duckdb".into();
                r.default_catalog = "warehouse".into();
                r.default_schema = Some("main".into());
                r.tables = [
                    "\"warehouse\".\"main\".\"src\"",
                    "\"warehouse\".\"main\".\"t75s_aud\"",
                ]
                .iter()
                .map(|name| qc::TableModifiedInfo {
                    name: (*name).into(),
                    last_modified_epoch: Some(500),
                })
                .collect();
                r.sql = "select id from \"warehouse\".\"main\".\"src\" where id < 0".into();
            }),
            ("another warehouse", |r| r.dialect = "databricks".into()),
        ];
        for (what, edit) in variants {
            let mut req = store_failures_test(&[SOURCE, ALIASED]);
            edit(&mut req);
            let expected: Vec<String> = req.tables.iter().map(|t| t.name.clone()).collect();
            assert_eq!(inputs_of(&req), expected, "{what}");
        }
    }

    fn outcome() -> qc::ExecutionOutcome {
        qc::ExecutionOutcome {
            last_modified_epoch: Some(1_000),
            table_type: Some("TABLE".into()),
            execution_results: None,
            execution_runtime_ms: Some(42),
        }
    }

    #[test]
    fn sql_record_confirmed_row_has_the_submit_identity_and_its_outcome() {
        let submit = sql_submit();
        let row =
            ExecutionEvidence::sql_record("org", &sql_execution(&submit)).confirmed(outcome());

        assert_eq!(row.status, WriteStatus::Confirmed(outcome()));
        assert!(!row.request_id.is_empty());
        assert!(!row.execution_decision_id.is_empty());
        assert_ne!(row.request_id, row.execution_decision_id);
        let e = &row.evidence;
        assert_eq!(e.target_table, TARGET);
        assert_eq!(e.execution_type, ModelExecutionType::Full as i32);
        assert_eq!(e.node_unique_id.as_deref(), Some("model.p.m"));
        assert_eq!(e.project_id.as_deref(), Some("project"));
        assert_eq!(e.input_tables.len(), 1);
        assert_eq!(e.clone_source_table, None);
        // Recording a build is the same evidence as submitting it, so a later
        // submit of the same node reuses it.
        assert_eq!(*e, ExecutionEvidence::sql_submit("org", &submit));
    }

    #[test]
    fn sql_record_with_empty_sql_still_records_its_copy_identity() {
        // Record computes the supplied SQL identity; only Submit drops the copy
        // identity for an empty body.
        let mut submit = sql_submit();
        submit.sql = String::new();
        let recorded = ExecutionEvidence::sql_record("org", &sql_execution(&submit));
        let submitted = ExecutionEvidence::sql_submit("org", &submit);

        assert!(recorded.node_namespace_logic_hash.is_some());
        assert_eq!(submitted.node_namespace_logic_hash, None);
    }

    fn values_submit() -> qc::SubmitValuesRequest {
        qc::SubmitValuesRequest {
            target_table: "\"DB\".\"DEV\".\"SEED\"".into(),
            dialect: "snowflake".into(),
            default_catalog: "DB".into(),
            values_hash: "values".into(),
            dbt_node_state: Some(qc::DbtNodeState {
                node_unique_id: "seed.p.s".into(),
                ..node_state()
            }),
            table_namespace: Some("ns".into()),
            ..Default::default()
        }
    }

    fn values_record(req: &qc::SubmitValuesRequest) -> qc::ValuesExecution {
        qc::ValuesExecution {
            target_table: req.target_table.clone(),
            dialect: req.dialect.clone(),
            default_catalog: req.default_catalog.clone(),
            values_hash: req.values_hash.clone(),
            semantic_extras: req.semantic_extras.clone(),
            labels: req.labels.clone(),
            dbt_node_state: req.dbt_node_state.clone(),
            table_namespace: req.table_namespace.clone(),
        }
    }

    #[test]
    fn values_submit_pending_row_carries_the_seed_identity() {
        let row =
            ExecutionEvidence::values_submit("org", &values_submit()).pending("req-1", "dec-1");

        assert_eq!(row.request_id, "req-1");
        assert_eq!(row.execution_decision_id, "dec-1");
        assert_eq!(row.status, WriteStatus::Pending);
        let e = &row.evidence;
        assert_eq!(e.org_id, "org");
        assert_eq!(e.target_table, "\"DB\".\"DEV\".\"SEED\"");
        assert_eq!(e.execution_type, ModelExecutionType::Values as i32);
        assert_eq!(e.dialect, "snowflake");
        assert_eq!(e.table_namespace.as_deref(), Some("ns"));
        assert_eq!(e.values_hash.as_deref(), Some("values"));
        assert!(e.node_sql_hash.is_some(), "seed load identity");
        assert_eq!(e.node_namespace_logic_hash, None);
        assert_eq!(e.node_template_hash, None);
        assert_eq!(e.node_unique_id.as_deref(), Some("seed.p.s"));
        assert_eq!(e.project_id.as_deref(), Some("project"));
        assert_eq!(e.node_body_hash.as_deref(), Some("body"));
        assert!(e.input_tables.is_empty());
        assert_eq!(e.clone_source_table, None);
    }

    #[test]
    fn values_submit_reads_the_unique_id_from_labels_for_older_clients() {
        let mut req = values_submit();
        req.dbt_node_state = None;
        req.labels
            .insert("dbt_node_unique_id".into(), "seed.p.legacy".into());

        let submitted = ExecutionEvidence::values_submit("org", &req);
        assert_eq!(submitted.node_unique_id.as_deref(), Some("seed.p.legacy"));
        // Record takes the unique id from the node state only.
        let recorded = ExecutionEvidence::values_record("org", &values_record(&req));
        assert_eq!(recorded.node_unique_id, None);
    }

    #[test]
    fn values_record_confirmed_row_has_the_submit_identity_and_its_outcome() {
        let submit = values_submit();
        let row =
            ExecutionEvidence::values_record("org", &values_record(&submit)).confirmed(outcome());

        assert_eq!(row.status, WriteStatus::Confirmed(outcome()));
        assert!(!row.request_id.is_empty());
        assert_ne!(row.request_id, row.execution_decision_id);
        let e = &row.evidence;
        assert_eq!(e.execution_type, ModelExecutionType::Values as i32);
        assert_eq!(e.values_hash.as_deref(), Some("values"));
        assert_eq!(e.node_unique_id.as_deref(), Some("seed.p.s"));
        assert_eq!(*e, ExecutionEvidence::values_submit("org", &submit));
    }

    #[test]
    fn values_with_an_empty_values_hash_record_no_values_identity() {
        let mut req = values_submit();
        req.values_hash = String::new();

        assert_eq!(
            ExecutionEvidence::values_submit("org", &req).values_hash,
            None
        );
        assert_eq!(
            ExecutionEvidence::values_record("org", &values_record(&req)).values_hash,
            None
        );
    }

    fn clone_request() -> qc::CloneRequest {
        qc::CloneRequest {
            target_table: TARGET.into(),
            dialect: "snowflake".into(),
            default_catalog: "DB".into(),
            execution_type: ModelExecutionType::Full as i32,
            clone_source_table: "\"DB\".\"PROD\".\"M\"".into(),
            labels: [("dbt_node_unique_id".to_string(), "model.p.m".to_string())].into(),
            table_namespace: Some("ns".into()),
            ..Default::default()
        }
    }

    #[test]
    fn copy_registration_pending_row_inherits_the_logic_identity_and_records_the_source() {
        let source = CopySourceBuild {
            node_namespace_logic_hash: Some("logic".into()),
            execution_runtime_ms: Some(3826),
            input_names: vec!["\"DB\".\"PROD\".\"UP\"".into()],
            execution_id: 1,
            last_modified_epoch: None,
        };
        let row = ExecutionEvidence::copy_registration(
            "org",
            &clone_request(),
            Some("logic".into()),
            Some(&source),
            None,
        )
        .pending("req-1", "dec-1");

        assert_eq!(row.request_id, "req-1");
        assert_eq!(row.execution_decision_id, "dec-1");
        assert_eq!(row.status, WriteStatus::Pending);
        let e = &row.evidence;
        assert_eq!(e.org_id, "org");
        assert_eq!(e.target_table, TARGET);
        assert_eq!(e.dialect, "snowflake");
        assert_eq!(e.table_namespace.as_deref(), Some("ns"));
        assert_eq!(e.execution_type, ModelExecutionType::Full as i32);
        assert_eq!(e.node_namespace_logic_hash.as_deref(), Some("logic"));
        assert_eq!(
            e.clone_source_table.as_deref(),
            Some("\"DB\".\"PROD\".\"M\"")
        );
        // Hosted reports the source build's runtime when it reuses the copy (#93).
        assert_eq!(e.inherited_runtime_ms, Some(3826));
        assert_eq!(
            e.clone_source_inputs.as_deref(),
            Some(&["\"DB\".\"PROD\".\"UP\"".to_string()][..])
        );
        assert_eq!(e.node_unique_id.as_deref(), Some("model.p.m"));
        // A copy has no rendered SQL, node state, recorded inputs or values.
        assert_eq!(e.node_sql_hash, None);
        assert_eq!(e.node_template_hash, None);
        assert_eq!(e.node_body_hash, None);
        assert_eq!(e.node_hash, None);
        assert_eq!(e.project_id, None);
        assert_eq!(e.node_configs_hash, None);
        assert_eq!(e.node_contract_hash, None);
        assert!(e.input_tables.is_empty());
        assert_eq!(e.values_hash, None);
    }

    /// The copy is made from the source's current build while the request
    /// reports the source relation as that build left it: at its warehouse
    /// metadata epoch, no later than the build's confirmation, or at no
    /// epoch (#271). A later epoch is a modification since the build.
    #[test]
    fn copy_registration_records_the_build_its_source_relation_holds() {
        let source = CopySourceBuild {
            node_namespace_logic_hash: Some("logic".into()),
            execution_runtime_ms: None,
            input_names: Vec::new(),
            execution_id: 7,
            last_modified_epoch: Some(1_795_864_672_607),
        };
        let copied_from = |epoch: Option<i64>| {
            let req = qc::CloneRequest {
                clone_source_last_modified_epoch: epoch,
                ..clone_request()
            };
            ExecutionEvidence::copy_registration("org", &req, None, Some(&source), None)
                .clone_source_execution_id
        };
        assert_eq!(
            copied_from(Some(1_795_864_672_228)),
            Some(7),
            "metadata epoch"
        );
        assert_eq!(
            copied_from(Some(1_795_864_672_607)),
            Some(7),
            "confirmed epoch"
        );
        assert_eq!(copied_from(None), Some(7));
        assert_eq!(copied_from(Some(1_795_864_672_608)), None, "modified since");
        let unknown = CopySourceBuild {
            last_modified_epoch: None,
            ..source.clone()
        };
        let req = qc::CloneRequest {
            clone_source_last_modified_epoch: Some(1),
            ..clone_request()
        };
        assert_eq!(
            ExecutionEvidence::copy_registration("org", &req, None, Some(&unknown), None)
                .clone_source_execution_id,
            None,
            "an unknown build epoch proves nothing"
        );
    }

    #[test]
    fn copy_registration_without_source_logic_inherits_nothing() {
        let e = ExecutionEvidence::copy_registration("org", &clone_request(), None, None, None);

        assert_eq!(e.node_namespace_logic_hash, None);
        assert_eq!(e.inherited_runtime_ms, None);
        assert_eq!(e.clone_source_inputs, None);
        assert_eq!(
            e.clone_source_table.as_deref(),
            Some("\"DB\".\"PROD\".\"M\"")
        );
    }
}
