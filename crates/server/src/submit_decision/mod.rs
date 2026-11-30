//! Submit decision: how one SQL or values (seed) submission is decided.
//!
//! Two entry points, [`submit_sql`] and [`submit_values`], each returning one
//! [`SubmitOutcome`], and a third, [`speculative_sql`], which decides the
//! speculative submits it can through the same code as [`submit_sql`]. For a
//! submission the module:
//!
//! 1. records the node's comparison state for `state:*` selectors (best effort);
//! 2. selects a reuse candidate from State history (one scoped read, then the
//!    pure [`reuse_candidate`] selection);
//! 3. tries the Result copy fallback when no reuse candidate qualified or a
//!    SQL submit must rebuild for freshness (a SQL submit whose execution type
//!    is not copied keeps the verdict and reports the equivalent in its
//!    rejection codes). Snowflake also copies seeds (#91);
//! 4. otherwise builds the decision context and calls the pure
//!    [`decide`](crate::decision::decide);
//! 5. decorates an ordinary SQL rebuild with the refusal diagnostics hosted
//!    reports ([`diagnostics`]);
//! 6. mints the request and execution decision ids and writes the pending row
//!    for every outcome the client will confirm.
//!
//! The functions here sequence the reads and writes. The copy-source freshness
//! and generic search rules in [`copy_search`] and the rules in [`diagnostics`]
//! are pure and unit-tested without a store.
//!
//! The gRPC adapter keeps org and metadata extraction, maps the outcome to the
//! wire (both clone oneofs) and captures it.

mod copy_search;
mod diagnostics;

use crate::decision::{self, DecisionKind, DecisionRecord, SubmitContext};
use crate::execution::{self, ExecutionEvidence};
use crate::query_cache as qc;
use crate::query_cache::ModelExecutionType;
pub use crate::result_copy::ResultCopy;
use crate::result_copy::{self, CloneEquivalent, EquivalentLookup, SeedCopyTarget, SubmitCopyPlan};
use crate::reuse_candidate::{self, Selection};
use crate::store::{
    CopyCandidate, CopyCandidateQuery, ExecutionRow, HeldRows, Producer, SeedCopyCandidateQuery,
    Store,
};
use crate::warehouse::Warehouse;
use dbt_state_auth::PrincipalId;
use std::collections::HashMap;

/// The ids minted for an outcome the client confirms: `request_id` keys the
/// pending row's ConfirmExecution, `execution_decision_id` keys Explain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecisionIds {
    pub request_id: String,
    pub execution_decision_id: String,
}

impl DecisionIds {
    pub(crate) fn mint() -> Self {
        Self {
            request_id: new_id(),
            execution_decision_id: new_id(),
        }
    }
}

/// How a submission was decided. Every outcome carries its
/// [`DecisionRecord`] (class, decision reason, hosted description and
/// rejection codes, `is_stale`, matched execution id). Every outcome but Skip
/// wrote a pending row keyed on `ids.request_id`.
#[derive(Debug, Clone)]
pub enum SubmitOutcome {
    /// Reuse the matched execution (`skip_execution`). No pending row.
    Skip {
        execution_decision_id: String,
        /// The reuse candidate served; its runtime and cached results are
        /// echoed, and it is the Explain freshness anchor.
        matched_execution: ExecutionRow,
        record: DecisionRecord,
    },
    /// Build (`ready_to_execute`), with an ordinary pending row.
    Execute {
        ids: DecisionIds,
        /// The reuse candidate when freshness forced the rebuild (the Explain
        /// freshness anchor); `None` when no reuse candidate qualified.
        matched_execution: Option<ExecutionRow>,
        /// Frozen name for a refused copy's Explain only. Never a candidate.
        refused_copy_source: Option<String>,
        record: DecisionRecord,
    },
    /// Copy an equivalent built under another name into the submit target
    /// (`ready_to_clone`). The pending row records the copy source.
    Copy {
        ids: DecisionIds,
        copy: ResultCopy,
        record: DecisionRecord,
    },
    /// An equivalent exists but the target forbids copies or the copy chain is
    /// at its limit: build with the chain-limit or copy-disabled shape and an
    /// ordinary pending row (see [`SubmitCopyPlan::ChainLimitExecute`],
    /// [`SubmitCopyPlan::CopiesDisabled`]). Also a seed load whose copy the
    /// submit disallowed, with the seed's own description
    /// ([`DecisionRecord::with_seed_copy_refused`]).
    ChainLimitExecute {
        ids: DecisionIds,
        record: DecisionRecord,
        /// The equivalent that could have been copied (Explain names it).
        source_table: String,
    },
}

impl SubmitOutcome {
    pub fn execution_decision_id(&self) -> &str {
        match self {
            Self::Skip {
                execution_decision_id,
                ..
            } => execution_decision_id,
            Self::Execute { ids, .. }
            | Self::Copy { ids, .. }
            | Self::ChainLimitExecute { ids, .. } => &ids.execution_decision_id,
        }
    }

    /// The ids minted for an outcome the client confirms; `None` for a Skip.
    pub fn ids(&self) -> Option<&DecisionIds> {
        match self {
            Self::Skip { .. } => None,
            Self::Execute { ids, .. }
            | Self::Copy { ids, .. }
            | Self::ChainLimitExecute { ids, .. } => Some(ids),
        }
    }

    pub fn record(&self) -> &DecisionRecord {
        match self {
            Self::Skip { record, .. }
            | Self::Execute { record, .. }
            | Self::Copy { record, .. }
            | Self::ChainLimitExecute { record, .. } => record,
        }
    }

    /// The prior execution this decision was made against, recorded as the
    /// Explain freshness anchor (ADR 0005). Copies match no prior execution.
    pub fn matched_execution(&self) -> Option<&ExecutionRow> {
        match self {
            Self::Skip {
                matched_execution, ..
            } => Some(matched_execution),
            Self::Execute {
                matched_execution, ..
            } => matched_execution.as_ref(),
            Self::Copy { .. } | Self::ChainLimitExecute { .. } => None,
        }
    }

    /// The exact execution the plan selected for an unanchored Snowflake FULL
    /// copy into an absent target. Capture follows that execution's provenance.
    pub(crate) fn explain_copy_source_id(&self, req: &qc::SubmitEnrichedSqlRequest) -> Option<i64> {
        let Self::Copy { copy, record, .. } = self else {
            return None;
        };
        (Warehouse::from_dialect(&req.dialect) == Warehouse::Snowflake
            && req.execution_type == ModelExecutionType::Full as i32
            && own_target_absent(req)
            && record.matched_execution_id.is_none())
        .then_some(copy.source_execution_id)
    }
}

/// What a SQL submit's capture persists for `dbt state explain` (ADR 0005),
/// in the decision's own resolved naming: Explain re-derives its tree from
/// exactly the evidence the decision used.
#[derive(Debug, Clone, PartialEq)]
pub struct ExplainEvidence {
    /// Submit instant for Explain display only; never freshness evidence.
    pub display_submitted_at_ms: Option<i64>,
    pub template_comparison: Option<crate::explain::TemplateComparison>,
    pub table_namespace: Option<String>,
    pub target_table: Option<String>,
    pub default_schema: Option<String>,
    /// The decision-time inputs with their resolved producers (ADR 0007);
    /// the submitted inputs when the decision recorded none (a copy), less a
    /// store_failures test's own audit relation, as the decision reads them
    /// (#88, #123).
    pub input_tables: Vec<crate::store::InputTable>,
    pub query_dependencies: Vec<String>,
    /// Whether a view's SQL reads a relation (#117): client 2.0.11 reports
    /// no upstreams for a view, so Explain words its freshness from it.
    pub reads_relation: Option<bool>,
    /// The inputs the decision judged its anchor with, when that anchor is a
    /// client-requested copy, which records none of its own
    /// ([`judge_registered_copy`], #271). `None` for every other anchor.
    pub anchor_input_tables: Option<Vec<crate::store::InputTable>>,
}

impl ExplainEvidence {
    /// `req` is the resolved submit `evidence` was decided on.
    fn of(
        req: &qc::SubmitEnrichedSqlRequest,
        evidence: &ExecutionEvidence,
        outcome: &SubmitOutcome,
    ) -> Self {
        let warehouse = Warehouse::from_dialect(&req.dialect);
        let record = outcome.record();
        let input_tables = if record.reason
            == decision::DecisionReason::NoReuseCandidate(
                decision::NoCandidate::ResolutionContextChanged,
            ) {
            // These are resolved SQL bindings, not guessed freshness metadata.
            // A context-only rebuild explains the changed binding as ignored;
            // its pending execution still retains the original request evidence.
            req.tables
                .iter()
                .filter(|t| Some(&t.name) == req.target_table.as_ref())
                .map(|t| crate::store::InputTable::at(&t.name, t.last_modified_epoch))
                .chain(
                    warehouse
                        .resolved_input(req)
                        .map(|name| crate::store::InputTable::at(&name, None)),
                )
                .collect()
        } else if record.input_tables.is_empty() {
            execution::sql_inputs(&execution::sql_execution(req))
        } else {
            record.input_tables.clone()
        };
        Self {
            display_submitted_at_ms: evidence.display_submitted_at_ms,
            template_comparison: warehouse
                .template_comparison(req, evidence.node_sql_hash.as_deref().unwrap_or_default())
                .or_else(|| {
                    // A reuse of volatile SQL by its unrendered code (#206,
                    // maintainer decision 1 on #201) is explained by that
                    // comparison (`explain_volatile_cells.jsonl` entry 198).
                    // So is a Snowflake data test's reuse under
                    // `compare_unrendered_code` with its unchanged unrendered
                    // body (#200, `data_test_history.jsonl` F39, F67, F84,
                    // `data_test_history_probes.jsonl` P59), even when its
                    // rendered SQL also matches. Every other Snowflake
                    // decision keeps its tree.
                    (matches!(outcome, SubmitOutcome::Skip { .. })
                        && (crate::reuse_candidate::volatile_sql_compared_by_unrendered_code(req)
                            || unrendered_data_test_reuse(req, outcome)))
                    .then(|| {
                        crate::explain::TemplateComparison::unrendered(
                            req.dbt_node_state.as_ref(),
                            evidence.node_sql_hash.as_deref().unwrap_or_default(),
                        )
                    })
                }),
            table_namespace: req.table_namespace.clone(),
            target_table: req.target_table.clone(),
            default_schema: req.default_schema.clone(),
            input_tables,
            query_dependencies: req
                .query_dependencies
                .iter()
                .map(|d| d.name.clone())
                .collect(),
            reads_relation: (req.execution_type == ModelExecutionType::View as i32)
                .then_some(evidence.sql_reads_relation)
                .flatten(),
            anchor_input_tables: None,
        }
    }
}

/// Whether `outcome` reuses, for a data test of a Warehouse that keys
/// data-test history (Snowflake, #200) compared by its unrendered code, a
/// run with the submit's unrendered body: hosted explains that reuse by the
/// unrendered code. A reuse of a run with another body is uncaptured.
fn unrendered_data_test_reuse(req: &qc::SubmitEnrichedSqlRequest, outcome: &SubmitOutcome) -> bool {
    let body = decision::node_body_hash_of(req);
    req.execution_type == ModelExecutionType::DbtDataTest as i32
        && req.compare_unrendered_code
        && Warehouse::from_dialect(&req.dialect).keys_data_test_history()
        && body.as_deref().is_some_and(|b| !b.is_empty())
        && outcome
            .matched_execution()
            .is_some_and(|run| run.node_body_hash == body)
}

/// A decided SQL submit with the Explain evidence its capture persists.
#[derive(Debug, Clone)]
pub struct ExplainedOutcome {
    pub outcome: SubmitOutcome,
    pub explain: ExplainEvidence,
    /// The values Volatile evaluation rendered for this decision, returned in
    /// `transformed_nodes_by_query` and persisted for Explain only (ADR 0005,
    /// "Amended by #67"). Rendered after the decision is made, so they never
    /// enter identity, fingerprints, Upstream producers or Reuse
    /// qualification. `None` when nothing was rendered.
    pub rendered: Option<crate::volatile_evaluation::Rendered>,
    /// Evidence for a rendering cell after Reuse qualification refused a build.
    rerun_evidence: crate::reuse_candidate::RerunEvidence,
    /// The captured form of that refused rerun, when its Warehouse
    /// establishes one (`Warehouse::volatile_rerun_form`, #211). `None`
    /// once the decision is anything but a refusal for volatile SQL alone.
    pub rerun_form: Option<crate::volatile_evaluation::RerunForm>,
}

/// Decide a `SubmitEnrichedSQL` submission (models, snapshots, data tests...).
/// `now_ms` is the server clock (Unix ms) the build age is measured against.
pub async fn submit_sql(
    store: &Store,
    org_id: &str,
    req: &qc::SubmitEnrichedSqlRequest,
    now_ms: i64,
) -> sqlx::Result<SubmitOutcome> {
    let sources = crate::volatile_evaluation::Sources::system(now_ms.saturating_mul(1000));
    Ok(submit_sql_explained(store, org_id, None, req, &sources)
        .await?
        .outcome)
}

/// [`submit_sql`], with the decision's [`ExplainEvidence`] and the values
/// its Volatile evaluation rendered from `sources`. The build age is
/// measured on the same clock (`sources.now_micros`). A pending row it
/// writes names `principal`.
pub async fn submit_sql_explained(
    store: &Store,
    org_id: &str,
    principal: Option<&PrincipalId>,
    req: &qc::SubmitEnrichedSqlRequest,
    sources: &crate::volatile_evaluation::Sources,
) -> sqlx::Result<ExplainedOutcome> {
    record_node_state(
        store,
        org_id,
        req.dbt_node_state.as_ref(),
        req.target_table.as_deref(),
    )
    .await;
    let now_ms = sources.now_micros.div_euclid(1000);
    let mut decided = decide_sql(store, org_id, principal, req, now_ms, Mode::Ordinary)
        .await?
        .expect("an ordinary submit is always decided");
    // Volatile evaluation, once decided: a build, a reuse or a Result copy,
    // in the cells the Warehouse was captured rendering in. The chain-limit
    // build has no capture.
    let decision = match &decided.outcome {
        SubmitOutcome::Execute { record, .. } => Some(
            if record.reason
                == decision::DecisionReason::NoReuseCandidate(
                    decision::NoCandidate::FailedReuseQualification,
                )
                && reuse_candidate::refuses_volatile_sql_alone(req)
            {
                crate::volatile_evaluation::Decided::RefusedVolatileSql {
                    rerun: decided.rerun_evidence,
                    form: decided.rerun_form,
                }
            } else {
                crate::volatile_evaluation::Decided::Build(record.reason)
            },
        ),
        SubmitOutcome::Skip { .. } => Some(crate::volatile_evaluation::Decided::Reuse),
        SubmitOutcome::Copy { .. } => Some(crate::volatile_evaluation::Decided::Copy {
            target_exists: !own_target_absent(req),
        }),
        SubmitOutcome::ChainLimitExecute { .. } => None,
    };
    if !matches!(
        decision,
        Some(crate::volatile_evaluation::Decided::RefusedVolatileSql { .. })
    ) {
        decided.rerun_form = None;
    }
    decided.rendered = decision.and_then(|outcome| {
        crate::volatile_evaluation::evaluate(
            req,
            Warehouse::from_dialect(&req.dialect).volatile_rules(),
            outcome,
            sources,
        )
    });
    Ok(decided)
}

/// Decide a `SubmitEnrichedSQLSpeculative` submission (#103). A speculative
/// request carries whatever upstream epochs the client had already fetched,
/// so only a decision that needs no table evidence at all is made on it: a
/// data test with no Target relation and no reported tables, which the
/// ordinary submit would SKIP. That Skip is returned exactly as the ordinary
/// submit would return it, and its node state is recorded as the ordinary
/// submit records it, because the client sends no ordinary submit after it.
/// Every other submission returns `None` (`undecided`) without writing
/// anything; the client then sends the ordinary submit.
pub async fn speculative_sql(
    store: &Store,
    org_id: &str,
    req: &qc::SubmitEnrichedSqlRequest,
    now_ms: i64,
) -> sqlx::Result<Option<SubmitOutcome>> {
    Ok(speculative_sql_explained(store, org_id, None, req, now_ms)
        .await?
        .map(|decided| decided.outcome))
}

/// [`speculative_sql`], with the decision's [`ExplainEvidence`].
pub async fn speculative_sql_explained(
    store: &Store,
    org_id: &str,
    principal: Option<&PrincipalId>,
    req: &qc::SubmitEnrichedSqlRequest,
    now_ms: i64,
) -> sqlx::Result<Option<ExplainedOutcome>> {
    // Invalid explicit template evidence must not gain a speculative SKIP
    // that the ordinary adapter rejects. Malformed speculative status policy
    // is uncharacterized; retain the conservative undecided fallback.
    let warehouse = Warehouse::from_dialect(&req.dialect);
    if warehouse.invalid_template_signature(req) || warehouse.invalid_dependency_definition(req) {
        return Ok(None);
    }
    let needs_no_table_evidence = req.execution_type == ModelExecutionType::DbtDataTest as i32
        && req.target_table.as_deref().is_none_or(str::is_empty)
        && req.tables.is_empty();
    if !needs_no_table_evidence {
        return Ok(None);
    }
    let outcome = decide_sql(store, org_id, principal, req, now_ms, Mode::SkipOnly).await?;
    if outcome.is_some() {
        record_node_state(
            store,
            org_id,
            req.dbt_node_state.as_ref(),
            req.target_table.as_deref(),
        )
        .await;
    }
    Ok(outcome)
}

/// Which outcomes a SQL decision may settle on.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// Every outcome (the ordinary submit).
    Ordinary,
    /// Only a Skip; any other outcome is abandoned, before anything is
    /// written, at the first point the decision can no longer be a Skip.
    SkipOnly,
}

/// The SQL decision shared by the ordinary and the speculative submit.
/// `None` only under [`Mode::SkipOnly`], for a decision that is not a Skip.
async fn decide_sql(
    store: &Store,
    org_id: &str,
    principal: Option<&PrincipalId>,
    req: &qc::SubmitEnrichedSqlRequest,
    now_ms: i64,
    mode: Mode,
) -> sqlx::Result<Option<ExplainedOutcome>> {
    let mut evidence = ExecutionEvidence::sql_submit(org_id, req);
    evidence.principal = principal.cloned();
    evidence.display_submitted_at_ms =
        Warehouse::from_dialect(&req.dialect).explain_submit_clock(now_ms);
    let req = Warehouse::from_dialect(&req.dialect).resolve_submit(req);
    let req = req.as_ref();
    resolve_producers(store, &mut evidence).await?;
    crate::data_test_history::read_through_copies(store, req, &mut evidence).await?;
    let mut selection = select_sql(store, org_id, req, &evidence).await?;
    let judged_copy =
        revalidate_copy_candidate(store, org_id, req, &evidence, &mut selection).await?;
    judge_changed_rerun(store, req, &evidence, &mut selection).await?;
    if let Some(candidate) = selection.candidate.as_ref() {
        note_other_suppliers(store, org_id, candidate, &mut evidence.input_tables).await?;
    }
    let rerun_evidence = selection.rerun_evidence;
    // Only a refusal at Reuse qualification can have a captured rerun form,
    // so nothing else pays for the Warehouse's checks (#211).
    let rerun_form = selection
        .unqualified
        .as_ref()
        .filter(|_| {
            selection.why_no_candidate == Some(decision::NoCandidate::FailedReuseQualification)
        })
        .and_then(|refused| {
            Warehouse::from_dialect(&req.dialect).volatile_rerun_form(req, &evidence, refused)
        });
    let outcome =
        decide_resolved_sql(store, org_id, req, &evidence, selection, now_ms, mode).await?;
    Ok(outcome.map(|outcome| ExplainedOutcome {
        explain: ExplainEvidence {
            anchor_input_tables: judged_copy
                .filter(|copy| outcome.record().matched_execution_id == Some(copy.id))
                .map(|copy| copy.inputs),
            ..ExplainEvidence::of(req, &evidence, &outcome)
        },
        outcome,
        rendered: None,
        rerun_evidence,
        rerun_form,
    }))
}

/// [`decide_sql`] for the resolved submit and its reuse candidate
/// `selection`, once its inputs' producers are resolved.
async fn decide_resolved_sql(
    store: &Store,
    org_id: &str,
    req: &qc::SubmitEnrichedSqlRequest,
    evidence: &ExecutionEvidence,
    selection: reuse_candidate::Selection,
    now_ms: i64,
    mode: Mode,
) -> sqlx::Result<Option<SubmitOutcome>> {
    // Without a reuse candidate the decision never skips
    // (decision_proptest::no_match_always_executes), and the Result copy
    // fallback below would write a pending row.
    if mode == Mode::SkipOnly && selection.candidate.is_none() {
        return Ok(None);
    }

    // Precedence: with no reuse candidate, a Result copy of an equivalent
    // overrides the ordinary verdict. Not when the target's own table was
    // modified after its build: hosted rebuilds it (VERIFIED LIVE 2026-11-10,
    // lag_copy_candidates `ome`).
    let copy_considered = selection.candidate.is_none()
        && selection.why_no_candidate != Some(decision::NoCandidate::OwnTargetModified);
    let freshness = Freshness {
        sql_reads_relation: evidence.sql_reads_relation,
        target_table: req.target_table.as_deref(),
        stale_upstream_policy: decision::StaleUpstreamPolicy::from_i32(req.stale_upstream_policy),
        tolerance_ms: req.freshness_tolerance_seconds.max(0).saturating_mul(1000),
        now_ms,
        own_target_absent: own_target_absent(req),
    };
    let mut refused_copy = None;
    if copy_considered {
        match result_copy_fallback(
            store,
            org_id,
            req,
            evidence,
            &freshness,
            (None, selection.rejected.as_ref()),
        )
        .await?
        {
            CopyFallback::Decided(outcome) => return Ok(Some(*outcome)),
            CopyFallback::Refused {
                clone_rejection_reason,
                ..
            } => refused_copy = Some(clone_rejection_reason),
            CopyFallback::Ordinary => {}
        }
    }
    let (mut record, candidate) = decide(evidence, &selection, &freshness);
    if mode == Mode::SkipOnly && record.class != DecisionKind::Skip {
        return Ok(None);
    }
    let candidate = candidate.cloned();
    // The target's own reuse candidate must rebuild for freshness, but an
    // equivalent under another name may still be reusable for this submit
    // (VERIFIED LIVE 2026-11-10, lag_copy_candidates `fe`, `st`, `wba`; not
    // when the equivalent is itself stale, `esb`). A submit the Warehouse
    // rules do not copy reports the equivalent in its codes and records the
    // equivalent's build age, which its Explain tree's Lag tolerance line
    // reports (VERIFIED LIVE 2026-11-11, explain_freshness_cells.jsonl
    // `fd_sn`; crafted, explain_rebuild_tolerance_line.jsonl `s2`, `i2`).
    if let (Some(own), true) = (&candidate, rebuilds_for_freshness(&record)) {
        match result_copy_fallback(
            store,
            org_id,
            req,
            evidence,
            &freshness,
            (Some(own), Some(own)),
        )
        .await?
        {
            CopyFallback::Decided(outcome) => {
                log_decision(evidence, outcome.record(), true, &req.labels);
                return Ok(Some(*outcome));
            }
            // Captured for a data-only rebuild; an Upstream producer change
            // keeps the ordinary codes (uncaptured).
            CopyFallback::Refused {
                clone_rejection_reason,
                equivalent_build_age_ms,
            } if record.reason == decision::DecisionReason::UpstreamOutdated => {
                refused_copy = Some(clone_rejection_reason);
                record.build_age_ms = equivalent_build_age_ms;
            }
            CopyFallback::Refused { .. } | CopyFallback::Ordinary => {}
        }
    }
    // An older match of the target is reported ahead of a refused copy's
    // equivalent under another name (VERIFIED LIVE 2026-11-11,
    // explain_freshness_cells.jsonl `fr_*`: incrementals and a snapshot
    // reverted to an older build's logic, with same-logic nodes elsewhere,
    // are answered LATEST_QUERY_HASH_NOT_MATCH / TARGET_TABLE_MATCH). A
    // refused copy otherwise reports its equivalent where a copy would have
    // been answered.
    let binding_change = record.reason
        == decision::DecisionReason::NoReuseCandidate(decision::NoCandidate::InputBindingChanged);
    if binding_change {
        record.build_age_ms = selection
            .unmatched
            .as_ref()
            .and_then(|row| Warehouse::from_dialect(&row.dialect).build_time_ms(row))
            .map(|built| now_ms.saturating_sub(built));
    }
    let older = older_match(store, evidence, &freshness, &record, |row| {
        reuse_candidate::older_target_build_matches(req, evidence, row)
    })
    .await?;
    let mut candidate = candidate;
    let record = match (older, refused_copy) {
        (Some((reuse, build_age_ms, older)), _) => {
            let mut record = record.with_older_match(reuse, build_age_ms);
            if binding_change {
                record.matched_execution_id = Some(older.id);
                candidate = Some(older);
            }
            record
        }
        (None, Some(clone_rejection_reason)) => record.with_refused_copy(clone_rejection_reason),
        (None, None) => record,
    };
    let scope = diagnostics::Scope {
        org_id,
        req,
        evidence,
        selection: &selection,
        freshness: &freshness,
    };
    let diagnostics::Diagnosed {
        record,
        other_target,
        direct_reference,
    } = diagnostics::decorate(store, &scope, record, candidate.is_some()).await?;
    if let Some(reference) = other_target {
        let ids = DecisionIds::mint();
        write_pending(store, evidence, &ids).await?;
        return Ok(Some(SubmitOutcome::ChainLimitExecute {
            ids,
            record,
            source_table: reference.source_name,
        }));
    }
    log_decision(evidence, &record, candidate.is_some(), &req.labels);
    // A rebuild refused at Reuse qualification is explained against the
    // build it refused, with that build's age at the submit, which dates the
    // upstream listing's `last updated` lines (#205, #206,
    // `explain_volatile_cells.jsonl` entries 189, 195 and 199). Explain only.
    let mut record = record;
    if let (None, Some(row)) = (record.build_age_ms, &selection.unqualified) {
        record.build_age_ms = Warehouse::from_dialect(&row.dialect)
            .build_time_ms(row)
            .map(|built| now_ms.saturating_sub(built));
    }
    let producer_revision = selection
        .producer_revision
        .filter(|_| record.class == DecisionKind::Build);
    let (record, candidate) = anchor_rejected(
        record,
        candidate,
        selection
            .rejected
            .or(selection.type_changed)
            .or(selection.unqualified),
    );
    let record = record.with_unmatched_build(selection.unmatched.as_ref());
    let mut revised_evidence = std::borrow::Cow::Borrowed(evidence);
    if let Some(revision) = producer_revision {
        revised_evidence.to_mut().producer_revision = Some(revision);
    }
    let mut outcome = settle(store, &revised_evidence, record, candidate).await?;
    if req.execution_type == ModelExecutionType::Merge as i32 {
        if let (
            Some(reference),
            SubmitOutcome::Execute {
                refused_copy_source,
                ..
            },
        ) = (direct_reference, &mut outcome)
        {
            *refused_copy_source = Some(reference.source_name);
        }
    }
    Ok(Some(outcome))
}

/// A model's rebuild refused at Reuse qualification after its Target
/// relation or sole input changed stands only when its Warehouse
/// establishes it from the current State of that input (#213). Otherwise
/// nothing is established about the rerun. An established External
/// modification of the input also gives the rebuild a producer revision.
async fn judge_changed_rerun(
    store: &Store,
    req: &qc::SubmitEnrichedSqlRequest,
    evidence: &ExecutionEvidence,
    selection: &mut reuse_candidate::Selection,
) -> sqlx::Result<()> {
    if !selection.rerun_evidence.is_changed() {
        return Ok(());
    }
    let changed = selection.unqualified.as_ref().and_then(|refused| {
        Warehouse::from_dialect(&req.dialect).changed_volatile_rerun(
            req,
            selection.rerun_evidence,
            refused,
            &evidence.input_tables,
        )
    });
    let Some(changed) = changed else {
        selection.rerun_evidence = reuse_candidate::RerunEvidence::Unverified;
        return Ok(());
    };
    let built = store
        .current_delta_state_without_pending_writes(
            &evidence.org_id,
            changed.input(),
            evidence.table_namespace.as_deref(),
            &evidence.dialect,
        )
        .await?;
    let judged = changed.judge(built.as_ref());
    selection.rerun_evidence = judged.rerun;
    selection.producer_revision = judged.producer_revision.or(selection.producer_revision);
    Ok(())
}

/// A rebuild whose latest build had the workload's identity but whose own
/// target was missing or modified keeps that build as its Explain anchor; so
/// does a rebuild whose latest build had the identity under another
/// execution type (#83), and a model's rebuild refused at Reuse
/// qualification (#205, #206).
fn anchor_rejected(
    mut record: DecisionRecord,
    candidate: Option<ExecutionRow>,
    rejected: Option<ExecutionRow>,
) -> (DecisionRecord, Option<ExecutionRow>) {
    match (candidate, rejected) {
        (None, Some(row)) if record.class == DecisionKind::Build => {
            record.matched_execution_id = Some(row.id);
            (record, Some(row))
        }
        (candidate, _) => (record, candidate),
    }
}

/// A rebuild the reuse candidate's freshness required (not its identity).
fn rebuilds_for_freshness(record: &DecisionRecord) -> bool {
    record.class == DecisionKind::Build
        && matches!(
            record.reason,
            decision::DecisionReason::UpstreamOutdated
                | decision::DecisionReason::UpstreamQueryChanged
        )
}

/// The decision context for judging `build` as the reuse candidate: the
/// submit's inputs and freshness parameters, with `build`'s age on the
/// server clock (ADR 0007: the ConfirmExecution epoch where epochs are
/// wall-clock milliseconds, the confirmation's receipt on DuckDB).
fn context<'a>(
    evidence: &'a ExecutionEvidence,
    selection: &Selection,
    freshness: &Freshness<'a>,
    build: Option<&ExecutionRow>,
) -> SubmitContext<'a> {
    let build_age_ms = build.and_then(|c| {
        Warehouse::from_dialect(&evidence.dialect)
            .build_time_ms(c)
            .map(|built| freshness.now_ms.saturating_sub(built))
    });
    SubmitContext {
        execution_type: evidence.execution_type,
        input_tables: &evidence.input_tables,
        sql_reads_relation: freshness.sql_reads_relation,
        target_table: freshness.target_table,
        stale_upstream_policy: freshness.stale_upstream_policy,
        target_has_prior_build: selection.target_has_prior_build,
        why_no_candidate: selection.why_no_candidate,
        tolerance_ms: freshness.tolerance_ms,
        build_age_ms,
        own_target_absent: freshness.own_target_absent,
    }
}

/// The ordinary decision against the selected reuse candidate. A rebuild of
/// an absent own target reports the target-table codes when the latest build
/// it rejected would otherwise be reusable for this submit.
fn decide<'s>(
    evidence: &ExecutionEvidence,
    selection: &'s Selection,
    freshness: &Freshness<'_>,
) -> (DecisionRecord, Option<&'s ExecutionRow>) {
    let candidate = selection.candidate.as_ref();
    let ctx = context(evidence, selection, freshness, candidate);
    let mut record = DecisionRecord::decided(&ctx, candidate);
    if let Some(rejected) = &selection.rejected {
        let ctx = context(evidence, selection, freshness, Some(rejected));
        if decision::reusable(&ctx, rejected).is_some() {
            record = record.with_absent_target_match();
        }
        // Hosted #150: with both a modified Target and an independently
        // advanced source, Databricks MICRO reports the generic rebuild text.
        // Only decorate the description: qualification, freshness, reason and
        // Explain's anchor remain unchanged. `rejected` already passed strict
        // identity and reuse qualification before own-target rejection; copies
        // are outside this captured ordinary-build cell.
        if Warehouse::from_dialect(&evidence.dialect)
            .modified_target_uses_upstream_description(evidence.execution_type)
            && rejected.clone_source_table.is_none()
            && evidence.node_sql_hash.is_some()
            && rejected.node_sql_hash == evidence.node_sql_hash
            && record.reason
                == decision::DecisionReason::NoReuseCandidate(
                    decision::NoCandidate::OwnTargetModified,
                )
            && ctx.tolerance_ms == 0
            && ctx.stale_upstream_policy == decision::StaleUpstreamPolicy::Any
            && rejected.last_modified_epoch.is_some_and(|recorded| {
                recorded > 0
                    && evidence.input_tables.iter().any(|input| {
                        Some(input.name.as_str()) == ctx.target_table
                            && input
                                .last_modified_epoch
                                .is_some_and(|current| current > recorded)
                    })
            })
        {
            let upstreams = decision::upstream_freshness(&ctx, rejected).upstreams;
            if upstreams.iter().all(|input| {
                !input.unprovable
                    && !input.producer_changed
                    && input.anchor_epoch > 0
                    && input.current_epoch.is_some_and(|current| current > 0)
            }) && upstreams.iter().any(|input| {
                input.drifted
                    && input.anchor_epoch > 0
                    && input
                        .current_epoch
                        .is_some_and(|current| current > input.anchor_epoch)
            }) {
                record.description = decision::DESC_EXECUTE.into();
            }
        }
    }
    (record, candidate)
}

/// When a rebuild's target had an OLDER build (overwritten since) with the
/// workload's identity that would still be reusable for this submit: how
/// that build would be reused, and its age. Hosted reports it
/// (LATEST_QUERY_HASH_NOT_MATCH / TARGET_TABLE_MATCH, `is_stale` as that
/// build would be reused, [`DecisionRecord::with_older_match`]). Only the
/// newest such build is judged. First builds, absent targets and own-target
/// edits have none.
async fn older_match(
    store: &Store,
    evidence: &ExecutionEvidence,
    freshness: &Freshness<'_>,
    record: &DecisionRecord,
    matches: impl Fn(&ExecutionRow) -> bool,
) -> sqlx::Result<Option<(decision::Reuse, Option<i64>, ExecutionRow)>> {
    use decision::{DecisionReason as R, NoCandidate as N};
    let applies = record.class == DecisionKind::Build
        && !freshness.own_target_absent
        && matches!(
            record.reason,
            R::UpstreamOutdated
                | R::UpstreamQueryChanged
                | R::DependencySetChanged
                | R::NoReuseCandidate(
                    N::IdentityMismatch
                        | N::UpstreamNamesChanged
                        | N::CopyLogicMismatch
                        | N::InputBindingChanged
                )
        );
    if !applies {
        return Ok(None);
    }
    let history = store
        .target_history(
            &evidence.org_id,
            &evidence.target_table,
            execution::non_blank_namespace(evidence.table_namespace.as_deref()),
            &evidence.dialect,
        )
        .await?;
    let Some(older) = history.into_iter().skip(1).find(|row| matches(row)) else {
        return Ok(None);
    };
    let Ok(older) = older.into_checked(false) else {
        return Ok(None);
    };
    let selection = Selection::of_candidate(older.clone());
    let ctx = context(evidence, &selection, freshness, Some(&older));
    let age = ctx.build_age_ms;
    Ok(decision::reusable(&ctx, &older).map(|reuse| (reuse, age, older)))
}

/// Record, on each input the evidence read, which build in State history
/// produced it (ADR 0007): the input relation's current physical state in the
/// same organization, warehouse family and connection namespace, when the read
/// is not later than that build. The node's own target is not an upstream.
pub(crate) async fn resolve_producers(
    store: &Store,
    evidence: &mut ExecutionEvidence,
) -> sqlx::Result<()> {
    let names: Vec<String> = evidence
        .input_tables
        .iter()
        .filter(|t| t.name != evidence.target_table)
        .map(|t| t.name.clone())
        .collect();
    let builds = store
        .current_target_states(
            &evidence.org_id,
            &names,
            execution::non_blank_namespace(evidence.table_namespace.as_deref()),
            &evidence.dialect,
        )
        .await?;
    let target = evidence.target_table.clone();
    let read_seq = store.write_seq(&evidence.org_id).await?;
    let namespace = execution::non_blank_namespace(evidence.table_namespace.as_deref());
    for input in evidence
        .input_tables
        .iter_mut()
        .filter(|t| t.name != target)
    {
        let build = builds.get(&input.name);
        if Warehouse::from_dialect(&evidence.dialect).epochs_order_writes() {
            // Each committed write takes the next ordinal: the write at
            // exactly the ordinal read is its producer, whatever came after,
            // and no pending or later write supplied it (#271).
            input.producer = match (build, input.last_modified_epoch) {
                (Some(current), Some(read)) if current.last_modified_epoch == Some(read) => {
                    Producer::Build(current.producer_identity())
                }
                (Some(_), Some(read)) => {
                    let writes = store
                        .writes_read_at(
                            &evidence.org_id,
                            &input.name,
                            namespace,
                            &evidence.dialect,
                            read,
                            Some(read),
                        )
                        .await?;
                    one_logic(&writes.at)
                }
                _ => Producer::NoBuild,
            };
            input.held = HeldRows::Unrecorded;
            input.read_seq = None;
            input.pending_builds.clear();
            continue;
        }
        input.producer = Producer::of(build, input.last_modified_epoch);
        let pending = store
            .pending_writes_to(
                &evidence.org_id,
                &input.name,
                execution::non_blank_namespace(evidence.table_namespace.as_deref()),
                &evidence.dialect,
            )
            .await?;
        input.read_seq = Some(read_seq);
        input.pending_builds = pending.builds;
        // Which rows it holds, by the one overlap rule for a relation
        // (`Store::rows_unknown`, #271).
        input.held = match build {
            Some(build) if matches!(input.producer, Producer::Build(_)) => {
                held_by(store, &evidence.org_id, build).await?
            }
            Some(build) if store.rows_unknown(&evidence.org_id, build).await? => HeldRows::Unknown,
            None if pending.copy => HeldRows::Unknown,
            _ => HeldRows::NoWrite,
        };
    }
    evidence.inputs_without_state = names
        .into_iter()
        .filter(|name| !builds.contains_key(name))
        .collect();
    Ok(())
}

/// The producer `writes`, all at one ordinal, share: none without any, and
/// unknown when they differ.
fn one_logic(writes: &[ExecutionRow]) -> Producer {
    let mut logics = writes.iter().map(ExecutionRow::producer_identity);
    match logics.next() {
        None => Producer::NoBuild,
        Some(first) if logics.all(|other| other == first) => Producer::Build(first),
        Some(_) => Producer::Unknown,
    }
}

/// Which recorded execution's rows `current`, a relation's current state,
/// holds (#271): unknown when the relation may hold other rows
/// ([`Store::rows_unknown`]); else its own for a build, and for a copy the
/// build it was copied from ([`Store::held_build`]), or the copy's own when
/// that build is unknown.
pub(crate) async fn held_by(
    store: &Store,
    org_id: &str,
    current: &ExecutionRow,
) -> sqlx::Result<HeldRows> {
    if store.rows_unknown(org_id, current).await? {
        return Ok(HeldRows::Unknown);
    }
    if current.clone_source_table.is_none() {
        return Ok(HeldRows::Of(current.id));
    }
    let held = store.held_build(org_id, current.clone()).await?;
    Ok(HeldRows::Of(held.map_or(current.id, |held| held.id)))
}

/// Whether `row` holds the rows of a known build: itself, or for a copy
/// the build it was copied from, with no write to that build's relation
/// between the build and the copy ([`Store::held_build`], #271).
async fn holds_its_build(store: &Store, org_id: &str, row: &ExecutionRow) -> sqlx::Result<bool> {
    Ok(row.clone_source_table.is_none() || store.held_build(org_id, row.clone()).await?.is_some())
}

/// Note on each of `inputs` the other writes, known now, that may have
/// supplied `reader`'s recorded read of it ([`Store::other_suppliers`],
/// #271): a write recorded after the read was recorded, or ordered after
/// the write the read was recorded as, can still have been what it read.
/// Not on a Warehouse whose epochs identify their writer.
async fn note_other_suppliers(
    store: &Store,
    org_id: &str,
    reader: &ExecutionRow,
    inputs: &mut [crate::store::InputTable],
) -> sqlx::Result<()> {
    let warehouse = Warehouse::from_dialect(&reader.dialect);
    for input in inputs.iter_mut() {
        input.other_suppliers.clear();
        if warehouse.epochs_order_writes() {
            continue;
        }
        let key = Warehouse::physical_scope_key(&reader.dialect, &input.name);
        let recorded = reader
            .input_tables
            .iter()
            .find(|t| Warehouse::physical_scope_key(&reader.dialect, &t.name) == key);
        let Some(recorded) = recorded else {
            continue;
        };
        let HeldRows::Of(held) = recorded.held else {
            continue;
        };
        input.other_suppliers = store
            .other_suppliers(
                org_id,
                &reader.dialect,
                execution::non_blank_namespace(reader.table_namespace.as_deref()),
                recorded,
                held,
                reader.last_modified_epoch,
            )
            .await?;
    }
    Ok(())
}

/// The submit's inputs with their Stand-ins
/// ([`crate::stand_in::input_reads`]), each noted with the other writes
/// that may have supplied `held`'s recorded read of it
/// ([`note_other_suppliers`], #271).
async fn noted_reads(
    store: &Store,
    org_id: &str,
    evidence: &ExecutionEvidence,
    held: Option<&ExecutionRow>,
) -> sqlx::Result<Vec<crate::stand_in::InputRead>> {
    let mut reads = crate::stand_in::input_reads(store, evidence).await?;
    if let Some(held) = held {
        note_reads(store, org_id, held, &mut reads).await?;
    }
    Ok(reads)
}

/// [`note_other_suppliers`] for each read and its Stand-in against `held`.
async fn note_reads(
    store: &Store,
    org_id: &str,
    held: &ExecutionRow,
    reads: &mut [crate::stand_in::InputRead],
) -> sqlx::Result<()> {
    for read in reads {
        note_other_suppliers(store, org_id, held, std::slice::from_mut(&mut read.input)).await?;
        if let Some(stand_in) = read.stand_in.as_mut() {
            note_other_suppliers(store, org_id, held, std::slice::from_mut(stand_in)).await?;
        }
    }
    Ok(())
}

/// Refuse the reuse candidate at Reuse qualification when its Target
/// relation may hold other rows ([`Store::rows_unknown`], #271): it is
/// current by its epoch, but another write may have replaced its rows.
async fn refuse_if_rows_unknown(
    store: &Store,
    org_id: &str,
    selection: &mut reuse_candidate::Selection,
) -> sqlx::Result<bool> {
    let Some(candidate) = selection.candidate.as_ref() else {
        return Ok(false);
    };
    let refused = store.rows_unknown(org_id, candidate).await?;
    if refused {
        selection.refuse_unproven_copy();
    }
    Ok(refused)
}

/// Whether `req` sends a Target relation that its reported tables do not
/// include: the table does not exist.
fn own_target_absent(req: &qc::SubmitEnrichedSqlRequest) -> bool {
    req.target_table
        .as_deref()
        .is_some_and(|t| !req.tables.iter().any(|x| x.name == t))
}

/// The freshness parameters of one submission, distilled at the boundary.
struct Freshness<'a> {
    sql_reads_relation: Option<bool>,
    target_table: Option<&'a str>,
    stale_upstream_policy: decision::StaleUpstreamPolicy,
    tolerance_ms: i64,
    now_ms: i64,
    /// The submit does not report the node's own target.
    own_target_absent: bool,
}

/// Decide a `SubmitValues` (seed) submission. Seeds have no Lag tolerance and
/// always use the ANY stale-upstream policy. A seed without a reuse
/// candidate may be copied from its load under another name where the
/// Warehouse rules admit it (Snowflake, #91; [`seed_copy_fallback`]). A
/// pending row it writes names `principal`.
pub async fn submit_values(
    store: &Store,
    org_id: &str,
    principal: Option<&PrincipalId>,
    req: &qc::SubmitValuesRequest,
    now_ms: i64,
) -> sqlx::Result<SubmitOutcome> {
    record_node_state(
        store,
        org_id,
        req.dbt_node_state.as_ref(),
        Some(req.target_table.as_str()),
    )
    .await;

    let mut evidence = ExecutionEvidence::values_submit(org_id, req);
    evidence.principal = principal.cloned();
    let current = store
        .current_target_state(
            org_id,
            &req.target_table,
            execution::non_blank_namespace(req.table_namespace.as_deref()),
            &req.dialect,
        )
        .await?;
    let latest = current.clone();
    let mut selection = reuse_candidate::for_seed(req, &evidence, current)?;
    if !refuse_if_rows_unknown(store, org_id, &mut selection).await? {
        // A seed copy holds the load it was copied from, unless that load's
        // table was written between its load and the copy (#271).
        if let Some(copy) = selection.candidate.as_ref() {
            if !holds_its_build(store, org_id, copy).await? {
                selection.refuse_unproven_copy();
            }
        }
    }
    let mut refused_copy = None;
    if let Some(target) = result_copy::seed_copy_target(req, &selection, latest.as_ref()) {
        match seed_copy_fallback(store, org_id, req, &evidence, target).await? {
            SeedCopy::Copied(outcome) => {
                log_decision(&evidence, outcome.record(), false, &req.labels);
                return Ok(*outcome);
            }
            SeedCopy::Refused {
                reason,
                source_table,
            } => refused_copy = Some((reason, source_table, target)),
            SeedCopy::Ordinary => {}
        }
    }

    let freshness = Freshness {
        sql_reads_relation: None,
        target_table: Some(req.target_table.as_str()),
        stale_upstream_policy: decision::StaleUpstreamPolicy::Any,
        tolerance_ms: 0,
        now_ms,
        own_target_absent: req.last_modified_epoch.is_none(),
    };
    let (record, candidate) = decide(&evidence, &selection, &freshness);
    let candidate = candidate.cloned();
    let older = older_match(store, &evidence, &freshness, &record, |row| {
        reuse_candidate::older_seed_matches(req, &evidence, row)
    })
    .await?;
    // An older match of the table is reported ahead of a refused copy, as
    // for a SQL submit.
    let (record, refused_copy) = match older {
        Some((reuse, build_age_ms, _)) => (record.with_older_match(reuse, build_age_ms), None),
        None => (record, refused_copy),
    };
    let (record, candidate) = anchor_rejected(record, candidate, selection.rejected);
    let Some((reason, source_table, target)) = refused_copy else {
        log_decision(&evidence, &record, candidate.is_some(), &req.labels);
        return settle(store, &evidence, record, candidate).await;
    };
    let over = match target {
        SeedCopyTarget::Absent => None,
        SeedCopyTarget::Over(row) => Some(row),
    };
    let record = record.with_seed_copy_refused(reason, over);
    log_decision(&evidence, &record, candidate.is_some(), &req.labels);
    if record.reason != decision::DecisionReason::CopyDisabled {
        return settle(store, &evidence, record, candidate).await;
    }
    // The FULL `copy_disabled` outcome: an ordinary pending row, and the
    // equivalent Explain names.
    let ids = DecisionIds::mint();
    write_pending(store, &evidence, &ids).await?;
    Ok(SubmitOutcome::ChainLimitExecute {
        ids,
        record,
        source_table,
    })
}

/// What the seed copy on submit decided ([`seed_copy_fallback`]).
enum SeedCopy {
    /// The seed is copied (`ready_to_clone`).
    Copied(Box<SubmitOutcome>),
    /// A load to copy exists, `source_table`, but the submit disallows or
    /// forbids copies: the seed is loaded, recording this reason
    /// ([`DecisionRecord::with_seed_copy_refused`]).
    Refused {
        reason: decision::DecisionReason,
        source_table: String,
    },
    /// The ordinary decision applies unchanged.
    Ordinary,
}

/// The seed copy on submit (#91, Snowflake only; see
/// [`result_copy::seed_lookup`]): the newest current load of the seed's
/// reuse identity in another schema of its namespace is copied into the
/// target, under the limits of a FULL copy. Otherwise the ordinary decision
/// applies: no copy is admitted or no such load exists. A submit that
/// disallows copies is loaded with the FULL `copy_disabled` codes and Explain
/// names the load it could have copied (VERIFIED LIVE 2026-11-12,
/// explain_seed_copy_disabled.jsonl; [`SeedCopy::Refused`]).
///
/// A seed has no upstreams, so the copy is not judged for freshness. An
/// External modification of the source after its load is not visible at
/// submit time (docs/correctness-handoff.md), as for a FULL copy.
async fn seed_copy_fallback(
    store: &Store,
    org_id: &str,
    req: &qc::SubmitValuesRequest,
    evidence: &ExecutionEvidence,
    target: SeedCopyTarget<'_>,
) -> sqlx::Result<SeedCopy> {
    let Some(lookup) = result_copy::seed_lookup(req, evidence) else {
        return Ok(SeedCopy::Ordinary);
    };
    let Some(candidate) = seed_copy_source(store, org_id, req, &lookup).await? else {
        return Ok(SeedCopy::Ordinary);
    };
    // Snowflake tracks no copy depth: the source counts as a build, as for a
    // FULL copy.
    let source_table = candidate.target_table.clone();
    match result_copy::plan_seed_submit(req, CloneEquivalent::new(candidate, 0)) {
        SubmitCopyPlan::Copy(copy) => {
            let ids = DecisionIds::mint();
            // Keyed on the submit target with the seed's own identity, so a
            // later submit reuses the copy once confirmed.
            write_pending(store, &evidence.copied_from(&copy), &ids).await?;
            let over = match target {
                SeedCopyTarget::Absent => None,
                SeedCopyTarget::Over(row) => Some(row),
            };
            Ok(SeedCopy::Copied(Box::new(SubmitOutcome::Copy {
                ids,
                copy,
                record: DecisionRecord::seed_result_copy(over),
            })))
        }
        SubmitCopyPlan::Unavailable { reason } => {
            tracing::warn!(
                target = %req.target_table,
                reason,
                "equivalent seed found but no result copy is available; loading it"
            );
            Ok(SeedCopy::Ordinary)
        }
        SubmitCopyPlan::CopiesDisabled => Ok(SeedCopy::Refused {
            reason: decision::DecisionReason::CopyDisabled,
            source_table,
        }),
        SubmitCopyPlan::ChainLimitExecute => Ok(SeedCopy::Refused {
            reason: decision::DecisionReason::CopyChainLimit,
            source_table,
        }),
        SubmitCopyPlan::Refused { .. } => Ok(SeedCopy::Ordinary),
    }
}

/// The newest current load [`seed_copy_fallback`] may copy: the first
/// candidate the lookup admits. The relation check is by canonical
/// identifier, so it runs after the read; candidates are read a page at a
/// time until one is admitted, because the same values under other object
/// names (never sources) could otherwise fill the page and hide an eligible
/// source (PR #131 review). Admitting a candidate costs no further read.
async fn seed_copy_source(
    store: &Store,
    org_id: &str,
    req: &qc::SubmitValuesRequest,
    lookup: &result_copy::SeedCopyLookup<'_>,
) -> sqlx::Result<Option<CopyCandidate>> {
    let mut offset = 0;
    loop {
        let page = store
            .find_seed_copy_candidates(
                org_id,
                &SeedCopyCandidateQuery {
                    table_namespace: lookup.table_namespace,
                    seed_logic_hash: lookup.seed_logic_hash,
                    values_hash: lookup.values_hash,
                    exclude_target: lookup.target_table,
                    dialect: &req.dialect,
                    limit: COPY_CANDIDATE_LIMIT,
                    offset,
                },
            )
            .await?;
        let read = page.len() as i64;
        for candidate in page.into_iter().filter(|c| lookup.admits(&c.target_table)) {
            // A load whose table another write may have replaced, pending
            // or overlapping it, is no source, as for a SQL equivalent
            // (`equivalent_relation_overwritten`, #271).
            let current = store.execution_by_id(org_id, candidate.id).await?;
            if let Some(current) = current {
                if !store.overlapping_write(org_id, &current).await?
                    && holds_its_build(store, org_id, &current).await?
                {
                    return Ok(Some(candidate));
                }
            }
        }
        if read < COPY_CANDIDATE_LIMIT {
            return Ok(None);
        }
        offset += read;
    }
}

/// State history selection for a SQL submission. Models read the target's
/// current physical state; data tests read their latest outcome by scoped UID.
async fn select_sql(
    store: &Store,
    org_id: &str,
    req: &qc::SubmitEnrichedSqlRequest,
    evidence: &ExecutionEvidence,
) -> sqlx::Result<Selection> {
    let table_namespace = execution::non_blank_namespace(req.table_namespace.as_deref());
    if req.execution_type == ModelExecutionType::DbtDataTest as i32 {
        // A keyed data test (Snowflake, #200): the latest run under its key.
        // Under `compare_unrendered_code`, a key without a run falls back to
        // the unique id's latest run, reused only with the same template
        // identity (`reuse_candidate::for_data_test`).
        if let Some(key) = evidence.data_test_key.as_deref() {
            let latest = match store
                .latest_data_test_by_key(org_id, key, table_namespace, &req.dialect)
                .await?
            {
                Some(row) => Some(row),
                None if evidence.node_template_hash.is_some() => {
                    latest_data_test_of_unique_id(store, org_id, table_namespace, evidence).await?
                }
                None => None,
            };
            return reuse_candidate::for_data_test(req, evidence, latest);
        }
        let latest =
            latest_data_test_of_unique_id(store, org_id, table_namespace, evidence).await?;
        reuse_candidate::for_data_test(req, evidence, latest)
    } else {
        let current = store
            .current_target_state(
                org_id,
                req.target_table.as_deref().unwrap_or_default(),
                table_namespace,
                &req.dialect,
            )
            .await?;
        // A node kind change with unchanged identity is judged against the
        // target's latest build of the workload's own type, when there is one
        // (#83, #90).
        if let Some(latest) = current
            .as_ref()
            .filter(|latest| reuse_candidate::execution_type_changed(req, evidence, latest))
        {
            let history = store
                .target_history(
                    org_id,
                    req.target_table.as_deref().unwrap_or_default(),
                    table_namespace,
                    &req.dialect,
                )
                .await?;
            if let Some(build) = reuse_candidate::latest_build_of_type(req, evidence, history) {
                return reuse_candidate::for_model_over_build_of_type(
                    req,
                    evidence,
                    latest.clone(),
                    build,
                );
            }
        }
        reuse_candidate::for_model(req, evidence, current)
    }
}

/// The latest confirmed run of a data test's unique id in its project and
/// physical scope (`table_namespace`, non-blank); `None` without a unique id.
async fn latest_data_test_of_unique_id(
    store: &Store,
    org_id: &str,
    table_namespace: Option<&str>,
    evidence: &ExecutionEvidence,
) -> sqlx::Result<Option<ExecutionRow>> {
    match evidence.node_unique_id.as_deref() {
        Some(uid) => {
            store
                .latest_data_test(
                    org_id,
                    uid,
                    evidence.project_id.as_deref(),
                    table_namespace,
                    &evidence.dialect,
                )
                .await
        }
        None => Ok(None),
    }
}

/// A Result copy on submit is reused only while the build it holds still
/// qualifies as a copy source for the submit ([`copy_search::reads_as_recorded`])
/// and the copy recorded that build's inputs
/// ([`copy_search::records_held_inputs`]), so its freshness and Lag
/// tolerance are those of the rows it holds: a copy an earlier server
/// granted over other inputs, or recorded at newer epochs than its rows
/// were computed from, is refused at Reuse qualification and rebuilds
/// (#264). A client-requested copy is judged over the build it holds
/// ([`judge_registered_copy`]); a Databricks submit copy keeps its own
/// adoption rules.
async fn revalidate_copy_candidate(
    store: &Store,
    org_id: &str,
    req: &qc::SubmitEnrichedSqlRequest,
    evidence: &ExecutionEvidence,
    selection: &mut reuse_candidate::Selection,
) -> sqlx::Result<Option<JudgedCopy>> {
    if refuse_if_rows_unknown(store, org_id, selection).await? {
        return Ok(None);
    }
    let Some(candidate) = selection.candidate.as_ref() else {
        return Ok(None);
    };
    if crate::copy_lifecycle::registered_without_inputs(candidate) {
        return judge_registered_copy(store, org_id, req, evidence, selection)
            .await
            .map(Some);
    }
    let submit_copy = candidate.clone_source_table.is_some()
        && !crate::copy_lifecycle::is_copy_registration(candidate)
        && Warehouse::from_dialect(&req.dialect) != Warehouse::Databricks;
    if !submit_copy {
        return Ok(None);
    }
    let held = if copy_overwritten(store, org_id, candidate).await? {
        None
    } else {
        store.held_build(org_id, candidate.clone()).await?
    };
    let reads = noted_reads(store, org_id, evidence, held.as_ref()).await?;
    let proven = held.filter(|held| {
        copy_search::reads_as_recorded(
            req,
            evidence,
            &reads,
            held,
            copy_search::Bindings::OfEveryKind,
        )
        .is_some_and(|aligned| {
            copy_search::records_held_inputs(evidence, candidate, held, &aligned)
        })
    });
    if proven.is_none() {
        selection.refuse_unproven_copy();
    }
    Ok(None)
}

/// Whether `equivalent`, the selected copy source, may no longer hold the
/// execution the plan copies (#271): its relation's current state is
/// another execution (it was replaced since it was selected; the grant
/// would name the selected one's epoch over other rows), or another write
/// may have overwritten it since ([`Store::overlapping_write`]). Not on a
/// Warehouse whose client checks the source in the transaction that reads
/// it (`Warehouse::copy_validates_source`): it builds instead.
async fn equivalent_relation_overwritten(
    store: &Store,
    org_id: &str,
    req: &qc::SubmitEnrichedSqlRequest,
    table_namespace: &str,
    equivalent: &result_copy::CloneEquivalent,
) -> sqlx::Result<bool> {
    if Warehouse::from_dialect(&req.dialect).copy_validates_source() {
        return Ok(false);
    }
    let Some(current) = store
        .current_target_state(
            org_id,
            &equivalent.source_table,
            Some(table_namespace),
            &req.dialect,
        )
        .await?
    else {
        return Ok(true);
    };
    if current.id != equivalent.source_execution_id {
        return Ok(true);
    }
    store.overlapping_write(org_id, &current).await
}

/// Whether another write to `copy`'s own Target relation may have come
/// after it, so the relation may not hold the copy's rows (#271): one
/// pending, whenever it was submitted (no request id shows it was
/// abandoned), or one confirmed at the copy's epoch or later (a writer that
/// overwrote the copy before its confirmation can report the epoch the copy
/// read), or at an unknown one ([`Store::overlapping_write`]). A refused
/// Result copy may be copied again: while a write that is never confirmed
/// stays pending, the relation is copied on each submit instead of reused,
/// which costs a copy, never wrong rows.
async fn copy_overwritten(store: &Store, org_id: &str, copy: &ExecutionRow) -> sqlx::Result<bool> {
    store.overlapping_write(org_id, copy).await
}

/// A client-requested copy the decision judged ([`judge_registered_copy`]):
/// its `executions.id` and the inputs it was judged with.
struct JudgedCopy {
    id: i64,
    inputs: Vec<crate::store::InputTable>,
}

/// The reuse candidate is a client-requested copy (RegisterClone), which
/// records no inputs of its own. It holds the rows of the build it was
/// copied from ([`Store::held_build`]), so it is judged exactly as that build
/// would be: only when the build read what the submit reads, each input by
/// name or as its Stand-in at the exact recorded epoch
/// ([`copy_search::reads_as_recorded`]), and over the epochs the build
/// recorded ([`copy_search::held_inputs`]). Its copy time proves nothing
/// about them. A copy whose held build is unknown (registered before
/// migration 0029, or a broken chain) or read other inputs is refused at
/// Reuse qualification and kept as the rebuild's Explain anchor, with the
/// inputs that build recorded, as it named them (#271).
///
/// VERIFIED LIVE 2026-11-28 (explain_register_clone_input_origin.jsonl):
/// hosted rebuilds a post-copy MERGE incremental and snapshot over a dev
/// upstream built independently before the copy, and reuses them over the
/// physical upstream the copied build read. It reuses a copy over a dev
/// upstream that is itself a copy of the one the copied build read
/// (explain_post_copy_identity.jsonl `c93st`, `c93it`: a Stand-in).
async fn judge_registered_copy(
    store: &Store,
    org_id: &str,
    req: &qc::SubmitEnrichedSqlRequest,
    evidence: &ExecutionEvidence,
    selection: &mut reuse_candidate::Selection,
) -> sqlx::Result<JudgedCopy> {
    let copy = selection
        .candidate
        .as_ref()
        .expect("a client-requested copy is the reuse candidate");
    let held = if copy_overwritten(store, org_id, copy).await? {
        None
    } else {
        store.held_build(org_id, copy.clone()).await?
    };
    let reads = noted_reads(store, org_id, evidence, held.as_ref()).await?;
    let proven = held.as_ref().and_then(|held| {
        copy_search::reads_as_recorded(
            req,
            evidence,
            &reads,
            held,
            copy_search::Bindings::OfEveryKind,
        )
        .map(|aligned| copy_search::held_inputs(evidence, held, &aligned))
    });
    let refused = proven.is_none();
    let inputs = proven.unwrap_or_else(|| {
        held.as_ref()
            .map(crate::copy_lifecycle::upstreams_of)
            .unwrap_or_default()
    });
    let copy = selection
        .candidate
        .as_mut()
        .expect("a client-requested copy is the reuse candidate");
    copy.input_tables = inputs.clone();
    let judged = JudgedCopy {
        id: copy.id,
        inputs,
    };
    if refused {
        selection.refuse_unproven_copy();
    }
    Ok(judged)
}

/// What the Result copy fallback decided ([`result_copy_fallback`]).
enum CopyFallback {
    /// The submit is answered by the fallback (a copy, or the chain-limit
    /// build).
    Decided(Box<SubmitOutcome>),
    /// An equivalent exists, but this submit's execution type is not copied
    /// (see [`SubmitCopyPlan::Refused`]): the ordinary decision applies, with
    /// TARGET_TABLE_MISMATCH and this clone rejection.
    /// `equivalent_build_age_ms` is the equivalent's build age as judged
    /// for freshness.
    Refused {
        clone_rejection_reason: i32,
        equivalent_build_age_ms: Option<i64>,
    },
    /// The ordinary decision applies unchanged.
    Ordinary,
}

/// The Result copy fallback (see [`result_copy`]): an equivalent model already
/// built under another name is copied in. `own` is the target's reuse
/// candidate when it had one but must rebuild for freshness (the copy then
/// goes over the existing target). [`CopyFallback::Ordinary`] means the
/// ordinary decision applies: no lookup was warranted, no equivalent exists,
/// the equivalent is not fresh enough for this submit, or no copy can be
/// produced for it. An equivalent of a submit the Warehouse rules do not copy
/// is chosen the same way (of any execution type) and reported as
/// [`CopyFallback::Refused`].
///
/// An equivalent is chosen only when it recorded the physical inputs this
/// submit reads, and is judged exactly as if it were the reuse candidate, for
/// an existing or a dropped target (see `lag_copy_candidates` and
/// `lag_dropped_targets` `dset0`/`dset600`). On Snowflake and DuckDB an
/// input read through a copy this server recorded may stand for the build it
/// was copied from ([`copy_search::offer`], #264). Databricks requires exact
/// current inputs and the source build's evidence for publication.
async fn result_copy_fallback(
    store: &Store,
    org_id: &str,
    req: &qc::SubmitEnrichedSqlRequest,
    evidence: &ExecutionEvidence,
    freshness: &Freshness<'_>,
    judgement: (Option<&ExecutionRow>, Option<&ExecutionRow>),
) -> sqlx::Result<CopyFallback> {
    let (own, anchor) = judgement;
    let requires_checked_source = Warehouse::from_dialect(&req.dialect) == Warehouse::Databricks;
    if requires_checked_source && !crate::databricks_submit_copy::request_admits(req, evidence) {
        return Ok(CopyFallback::Ordinary);
    }
    let Some(lookup) = result_copy::submit_lookup(req, evidence, false) else {
        return Ok(CopyFallback::Ordinary);
    };
    struct CopySelection {
        plan: SubmitCopyPlan,
        source_table: String,
        judged: copy_search::Judged,
        /// The source of the plan, as the copy records it.
        recorded: RecordedSource,
    }
    /// What a Result copy records about its source: Databricks keeps the
    /// checked source's original inputs and execution evidence; Snowflake
    /// and DuckDB the inputs of the build the source holds (#264).
    enum RecordedSource {
        Publication(Box<ExecutionRow>),
        HeldInputs(Vec<crate::store::InputTable>),
    }
    let candidates = copy_candidates(store, org_id, req, &lookup).await?;
    let reads = if requires_checked_source || candidates.is_empty() {
        Vec::new()
    } else {
        crate::stand_in::input_reads(store, evidence).await?
    };
    let mut chosen = None;
    for candidate in candidates {
        let (equivalent, judged, recorded) = if requires_checked_source {
            // A pending write blocks this source. Once the current row proves
            // exact inputs, it supplies both the plan and publication evidence.
            let Some(source) = store
                .current_direct_copy_source(
                    org_id,
                    &candidate.target_table,
                    lookup.table_namespace,
                    &req.dialect,
                )
                .await?
            else {
                continue;
            };
            if !crate::copy_lifecycle::source_admits(evidence, &source) {
                continue;
            }
            let upstreams: Vec<_> = evidence
                .input_tables
                .iter()
                .filter(|t| !copy_search::is_target_relation(evidence, t))
                .cloned()
                .collect();
            let Some(judged) = copy_search::judge_equivalent(
                evidence,
                freshness,
                &upstreams,
                source.clone(),
                &source.target_table,
            ) else {
                continue;
            };
            let equivalent = CloneEquivalent {
                source_table: source.target_table.clone(),
                source_execution_id: source.id,
                execution_type: source.execution_type,
                table_type: None,
                last_modified_epoch: source.last_modified_epoch,
                execution_runtime_ms: source.execution_runtime_ms,
                copy_depth: 0,
            };
            (
                equivalent,
                judged,
                RecordedSource::Publication(Box::new(source)),
            )
        } else {
            let Some(equivalent) =
                eligible_equivalent(store, org_id, req, &lookup, candidate).await?
            else {
                continue;
            };
            // The lookup row supplies the plan and recorded source. The later
            // physical-state read is used only for the freshness judgment.
            let source = store
                .current_target_state(
                    org_id,
                    &equivalent.source_table,
                    Some(lookup.table_namespace),
                    &req.dialect,
                )
                .await?;
            // The current state vanished between the two reads: the ordinary
            // decision applies.
            let Some(source) = source else {
                break;
            };
            // A copy is judged by the build it holds; one whose build cannot
            // be established is passed over.
            let Some(held) = store.held_build(org_id, source.clone()).await? else {
                continue;
            };
            let mut noted = reads.clone();
            note_reads(store, org_id, &held, &mut noted).await?;
            let (judged, inputs) =
                match copy_search::offer(req, evidence, freshness, &noted, source, &held) {
                    copy_search::Offer::Choose { judged, inputs } => (judged, inputs),
                    copy_search::Offer::Next => continue,
                };
            (equivalent, judged, RecordedSource::HeldInputs(inputs))
        };
        let source_table = equivalent.source_table.clone();
        // Databricks keeps its own checked publication of the source.
        let overwritable = !requires_checked_source
            && equivalent_relation_overwritten(
                store,
                org_id,
                req,
                lookup.table_namespace,
                &equivalent,
            )
            .await?;
        let plan = result_copy::plan_submit(req, equivalent);
        // A source whose relation another write may have overwritten since
        // it was written holds unknown rows: one pending, or one confirmed
        // at its epoch or later (#271). It is not copied from; an outcome
        // that only reports it as the equivalent still does.
        if overwritable && matches!(plan, SubmitCopyPlan::Copy(_)) {
            continue;
        }
        // Databricks can try an older source when planning yields no copy.
        // Snowflake and DuckDB use the first qualified source's plan.
        if requires_checked_source && !matches!(plan, SubmitCopyPlan::Copy(_)) {
            continue;
        }
        chosen = Some(CopySelection {
            plan,
            source_table,
            judged,
            recorded,
        });
        break;
    }
    let Some(CopySelection {
        plan,
        source_table,
        judged,
        recorded,
    }) = chosen
    else {
        return Ok(CopyFallback::Ordinary);
    };
    match plan {
        plan @ (SubmitCopyPlan::ChainLimitExecute | SubmitCopyPlan::CopiesDisabled)
            if own.is_none() =>
        {
            let ids = DecisionIds::mint();
            // An ordinary (non-copy) pending row: the forthcoming
            // ConfirmExecution records the normal build.
            write_pending(store, evidence, &ids).await?;
            let record = match plan {
                SubmitCopyPlan::CopiesDisabled => DecisionRecord::copy_disabled(),
                _ => DecisionRecord::copy_chain_limit(),
            };
            Ok(CopyFallback::Decided(Box::new(
                SubmitOutcome::ChainLimitExecute {
                    ids,
                    record,
                    source_table,
                },
            )))
        }
        SubmitCopyPlan::Copy(copy) => {
            let ids = DecisionIds::mint();
            // Keep the checked source's original inputs and execution evidence
            // for confirmation. Otherwise record the source named by the plan,
            // over the inputs of the build it holds.
            let (pending, publication_source) = match recorded {
                RecordedSource::Publication(source) => {
                    (evidence.submit_copied_from(&source), Some(*source))
                }
                RecordedSource::HeldInputs(inputs) => {
                    let mut pending = evidence.copied_from(&copy);
                    pending.fallback_input_tables = Some(
                        evidence
                            .raw_input_tables
                            .clone()
                            .unwrap_or_else(|| evidence.input_tables.clone()),
                    );
                    pending.input_tables = inputs;
                    pending.raw_input_tables = None;
                    (pending, None)
                }
            };
            write_pending(store, &pending, &ids).await?;
            let record = DecisionRecord::result_copy_judged(
                anchor.or(publication_source.as_ref()),
                judged.reuse,
                freshness.tolerance_ms,
                judged.build_age_ms,
                &evidence.input_tables,
            );
            Ok(CopyFallback::Decided(Box::new(SubmitOutcome::Copy {
                ids,
                copy,
                record,
            })))
        }
        SubmitCopyPlan::ChainLimitExecute | SubmitCopyPlan::CopiesDisabled => {
            Ok(CopyFallback::Ordinary)
        }
        SubmitCopyPlan::Refused {
            clone_rejection_reason,
        } => Ok(CopyFallback::Refused {
            clone_rejection_reason,
            equivalent_build_age_ms: judged.build_age_ms,
        }),
        SubmitCopyPlan::Unavailable { reason } => {
            tracing::warn!(
                target = %req.target_table.as_deref().unwrap_or_default(),
                reason,
                "equivalent found but no result copy is available; using the ordinary decision"
            );
            Ok(CopyFallback::Ordinary)
        }
    }
}

/// How many current equivalents the Result copy fallback considers, newest
/// build first. Each costs a state read (and a provenance walk where copy
/// depth is tracked), so a rebuild in a namespace with many environments
/// does not pay one read per environment. An equivalent past the cap is never
/// copied; the ordinary decision applies instead. A seed copy, which pays no
/// read per candidate, reads candidates in pages of this size
/// ([`seed_copy_source`]).
const COPY_CANDIDATE_LIMIT: i64 = 16;

/// Every current equivalent of the submit, up to [`COPY_CANDIDATE_LIMIT`], in
/// the store's preference order (newest build first). A candidate the lookup
/// does not admit (a rehomed identity matched in another schema) is dropped
/// after the read, so it can only cost an equivalent past the cap.
async fn copy_candidates(
    store: &Store,
    org_id: &str,
    req: &qc::SubmitEnrichedSqlRequest,
    lookup: &EquivalentLookup<'_>,
) -> sqlx::Result<Vec<CopyCandidate>> {
    let candidates = store
        .find_copy_candidates(
            org_id,
            &CopyCandidateQuery {
                table_namespace: lookup.table_namespace,
                node_namespace_logic_hashes: &lookup.logic_hashes(),
                execution_type: lookup.execution_type,
                exclude_target: lookup.exclude_target,
                dialect: &req.dialect,
                limit: COPY_CANDIDATE_LIMIT,
            },
        )
        .await?;
    Ok(candidates
        .into_iter()
        .filter(|candidate| lookup.admits(candidate))
        .collect())
}

/// `candidate` as a copy source, if the warehouse rules accept it for the
/// submit target. Where the rules track copy depth, its copy provenance is
/// walked and a candidate with too long or missing a chain is rejected.
async fn eligible_equivalent(
    store: &Store,
    org_id: &str,
    req: &qc::SubmitEnrichedSqlRequest,
    lookup: &EquivalentLookup<'_>,
    candidate: CopyCandidate,
) -> sqlx::Result<Option<CloneEquivalent>> {
    let warehouse = Warehouse::from_dialect(&req.dialect);
    if !warehouse.copy_relations_compatible(&candidate.target_table, lookup.exclude_target) {
        return Ok(None);
    }
    let copy_depth = match warehouse.copy_provenance_depth() {
        None => 0,
        Some(max_ancestors) => {
            let depth = store
                .copy_chain_depth(
                    org_id,
                    lookup.table_namespace,
                    &req.dialect,
                    &candidate.target_table,
                    max_ancestors,
                )
                .await?;
            let Some(depth) = depth else {
                return Ok(None);
            };
            depth
        }
    };
    Ok(Some(CloneEquivalent::new(candidate, copy_depth)))
}

fn log_decision(
    evidence: &ExecutionEvidence,
    record: &DecisionRecord,
    had_match: bool,
    labels: &HashMap<String, String>,
) {
    tracing::info!(
        node = %labels.get("dbt_node_name").map(String::as_str).unwrap_or_default(),
        execution_type = evidence.execution_type,
        had_match,
        body_hash = %evidence.node_body_hash.as_deref().unwrap_or_default(),
        values_hash = %evidence.values_hash.as_deref().unwrap_or_default(),
        verdict = verdict_label(record),
        reason = ?record.reason,
        "decision"
    );
}

/// The shared tail of both entry points: mint ids, write the pending row for
/// an Execute, and carry the reuse candidate as the matched execution.
async fn settle(
    store: &Store,
    evidence: &ExecutionEvidence,
    record: DecisionRecord,
    candidate: Option<ExecutionRow>,
) -> sqlx::Result<SubmitOutcome> {
    match record.class {
        DecisionKind::Skip => Ok(SubmitOutcome::Skip {
            execution_decision_id: new_id(),
            matched_execution: candidate.expect(
                "decide skips only with a reuse candidate (decision_proptest::no_match_always_executes)",
            ),
            record,
        }),
        // `DecisionRecord::decided` is a Skip or a Build, never a Clone.
        DecisionKind::Build | DecisionKind::Clone => {
            let ids = DecisionIds::mint();
            // The forthcoming ConfirmExecution finalizes this identity into
            // reusable State history.
            write_pending(store, evidence, &ids).await?;
            Ok(SubmitOutcome::Execute {
                ids,
                matched_execution: candidate,
                refused_copy_source: None,
                record,
            })
        }
    }
}

async fn write_pending(
    store: &Store,
    evidence: &ExecutionEvidence,
    ids: &DecisionIds,
) -> sqlx::Result<()> {
    store
        .insert_execution(&evidence.pending(&ids.request_id, &ids.execution_decision_id))
        .await
}

/// Record a node's comparison state for `state:*` selectors from a submitted
/// `dbt_node_state` (latest wins). CHARACTERIZED LIVE: the hosted service
/// records the client-supplied hashes verbatim on every Submit/Record — keyed
/// by the logical (org, project_id, target env, node_unique_id) — regardless of
/// the SKIP/EXECUTE verdict, and the selector compares against them (see
/// `selector.rs`, migration 0009). A no-op when the node_state lacks the scope
/// keys (target_name/project_id) the selector needs; the executions decision
/// ledger is unaffected.
async fn record_node_state(
    store: &Store,
    org_id: &str,
    node_state: Option<&qc::DbtNodeState>,
    target_table: Option<&str>,
) {
    let Some(upsert) = execution::node_state_upsert(org_id, node_state, target_table) else {
        return;
    };
    if let Err(e) = store.upsert_node_state(&upsert).await {
        // Recording selector state must never fail the decision path. Count the
        // failure so it is observable (metric/alert) rather than silently lost:
        // the execution ledger may advance while `state:*` selectors read a
        // stale baseline, and that divergence must be measurable in deployment.
        store.count_selector_write_failure();
        tracing::warn!(error = %e, "failed to record node state for selectors");
    }
}

fn verdict_label(record: &DecisionRecord) -> &'static str {
    match record.class {
        DecisionKind::Skip => "SKIP",
        DecisionKind::Build | DecisionKind::Clone => "EXECUTE",
    }
}

fn new_id() -> String {
    uuid::Uuid::now_v7().to_string()
}
