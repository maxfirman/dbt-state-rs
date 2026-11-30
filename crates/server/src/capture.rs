//! Best-effort capture of the dbt Platform-style domain model for the UI.
//!
//! On each decision the server records organization → project → environment →
//! invocation → node_decision so the UI can present an audit log and
//! cross-project/environment state. This is **additive and non-blocking**: the
//! gRPC decision path never waits on or fails because of capture. Callers spawn
//! `capture_decision` on the runtime and ignore its result.

use sqlx::PgPool;

use crate::decision::DecisionReason;
use crate::store::InputTable;

/// The decision class, as stored in `node_decisions.decision`.
pub use crate::decision::DecisionKind;

/// Tracks in-flight writes so Explain can observe decisions already returned
/// to its caller without making Submit wait for UI persistence.
#[derive(Default)]
pub(crate) struct CaptureTasks {
    pending: std::sync::Mutex<
        std::collections::HashMap<(String, CaptureId), tokio::sync::watch::Receiver<bool>>,
    >,
}

// These UUID domains must stay distinct: a request ID is never a decision ID.
#[derive(Clone, PartialEq, Eq, Hash)]
enum CaptureId {
    Decision(String),
    Request(String),
}

struct CaptureCompletion {
    tasks: std::sync::Arc<CaptureTasks>,
    keys: Vec<(String, CaptureId)>,
    complete: tokio::sync::watch::Sender<bool>,
}

impl Drop for CaptureCompletion {
    fn drop(&mut self) {
        let mut pending = self.tasks.pending.lock().expect("capture tracking lock");
        for key in &self.keys {
            pending.remove(key);
        }
        self.complete.send_replace(true);
    }
}

impl CaptureTasks {
    pub(crate) fn spawn(self: &std::sync::Arc<Self>, pool: PgPool, input: CaptureInput) {
        let keys: Vec<_> = input
            .execution_decision_id
            .iter()
            .map(|id| CaptureId::Decision(id.clone()))
            .chain(
                input
                    .request_id
                    .iter()
                    .map(|id| CaptureId::Request(id.clone())),
            )
            .map(|id| (input.org_id.clone(), id))
            .collect();
        let (complete, receiver) = tokio::sync::watch::channel(false);
        {
            let mut pending = self.pending.lock().expect("capture tracking lock");
            for key in &keys {
                pending.insert(key.clone(), receiver.clone());
            }
        }
        let completion = CaptureCompletion {
            tasks: self.clone(),
            keys,
            complete,
        };
        tokio::spawn(async move {
            let _completion = completion;
            capture_decision(&pool, input).await;
        });
    }

    pub(crate) async fn wait_for(&self, org_id: &str, ids: &[String]) {
        self.wait_for_ids(org_id, ids.iter().cloned().map(CaptureId::Decision))
            .await;
    }

    pub(crate) async fn wait_for_requests(&self, org_id: &str, ids: &[String]) {
        self.wait_for_ids(org_id, ids.iter().cloned().map(CaptureId::Request))
            .await;
    }

    async fn wait_for_ids(&self, org_id: &str, ids: impl Iterator<Item = CaptureId>) {
        let receivers: Vec<_> = {
            let pending = self.pending.lock().expect("capture tracking lock");
            ids.filter_map(|id| pending.get(&(org_id.to_owned(), id)).cloned())
                .collect()
        };
        for mut receiver in receivers {
            if !*receiver.borrow() {
                let _ = receiver.changed().await;
            }
        }
    }
}

/// Everything needed to record one decision. Built by the service from the
/// request metadata + the decision record.
#[derive(Debug, Clone)]
pub struct CaptureInput {
    /// Frozen submit clock for Explain display, never physical freshness.
    pub display_submitted_at_ms: Option<i64>,
    pub template_comparison: Option<crate::explain::TemplateComparison>,
    /// The decision's Volatile evaluation (migrations 0027, 0028 and 0037), for
    /// Explain only. The default for every decision but a SQL submit's.
    pub volatile_evaluation: crate::volatile_evaluation::Evidence,
    // identity / grouping
    pub org_id: String,
    /// The Principal whose request made the decision (`principals.id`);
    /// `None` in `none` mode.
    pub principal_id: Option<String>,
    pub external_invocation_id: Option<String>,
    pub session_id: Option<String>,
    pub project_external_id: Option<String>,
    pub project_name: Option<String>,
    pub environment_name: Option<String>,
    pub profile_name: Option<String>,
    pub dialect: Option<String>,
    pub database: Option<String>,
    // node
    pub node_unique_id: Option<String>,
    pub node_name: Option<String>,
    pub node_fqn: Option<String>,
    pub resource_type: Option<String>,
    pub execution_type: i32,
    // decision
    pub decision: DecisionKind,
    /// Why the decision was made (ADR 0006). Explain selects its tree shape
    /// from it.
    pub decision_reason: DecisionReason,
    pub is_stale: bool,
    pub decision_description: Option<String>,
    pub request_id: Option<String>,
    pub execution_decision_id: Option<String>,
    pub node_body_hash: Option<String>,
    pub values_hash: Option<String>,
    pub table_namespace: Option<String>,
    pub target_table: Option<String>,
    pub default_schema: Option<String>,
    pub clone_source: Option<String>,
    pub clone_sqls: Option<Vec<String>>,
    /// The source execution named by the copy plan, for Explain.
    pub copy_source_execution_id: Option<i64>,
    pub input_tables: Vec<InputTable>,
    /// Upstream dependency relation names (from query_dependencies), used for
    /// lineage reconstruction.
    pub query_dependencies: Vec<String>,
    pub execution_runtime_ms: Option<i64>,
    /// The `executions.id` of the prior confirmed row this SKIP/reuse decision
    /// matched (ADR 0005 / ticket #30). `Some` only when `decide` evaluated
    /// freshness against a matched prior build (a SKIP, or a freshness-driven
    /// rebuild EXECUTE whose fingerprint still matched); `None` for a genuine
    /// first-build / fingerprint-miss EXECUTE and for CLONE adoption (which has
    /// no `executions.id`). The explain path joins this row to re-derive the
    /// per-upstream FRESH/OUTDATED freshness subtree so the explanation matches
    /// the decision exactly. Best-effort and separate from the `executions`
    /// write — the column is intrinsically nullable.
    pub matched_execution_id: Option<i64>,
    /// The inputs a client-requested copy anchor (`matched_execution_id`) was
    /// judged with: those of the build it holds (migration 0038, #271).
    /// `None` for every other anchor.
    pub anchor_input_tables: Option<Vec<InputTable>>,
    /// The node's Lag tolerance and the reuse candidate's build age at
    /// decision time (ADR 0007), for the Explain tolerance line.
    pub freshness_tolerance_ms: Option<i64>,
    pub build_age_ms: Option<i64>,
    /// The decision's wire rejection codes (migration 0016).
    pub skip_rejection_reason: Option<i32>,
    pub clone_rejection_reason: Option<i32>,
    /// A rebuild without a matched build: the latest build in scope, whose
    /// identity did not match (migration 0017).
    pub unmatched_execution_id: Option<i64>,
    /// A view decision: whether the view's SQL reads a relation (migration
    /// 0019). `None` for every other node kind and for unparseable SQL.
    pub reads_relation: Option<bool>,
}

/// Record a decision. Best-effort: logs a warning on failure, never panics.
pub async fn capture_decision(pool: &PgPool, input: CaptureInput) {
    if let Err(e) = capture_inner(pool, &input).await {
        tracing::warn!(error = %e, "state capture failed (non-fatal)");
    }
}

async fn capture_inner(pool: &PgPool, i: &CaptureInput) -> sqlx::Result<()> {
    // 1. Organization (idempotent upsert on external_id).
    sqlx::query(
        r#"
        INSERT INTO organizations (external_id)
        VALUES ($1)
        ON CONFLICT (external_id) DO NOTHING
        "#,
    )
    .bind(&i.org_id)
    .execute(pool)
    .await?;

    // 2. Project (keyed by org + name). Updated external_id/dialect if newly known.
    let project_name = i
        .project_name
        .clone()
        .unwrap_or_else(|| "unknown".to_string());
    let project_id: i64 = sqlx::query_scalar(
        r#"
        INSERT INTO projects (org_id, external_id, name, dialect)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (org_id, name) DO UPDATE
            SET external_id = COALESCE(EXCLUDED.external_id, projects.external_id),
                dialect     = COALESCE(EXCLUDED.dialect, projects.dialect),
                updated_at  = now()
        RETURNING id
        "#,
    )
    .bind(&i.org_id)
    .bind(&i.project_external_id)
    .bind(&project_name)
    .bind(&i.dialect)
    .fetch_one(pool)
    .await?;

    // 3. Environment (keyed by project + name).
    let env_name = i
        .environment_name
        .clone()
        .unwrap_or_else(|| "default".to_string());
    let environment_id: i64 = sqlx::query_scalar(
        r#"
        INSERT INTO environments (org_id, project_id, name, profile_name, dialect, database, "schema")
        VALUES ($1, $2, $3, $4, $5, $6, $7)
        ON CONFLICT (project_id, name) DO UPDATE
            SET profile_name = COALESCE(EXCLUDED.profile_name, environments.profile_name),
                dialect      = COALESCE(EXCLUDED.dialect, environments.dialect),
                database     = COALESCE(EXCLUDED.database, environments.database),
                "schema"     = COALESCE(EXCLUDED."schema", environments."schema"),
                last_seen_at = now()
        RETURNING id
        "#,
    )
    .bind(&i.org_id)
    .bind(project_id)
    .bind(&env_name)
    .bind(&i.profile_name)
    .bind(&i.dialect)
    .bind(&i.database)
    .bind(&i.default_schema)
    .fetch_one(pool)
    .await?;

    // 4. Invocation (grouped by external_invocation_id). May be absent; when so
    //    we still create a row keyed on a synthesized id so decisions attach.
    let invocation_key = i
        .external_invocation_id
        .clone()
        .unwrap_or_else(|| format!("session:{}", i.session_id.as_deref().unwrap_or("unknown")));
    let (built, reused, cloned) = match i.decision {
        DecisionKind::Build => (1, 0, 0),
        DecisionKind::Skip => (0, 1, 0),
        DecisionKind::Clone => (0, 0, 1),
    };
    let invocation_id: i64 = sqlx::query_scalar(
        r#"
        INSERT INTO invocations (
            org_id, environment_id, external_invocation_id, session_id,
            built_count, reused_count, cloned_count
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7)
        ON CONFLICT (org_id, external_invocation_id) DO UPDATE
            SET last_seen_at  = now(),
                built_count   = invocations.built_count + EXCLUDED.built_count,
                reused_count  = invocations.reused_count + EXCLUDED.reused_count,
                cloned_count  = invocations.cloned_count + EXCLUDED.cloned_count
        RETURNING id
        "#,
    )
    .bind(&i.org_id)
    .bind(environment_id)
    .bind(&invocation_key)
    .bind(&i.session_id)
    .bind(built)
    .bind(reused)
    .bind(cloned)
    .fetch_one(pool)
    .await?;

    // A replacement at the same physical name cannot change which build
    // the selected source held. Follow its recorded execution IDs only.
    let copy_source_build_id = if let Some(id) = i.copy_source_execution_id {
        let store = crate::store::Store::new(pool.clone());
        match store.execution_by_id(&i.org_id, id).await? {
            Some(source) if source.status == "confirmed" => store
                .recorded_build(&i.org_id, source)
                .await?
                .map(|build| build.id),
            _ => None,
        }
    } else {
        None
    };

    // 5. Append the node decision (the audit log row).
    let clone_sqls = i
        .clone_sqls
        .as_ref()
        .map(|s| serde_json::to_value(s).unwrap_or(serde_json::Value::Null));
    let input_tables = serde_json::to_value(&i.input_tables).unwrap_or_default();
    sqlx::query(
        r#"
        INSERT INTO node_decisions (
            org_id, invocation_id, environment_id, node_unique_id, node_name,
            node_fqn, resource_type, execution_type, decision, is_stale,
            decision_description, request_id, execution_decision_id,
            node_body_hash, values_hash, table_namespace, target_table,
            default_schema, default_catalog, dialect, clone_source, clone_sqls, input_tables,
            execution_runtime_ms, query_dependencies, matched_execution_id,
            decision_reason, freshness_tolerance_ms, build_age_ms,
            skip_rejection_reason, clone_rejection_reason, unmatched_execution_id,
            reads_relation, display_submitted_at_ms, template_comparison,
            rendered_volatile_values, volatile_evaluation_requested, principal_id, copy_source_build_id,
            volatile_rerun_form, anchor_input_tables
        )
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,
                $19,$20,$21,$22,$23,$24,$25,$26,$27,$28,$29,$30,$31,$32,$33,$34,$35,$36,
                $37,$38,$39,$40,$41)
        "#,
    )
    .bind(&i.org_id)
    .bind(invocation_id)
    .bind(environment_id)
    .bind(&i.node_unique_id)
    .bind(&i.node_name)
    .bind(&i.node_fqn)
    .bind(&i.resource_type)
    .bind(i.execution_type)
    .bind(i.decision.as_str())
    .bind(i.is_stale)
    .bind(&i.decision_description)
    .bind(&i.request_id)
    .bind(&i.execution_decision_id)
    .bind(&i.node_body_hash)
    .bind(&i.values_hash)
    .bind(&i.table_namespace)
    .bind(&i.target_table)
    .bind(&i.default_schema)
    .bind(&i.database)
    .bind(&i.dialect)
    .bind(&i.clone_source)
    .bind(clone_sqls)
    .bind(input_tables)
    .bind(i.execution_runtime_ms)
    .bind(serde_json::to_value(&i.query_dependencies).unwrap_or_default())
    .bind(i.matched_execution_id)
    .bind(i.decision_reason.as_str())
    .bind(i.freshness_tolerance_ms)
    .bind(i.build_age_ms)
    .bind(i.skip_rejection_reason)
    .bind(i.clone_rejection_reason)
    .bind(i.unmatched_execution_id)
    .bind(i.reads_relation)
    .bind(i.display_submitted_at_ms)
    .bind(
        i.template_comparison
            .as_ref()
            .map(|value| serde_json::to_value(value).expect("template evidence")),
    )
    .bind(i.volatile_evaluation.stored_values())
    .bind(i.volatile_evaluation.requested)
    .bind(&i.principal_id)
    .bind(copy_source_build_id)
    .bind(
        i.volatile_evaluation
            .rerun_form
            .map(crate::volatile_evaluation::RerunForm::as_str),
    )
    .bind(
        i.anchor_input_tables
            .as_ref()
            .map(|inputs| serde_json::to_value(inputs).unwrap_or_default()),
    )
    .execute(pool)
    .await?;

    Ok(())
}
