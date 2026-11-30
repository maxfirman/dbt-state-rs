//! Postgres-backed state store.

use crate::execution::ExecutionWrite;
use crate::query_cache as qc;
use prost::Message;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

mod history;
pub(crate) use history::{warehouse_family, QueryDiagnosticNamespaces, QueryDiagnosticReference};
pub use history::{CopySource, CopySourceBuild};

/// One upstream input table's freshness, as sent in SubmitEnrichedSQLRequest.tables,
/// and the build that produced it when the decision recorded one. Two are
/// equal when they read the same thing: where in the write order each was
/// read (`read_seq`, `pending_builds`, `other_suppliers`) is not compared.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct InputTable {
    pub name: String,
    pub last_modified_epoch: Option<i64>,
    #[serde(default, skip_serializing_if = "Producer::is_unrecorded")]
    pub producer: Producer,
    /// A Snowflake data test's input read through a copy (#200): the copy
    /// the submit reported, unchanged since this server recorded it, which
    /// stands for `name` (the build it was copied from, at that build's
    /// epoch and producer). It proves freshness only at exactly the epoch
    /// recorded for `name` (`decision::upstream_freshness`). `None` for
    /// every other input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_copy: Option<String>,
    /// Which recorded execution's rows the input held when it was read
    /// (#271), recorded with a `Build` producer. Another execution with the
    /// same logic and epoch still changed the input's rows.
    #[serde(default, skip_serializing_if = "HeldRows::is_unrecorded")]
    pub held: HeldRows,
    /// Where the input was read in its organization's write order (#271):
    /// the last write granted, recorded or confirmed before the submit.
    /// Stored with the read, and with the decision so Explain renders the
    /// same verdict.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_seq: Option<i64>,
    /// The builds into the input's relation still pending when the submit
    /// read it (#271). One granted after a recorded read
    /// ([`InputTable::read_seq`]) may have replaced the rows read since,
    /// whatever epoch the input reports, and with its logic.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending_builds: Vec<PendingBuild>,
    /// Set on a submit's input against the reuse candidate's recorded read
    /// of it (#271): the logic of each other write of the relation, known
    /// by decision time, that may have supplied that read
    /// (`Store::other_suppliers`). Stored with the decision so Explain
    /// renders the same verdict.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub other_suppliers: Vec<String>,
}

impl PartialEq for InputTable {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
            && self.last_modified_epoch == other.last_modified_epoch
            && self.producer == other.producer
            && self.read_copy == other.read_copy
            && self.held == other.held
    }
}

impl Eq for InputTable {}

impl InputTable {
    /// Whether this input, read as `recorded` from a recorded build, now
    /// holds contents no recorded build produced: an External modification
    /// since (ADR 0007).
    pub(crate) fn modified_externally_since(&self, recorded: &InputTable) -> bool {
        matches!(recorded.producer, Producer::Build(_)) && self.producer == Producer::NoBuild
    }

    /// An input at `epoch` with no recorded producer.
    pub fn at(name: &str, epoch: Option<i64>) -> Self {
        Self {
            name: name.into(),
            last_modified_epoch: epoch,
            producer: Producer::Unrecorded,
            read_copy: None,
            held: HeldRows::Unrecorded,
            read_seq: None,
            pending_builds: Vec::new(),
            other_suppliers: Vec::new(),
        }
    }
}

/// Which recorded execution's rows an input relation held when it was read
/// (#271). Stored with each input as `"held"` ([`StoredHeldRows`]); inputs
/// recorded before #271 have no key.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum HeldRows {
    /// Not recorded: the input is judged by its epoch and producer alone.
    #[default]
    Unrecorded,
    /// This execution's: the relation's ordinary build, or for a copy the
    /// build it holds (`Store::held_build`), or the copy itself when that
    /// build is unknown.
    Of(i64),
    /// No recorded write's: a source, or an External modification (the
    /// producer is `NoBuild`).
    NoWrite,
    /// Unknown: another write may have replaced them, or a recorded read
    /// matches more than one write or none it can tell apart. Never the
    /// rows any input holds now.
    Unknown,
}

impl HeldRows {
    fn is_unrecorded(&self) -> bool {
        matches!(self, Self::Unrecorded)
    }

    /// Whether an input now holding `current` holds the rows this read held.
    /// Unrecorded matches anything.
    pub(crate) fn admits(self, current: HeldRows) -> bool {
        match (self, current) {
            (Self::Unrecorded, _) => true,
            (Self::Of(read), Self::Of(now)) => read == now,
            (Self::NoWrite, Self::NoWrite) => true,
            _ => false,
        }
    }
}

/// How [`HeldRows`] is stored: `<executions.id>`, `"none"` or `"unknown"`.
#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum StoredHeldRows {
    Of(i64),
    Tag(String),
}

impl Serialize for HeldRows {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Of(id) => StoredHeldRows::Of(*id),
            Self::NoWrite => StoredHeldRows::Tag("none".into()),
            Self::Unrecorded | Self::Unknown => StoredHeldRows::Tag("unknown".into()),
        }
        .serialize(s)
    }
}

impl<'de> Deserialize<'de> for HeldRows {
    /// Only called when the key is present (`#[serde(default)]` covers
    /// absent). Any other value is unknown.
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Ok(match Option::<StoredHeldRows>::deserialize(d)? {
            Some(StoredHeldRows::Of(id)) => Self::Of(id),
            Some(StoredHeldRows::Tag(tag)) if tag == "none" => Self::NoWrite,
            _ => Self::Unknown,
        })
    }
}

/// The writes of a relation a historical read may have seen
/// ([`Store::writes_read_at`]).
#[derive(Debug, Clone, Default)]
pub(crate) struct WritesReadAt {
    pub at: Vec<ExecutionRow>,
    pub later: Vec<ExecutionRow>,
    pub unplaced: Vec<ExecutionRow>,
}

/// A build into a relation still pending (#271): when it was granted, in
/// its organization's write order, and the logic it writes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingBuild {
    pub grant: i64,
    pub producer: String,
}

/// The writes to a relation still pending ([`Store::pending_writes_to`]).
#[derive(Debug, Clone, Default)]
pub(crate) struct PendingWrites {
    /// A copy into it is pending.
    pub copy: bool,
    /// The pending builds into it.
    pub builds: Vec<PendingBuild>,
}

/// The recorded build whose result an input relation held when it was read:
/// its logic identity, or that no recorded build produced it (a source, or an
/// External modification of a dbt-managed relation). Stored with each recorded
/// input as `"producer": "<logic identity>" | null`; rows written before
/// producers were recorded have no key and read as `Unrecorded`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum Producer {
    #[default]
    Unrecorded,
    NoBuild,
    Build(String),
    /// A historical read whose producer the writes do not identify (#271):
    /// different from every producer, itself included. Stored as
    /// `"unknown"`, which no logic identity is.
    Unknown,
}

impl Producer {
    fn is_unrecorded(&self) -> bool {
        matches!(self, Self::Unrecorded)
    }

    /// Whether a relation read with this producer, now produced by
    /// `current`, changed producer. Unrecorded evidence shows no change; an
    /// unknown producer always changed.
    pub(crate) fn changed_to(&self, current: &Producer) -> bool {
        match (self, current) {
            (Self::Unrecorded, _) | (_, Self::Unrecorded) => false,
            (Self::Unknown, _) | (_, Self::Unknown) => true,
            (recorded, current) => recorded != current,
        }
    }

    /// Which build produced a relation read at `epoch`, given the relation's
    /// current physical state: that build, identified by its logic, when the
    /// read is not later than the build's epoch; otherwise no recorded build
    /// (an External modification, or no build in scope at all).
    pub(crate) fn of(current_build: Option<&ExecutionRow>, epoch: Option<i64>) -> Self {
        match current_build {
            Some(build) => {
                Self::of_build(build.producer_identity(), build.last_modified_epoch, epoch)
            }
            None => Self::NoBuild,
        }
    }

    /// [`Producer::of`] for a build known by its logic identity and epoch.
    pub(crate) fn of_build(identity: String, build_epoch: Option<i64>, read: Option<i64>) -> Self {
        match (build_epoch, read) {
            (Some(built), Some(read)) if read <= built => Self::Build(identity),
            _ => Self::NoBuild,
        }
    }
}

/// How [`Producer::Unknown`] is stored.
const UNKNOWN_PRODUCER: &str = "unknown";

impl Serialize for Producer {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Build(logic) => s.serialize_some(logic),
            Self::Unknown => s.serialize_some(UNKNOWN_PRODUCER),
            Self::Unrecorded | Self::NoBuild => s.serialize_none(),
        }
    }
}

impl<'de> Deserialize<'de> for Producer {
    /// Only called when the key is present (`#[serde(default)]` covers absent).
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Ok(match Option::<String>::deserialize(d)? {
            Some(logic) if logic == UNKNOWN_PRODUCER => Self::Unknown,
            Some(logic) => Self::Build(logic),
            None => Self::NoBuild,
        })
    }
}

impl From<&qc::TableModifiedInfo> for InputTable {
    fn from(t: &qc::TableModifiedInfo) -> Self {
        Self::at(&t.name, t.last_modified_epoch)
    }
}

/// A producer revision (#213, ADR 0007): the prior execution whose rebuild
/// changed what its downstreams consume although its rendered SQL did not.
/// A producer recorded with a revision is a distinct Upstream producer from
/// the same logic without it, or with another revision.
#[derive(Debug, Clone, Copy, PartialEq, Eq, sqlx::Type)]
#[sqlx(transparent)]
pub struct ProducerRevision(i64);

impl ProducerRevision {
    /// The revision established by rebuilding `prior`.
    pub(crate) fn of(prior: &ExecutionRow) -> Self {
        Self(prior.id)
    }

    /// The producer identity `logic` carries under this revision.
    fn revise(self, logic: String) -> String {
        format!("revised:{}:{logic}", self.0)
    }
}

/// The identity a producer is recorded by (ADR 0007): the rendered logic
/// hash with a seed's values, else a copy's schema-abstracted logic, with
/// any established producer revision. Without either hash the caller may
/// fall back to the execution's ID.
pub(crate) fn producer_identity(
    node_sql_hash: Option<&str>,
    node_namespace_logic_hash: Option<&str>,
    values_hash: Option<&str>,
    producer_revision: Option<ProducerRevision>,
) -> Option<String> {
    let logic = match (node_sql_hash, node_namespace_logic_hash) {
        (Some(sql), _) => Some(format!("sql:{sql}:{}", values_hash.unwrap_or(""))),
        (None, Some(ns)) => Some(format!("ns:{ns}")),
        (None, None) => None,
    }?;
    Some(match producer_revision {
        Some(revision) => revision.revise(logic),
        None => logic,
    })
}

/// A stored execution: the one read type for the `executions` table. State
/// history reads, reuse candidate selection and the Explain anchor all read
/// rows through [`ExecutionRow::COLUMNS`] and its `FromRow` mapping, so a new
/// column is added in one place.
///
/// Recorded inputs and cached results are decoded when the row is read, but a
/// decode failure stays on the row instead of failing the read: corrupt
/// evidence on a row that is never served cannot fail a request. A caller that
/// relies on that evidence takes the row through [`ExecutionRow::into_checked`].
/// Fields that failed to decode read as empty.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ExecutionRow {
    /// Exact execution's org-scoped decision-audit inputs, loaded only for
    /// Explain. Not an execution column or a candidate/producer identity input.
    pub explain_comparison: Option<crate::explain::TemplateComparison>,
    pub id: i64,
    pub org_id: String,
    pub target_table: String,
    /// The persisted source spelling when the Warehouse provides a distinct
    /// physical spelling for decisions. The SQL column itself stays raw.
    pub raw_target_table: Option<String>,
    pub execution_type: i32,
    pub node_body_hash: Option<String>,
    pub node_configs_hash: Option<String>,
    pub node_macros_hash: Option<String>,
    pub node_sql_hash: Option<String>,
    pub(crate) producer_revision: Option<ProducerRevision>,
    pub(crate) analyzed_copy_proof: Option<crate::analyzed_workload::query::CopyProof>,
    pub(crate) direct_copy_provenance: Option<crate::copy_lifecycle::DirectCopyProvenance>,
    pub(crate) submit_copy_provenance: Option<crate::copy_lifecycle::Provenance>,
    pub node_namespace_logic_hash: Option<String>,
    /// The build's physical binding identity (Snowflake, migration 0034).
    pub node_binding_hash: Option<String>,
    /// Unrendered-template logic hash (NULL outside `compare_unrendered_code`).
    pub node_template_hash: Option<String>,
    pub values_hash: Option<String>,
    pub dialect: String,
    pub table_namespace: Option<String>,
    pub node_unique_id: Option<String>,
    pub last_modified_epoch: Option<i64>,
    pub execution_runtime_ms: Option<i64>,
    pub execution_results: Option<qc::Struct>,
    pub input_tables: Vec<InputTable>,
    pub status: String,
    pub request_id: String,
    /// Set only for clone-origin rows: the physical source this target was
    /// copied from. Enables clone adoption on a later submit.
    pub clone_source_table: Option<String>,
    /// Set only for a client-requested copy (RegisterClone): the upstream
    /// relations its source build recorded, by physical name
    /// ([`CopySourceBuild`]). Explain evidence only; never a decision input.
    pub clone_source_inputs: Option<Vec<String>>,
    /// Set only for a Snowflake copy recorded since #200: the confirmed build
    /// it was made from. A data test reads the copy, while unchanged since
    /// the copy, as that build (`data_test_history`).
    pub clone_source_execution_id: Option<i64>,
    /// Migration 0040: granted pending (`Some(true)`) or recorded already
    /// confirmed (`Some(false)`), and when the server learned of its grant
    /// and confirmation in its organization's write order (#271).
    pub inserted_pending: Option<bool>,
    pub granted_seq: Option<i64>,
    pub confirmed_seq: Option<i64>,
    /// Migration 0040: the epoch the relation's writes are ordered by
    /// (`store::history::PHYSICAL_ORDER`), at least the reported one.
    pub order_epoch: Option<i64>,
    /// A Snowflake data test's versioned history key (#200); `None` on every
    /// other row and on data tests recorded before the key, which never match.
    pub data_test_key: Option<String>,
    /// When the server recorded the confirmation (Unix ms, server clock).
    pub confirmed_at_ms: Option<i64>,
    /// Original submit clock for Explain only; unknown on legacy/Record rows.
    pub display_submitted_at_ms: Option<i64>,
    /// Why recorded inputs or cached results could not be decoded, if they
    /// could not. Raised by [`ExecutionRow::into_checked`].
    pub(crate) undecodable: Undecodable,
}

/// Decode failures of an [`ExecutionRow`]'s stored encodings.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Undecodable {
    input_tables: Option<String>,
    execution_results: Option<String>,
}

impl ExecutionRow {
    /// The identity this execution is recorded by as an Upstream producer
    /// (ADR 0007): the rendered logic hash with a seed's values, else the
    /// copy's schema-abstracted logic, with any established producer
    /// revision, else the execution itself.
    pub(crate) fn producer_identity(&self) -> String {
        producer_identity(
            self.node_sql_hash.as_deref(),
            self.node_namespace_logic_hash.as_deref(),
            self.values_hash.as_deref(),
            self.producer_revision,
        )
        .unwrap_or_else(|| format!("execution:{}", self.id))
    }

    /// Whether this is an ordinary build (no copy origin) of
    /// `execution_type`.
    pub(crate) fn is_ordinary_build_of(&self, execution_type: i32) -> bool {
        self.execution_type == execution_type && crate::copy_lifecycle::ordinary(self)
    }

    /// How this row's build epoch orders against `epoch`; `None` when either
    /// is unknown, which orders nothing.
    pub(crate) fn built_relative_to(&self, epoch: Option<i64>) -> Option<std::cmp::Ordering> {
        self.last_modified_epoch
            .zip(epoch)
            .map(|(built, other)| built.cmp(&other))
    }

    pub(crate) fn retained_producer_revision(
        &self,
        rendered_hash: Option<&str>,
    ) -> Option<ProducerRevision> {
        if self.node_sql_hash.as_deref() == rendered_hash && crate::copy_lifecycle::ordinary(self) {
            self.producer_revision
        } else {
            None
        }
    }

    /// Whether this row records Target relation `relation` in `scope`'s
    /// physical State history scope: its organization, warehouse family and
    /// connection namespace (AGENTS.md reuse invariant 1), with `relation`
    /// compared by physical key.
    pub(crate) fn records_in_scope_of(&self, scope: &ExecutionRow, relation: &str) -> bool {
        self.org_id == scope.org_id
            && warehouse_family(&self.dialect) == warehouse_family(&scope.dialect)
            && crate::execution::non_blank_namespace(self.table_namespace.as_deref())
                == crate::execution::non_blank_namespace(scope.table_namespace.as_deref())
            && crate::warehouse::Warehouse::physical_scope_key(&self.dialect, &self.target_table)
                == crate::warehouse::Warehouse::physical_scope_key(&scope.dialect, relation)
    }

    /// The columns the `FromRow` mapping reads.
    pub(crate) const COLUMNS: &'static str = "id, org_id, target_table, execution_type, \
        node_body_hash, node_configs_hash, node_macros_hash, node_sql_hash, node_namespace_logic_hash, node_template_hash, \
        values_hash, dialect, table_namespace, node_unique_id, last_modified_epoch, \
        execution_runtime_ms, execution_results, input_tables, status, request_id, \
        clone_source_table, clone_source_inputs, display_submitted_at_ms, direct_copy_provenance, submit_copy_provenance, analyzed_copy_proof, producer_revision, \
        clone_source_execution_id, data_test_key, node_binding_hash, \
        inserted_pending, granted_seq, confirmed_seq, order_epoch, \
        (extract(epoch from confirmed_at) * 1000)::bigint AS confirmed_at_ms";

    /// Decode the stored encodings of the recorded inputs (JSONB) and cached
    /// results (protobuf bytes) onto the row, keeping any failure for
    /// [`ExecutionRow::into_checked`].
    pub(crate) fn with_encoded_evidence(
        mut self,
        input_tables: serde_json::Value,
        execution_results: Option<Vec<u8>>,
    ) -> Self {
        match serde_json::from_value::<Vec<InputTable>>(input_tables) {
            Ok(tables) => self.input_tables = tables,
            Err(e) => {
                self.input_tables = Vec::new();
                self.undecodable.input_tables = Some(e.to_string());
            }
        }
        match execution_results
            .map(|bytes| qc::Struct::decode(bytes.as_slice()))
            .transpose()
        {
            Ok(results) => self.execution_results = results,
            Err(e) => {
                self.execution_results = None;
                self.undecodable.execution_results = Some(e.to_string());
            }
        }
        self
    }

    /// The row with its recorded inputs, and with `with_results` its cached
    /// results, proven decodable: a decode failure surfaces here as an error.
    /// With `with_results = false` the cached results are dropped unchecked
    /// (paths that never serve them).
    pub(crate) fn into_checked(mut self, with_results: bool) -> sqlx::Result<Self> {
        let decode_error = |e: String| sqlx::Error::Decode(e.into());
        if let Some(e) = self.undecodable.input_tables.take() {
            return Err(decode_error(e));
        }
        match self.undecodable.execution_results.take() {
            Some(e) if with_results => return Err(decode_error(e)),
            _ if !with_results => self.execution_results = None,
            _ => {}
        }
        Ok(self)
    }
}

impl<'r> sqlx::FromRow<'r, sqlx::postgres::PgRow> for ExecutionRow {
    fn from_row(row: &'r sqlx::postgres::PgRow) -> sqlx::Result<Self> {
        use sqlx::Row;
        let read = ExecutionRow {
            id: row.try_get("id")?,
            org_id: row.try_get("org_id")?,
            target_table: row.try_get("target_table")?,
            execution_type: row.try_get("execution_type")?,
            node_body_hash: row.try_get("node_body_hash")?,
            node_configs_hash: row.try_get("node_configs_hash")?,
            node_macros_hash: row.try_get("node_macros_hash")?,
            node_sql_hash: row.try_get("node_sql_hash")?,
            producer_revision: row.try_get("producer_revision")?,
            analyzed_copy_proof: row
                .try_get::<Option<serde_json::Value>, _>("analyzed_copy_proof")?
                .and_then(|v| serde_json::from_value(v).ok()),
            direct_copy_provenance: row
                .try_get::<Option<serde_json::Value>, _>("direct_copy_provenance")?
                .and_then(|value| serde_json::from_value(value).ok()),
            submit_copy_provenance: row
                .try_get::<Option<serde_json::Value>, _>("submit_copy_provenance")?
                .and_then(|value| serde_json::from_value(value).ok()),
            node_namespace_logic_hash: row.try_get("node_namespace_logic_hash")?,
            node_binding_hash: row.try_get("node_binding_hash")?,
            node_template_hash: row.try_get("node_template_hash")?,
            values_hash: row.try_get("values_hash")?,
            dialect: row.try_get("dialect")?,
            table_namespace: row.try_get("table_namespace")?,
            node_unique_id: row.try_get("node_unique_id")?,
            last_modified_epoch: row.try_get("last_modified_epoch")?,
            execution_runtime_ms: row.try_get("execution_runtime_ms")?,
            status: row.try_get("status")?,
            request_id: row.try_get("request_id")?,
            clone_source_table: row.try_get("clone_source_table")?,
            // Explain evidence only: an undecodable value reads as unknown.
            clone_source_inputs: row
                .try_get::<Option<serde_json::Value>, _>("clone_source_inputs")?
                .and_then(|v| serde_json::from_value(v).ok()),
            clone_source_execution_id: row.try_get("clone_source_execution_id")?,
            inserted_pending: row.try_get("inserted_pending")?,
            granted_seq: row.try_get("granted_seq")?,
            confirmed_seq: row.try_get("confirmed_seq")?,
            order_epoch: row.try_get("order_epoch")?,
            data_test_key: row.try_get("data_test_key")?,
            confirmed_at_ms: row.try_get("confirmed_at_ms")?,
            display_submitted_at_ms: row.try_get("display_submitted_at_ms")?,
            ..ExecutionRow::default()
        };
        let mut read = read.with_encoded_evidence(
            row.try_get("input_tables")?,
            row.try_get("execution_results")?,
        );
        crate::warehouse::Warehouse::from_dialect(&read.dialect).resolve_execution_row(&mut read);
        Ok(read)
    }
}

/// A current confirmed state with the requested logic under another physical
/// name: a candidate source for a result copy.
#[derive(Debug, Clone)]
pub struct CopyCandidate {
    /// The candidate's current confirmed build (`executions.id`).
    pub id: i64,
    pub target_table: String,
    pub execution_type: i32,
    pub table_type: Option<String>,
    pub last_modified_epoch: Option<i64>,
    pub execution_runtime_ms: Option<i64>,
    /// The logic identity the candidate matched, one of the query's.
    pub node_namespace_logic_hash: Option<String>,
    /// The upstream reads its build recorded (empty when undecodable).
    pub input_tables: Vec<InputTable>,
}

impl<'r> sqlx::FromRow<'r, sqlx::postgres::PgRow> for CopyCandidate {
    fn from_row(row: &'r sqlx::postgres::PgRow) -> sqlx::Result<Self> {
        use sqlx::Row;
        Ok(Self {
            id: row.try_get("id")?,
            target_table: row.try_get("target_table")?,
            execution_type: row.try_get("execution_type")?,
            table_type: row.try_get("table_type")?,
            last_modified_epoch: row.try_get("last_modified_epoch")?,
            execution_runtime_ms: row.try_get("execution_runtime_ms")?,
            node_namespace_logic_hash: row.try_get("node_namespace_logic_hash")?,
            // Copy evidence only: an undecodable value proves no read.
            input_tables: serde_json::from_value(row.try_get("input_tables")?).unwrap_or_default(),
        })
    }
}

/// What [`Store::find_seed_copy_candidates`] selects: up to `limit` current
/// seed loads with this reuse identity under other names in the namespace,
/// newest first, after skipping the first `offset` (#91).
#[derive(Debug, Clone, Copy)]
pub struct SeedCopyCandidateQuery<'a> {
    pub table_namespace: &'a str,
    /// The seed logic hash (`executions.node_sql_hash`).
    pub seed_logic_hash: &'a str,
    pub values_hash: &'a str,
    pub exclude_target: &'a str,
    pub dialect: &'a str,
    pub limit: i64,
    pub offset: i64,
}

/// What [`Store::find_copy_candidates`] selects: up to `limit` current
/// equivalents, newest build first. More than one, because candidates can
/// still be rejected after the read (relation check, provenance walk,
/// freshness judgment).
#[derive(Debug, Clone, Copy)]
pub struct CopyCandidateQuery<'a> {
    pub table_namespace: &'a str,
    /// A candidate has any of these logic identities.
    pub node_namespace_logic_hashes: &'a [&'a str],
    /// `None`: an equivalent of any execution type.
    pub execution_type: Option<i32>,
    pub exclude_target: &'a str,
    pub dialect: &'a str,
    pub limit: i64,
}

/// The current state a client-requested copy's source must have
/// ([`Store::find_current_copy_source`]): a confirmed build (not itself a
/// copy) of this execution type, table type and node hash at this epoch.
#[derive(Debug, Clone, Copy)]
pub struct CopySourceQuery<'a> {
    pub source: &'a str,
    pub table_namespace: &'a str,
    pub dialect: &'a str,
    pub execution_type: i32,
    pub last_modified_epoch: i64,
    pub table_type: &'a str,
    pub node_hash: &'a str,
}

/// A node's recorded comparison state for `state:*` selectors, keyed by the
/// logical (org, project_id, target env, node_unique_id). Mirrors the client's
/// `DbtNodeData` hashes; the hosted service records them verbatim and the
/// selector compares against them (verified live — see `selector.rs`).
#[derive(Debug, Clone)]
pub struct NodeStateUpsert {
    pub org_id: String,
    pub project_id: String,
    pub target_name: String,
    pub node_unique_id: String,
    pub node_body_hash: Option<String>,
    pub node_configs_hash: Option<String>,
    pub node_persisted_descriptions_hash: Option<String>,
    pub node_macros_hash: Option<String>,
    pub node_contract_hash: Option<String>,
    pub node_database_representation: Option<String>,
    /// Legacy selector snapshot metadata, retained for existing persisted rows.
    /// Deferral reads confirmed executions with their own logical scope.
    /// NULL for data tests (empty target).
    pub target_table: Option<String>,
}

/// Publication result of a correlated confirmation. Existing evidence is immutable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Confirmation {
    Published,
    AlreadyConfirmed,
    InvalidOutcome,
    Missing,
}

#[derive(Debug)]
pub struct Store {
    pool: PgPool,
    /// Count of best-effort `node_states` writes that FAILED (DB error). The
    /// selector comparison store is written best-effort on every Submit so a
    /// store outage never fails the SKIP/EXECUTE/CLONE decision path — but a
    /// silent failure would let the execution ledger advance while `state:*`
    /// selectors read a stale baseline. This counter makes that observable
    /// (surface it as a metric/alert in deployment) and is asserted by the
    /// `selector_state_write_failures_are_observable` offline test. It is NOT a
    /// correctness signal for a single request; it is an operational health gauge.
    selector_write_failures: std::sync::atomic::AtomicU64,
}

impl Store {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            selector_write_failures: std::sync::atomic::AtomicU64::new(0),
        }
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Current count of failed best-effort selector-state writes.
    pub fn selector_write_failures(&self) -> u64 {
        self.selector_write_failures
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub(crate) fn count_selector_write_failure(&self) {
        self.selector_write_failures
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// `n` new `executions.id` values, for rows written later
    /// ([`ExecutionWrite::id`]).
    pub(crate) async fn allocate_execution_ids(&self, n: usize) -> sqlx::Result<Vec<i64>> {
        sqlx::query_scalar("SELECT nextval('executions_id_seq') FROM generate_series(1, $1)")
            .bind(n as i64)
            .fetch_all(&self.pool)
            .await
    }

    /// Insert one execution row (Submit and RegisterClone pending rows).
    pub(crate) async fn insert_execution(&self, row: &ExecutionWrite) -> sqlx::Result<()> {
        Self::insert_row(&self.pool, row).await
    }

    /// Insert a batch of fully-confirmed executions AND their selector
    /// `node_states` upserts in a SINGLE transaction. Either everything commits
    /// or nothing does: a failure writing either table rolls back BOTH.
    ///
    /// Review #2 finding 5 (full atomicity): previously the executions batch
    /// committed and THEN best-effort `node_states` upserts ran outside the
    /// transaction, so a logical-state write failure left a durable execution
    /// row with no corresponding selector/deferral state (`records_stored=1`,
    /// zero selector rows). Writing both in one
    /// transaction makes a successful `RecordExecutions` publish execution and
    /// logical state consistently — a `node_states` fault now rolls the whole
    /// request back and surfaces as an error, rather than a silent partial
    /// publish. Returns the number of execution rows inserted.
    pub(crate) async fn insert_confirmed_batch_with_node_states(
        &self,
        records: &[ExecutionWrite],
        node_states: &[NodeStateUpsert],
    ) -> sqlx::Result<u32> {
        let mut tx = self.pool.begin().await?;
        for row in records {
            Self::insert_row(&mut *tx, row).await?;
        }
        for n in node_states {
            Self::upsert_node_state_tx(&mut tx, n).await?;
        }
        tx.commit().await?;
        Ok(records.len() as u32)
    }

    /// Insert one execution row: pending rows carry no outcome, confirmed rows
    /// carry theirs and are stamped `confirmed_at`.
    async fn insert_row<'e>(
        executor: impl sqlx::PgExecutor<'e>,
        row: &ExecutionWrite,
    ) -> sqlx::Result<()> {
        let e = &row.evidence;
        let outcome = row.status.outcome();
        let input_tables =
            serde_json::to_value(e.raw_input_tables.as_ref().unwrap_or(&e.input_tables))
                .unwrap_or_default();
        sqlx::query(
            r#"
            -- The next value of the organization's write order (#271,
            -- migration 0040).
            WITH next_write AS (
                INSERT INTO write_order (org_id, seq) VALUES ($1, 1)
                ON CONFLICT (org_id) DO UPDATE SET seq = write_order.seq + 1
                RETURNING seq
            )
            INSERT INTO executions (
                id, org_id, target_table, execution_type, node_hash, node_body_hash,
                node_configs_hash, node_contract_hash, node_unique_id, table_namespace,
                dialect, input_tables, values_hash, status, request_id,
                execution_decision_id, node_sql_hash, project_id, node_namespace_logic_hash,
                clone_source_table, node_template_hash, last_modified_epoch, table_type,
                execution_runtime_ms, execution_results, confirmed_at, clone_source_inputs,
                node_profile_name, node_project_name, node_target_name, display_submitted_at_ms, node_macros_hash, direct_copy_provenance, submit_copy_provenance, analyzed_copy_proof, producer_revision,
                data_test_key, clone_source_execution_id, principal_id, node_binding_hash,
                fallback_input_tables, inserted_pending, granted_seq, confirmed_seq,
                order_epoch
            ) VALUES (COALESCE($41::bigint, nextval('executions_id_seq')),
                      $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,
                      $21,$22,$23,$24,CASE WHEN $25 THEN now() END,$26,$27,$28,$29,$30,$31,$32,$33,$34,
                      $35,$36,$37,$38,$39,$40, NOT $25,
                      (SELECT seq FROM next_write),
                      CASE WHEN $25 THEN (SELECT seq FROM next_write) END,
                      -- A recorded outcome: no grant, so nothing is known to
                      -- precede it.
                      CASE WHEN $25 THEN $21::bigint END)
            "#,
        )
        .bind(&e.org_id)
        .bind(e.raw_target_table.as_deref().unwrap_or(&e.target_table))
        .bind(e.execution_type)
        .bind(&e.node_hash)
        .bind(&e.node_body_hash)
        .bind(&e.node_configs_hash)
        .bind(&e.node_contract_hash)
        .bind(&e.node_unique_id)
        .bind(crate::execution::non_blank_namespace(
            e.table_namespace.as_deref(),
        ))
        .bind(&e.dialect)
        .bind(input_tables)
        .bind(&e.values_hash)
        .bind(row.status.as_str())
        .bind(&row.request_id)
        .bind(&row.execution_decision_id)
        .bind(&e.node_sql_hash)
        .bind(&e.project_id)
        .bind(&e.node_namespace_logic_hash)
        .bind(&e.clone_source_table)
        .bind(&e.node_template_hash)
        .bind(outcome.and_then(|o| o.last_modified_epoch))
        .bind(outcome.and_then(|o| o.table_type.as_deref()))
        .bind(
            outcome
                .and_then(|o| o.execution_runtime_ms)
                .or(e.inherited_runtime_ms),
        )
        .bind(
            outcome
                .and_then(|o| o.execution_results.as_ref())
                .map(Message::encode_to_vec),
        )
        .bind(outcome.is_some())
        .bind(
            e.clone_source_inputs
                .as_ref()
                .map(|names| serde_json::json!(names)),
        )
        .bind(&e.node_profile_name)
        .bind(&e.node_project_name)
        .bind(&e.node_target_name)
        .bind(e.display_submitted_at_ms)
        .bind(&e.node_macros_hash)
        .bind(e.direct_copy_provenance.as_ref().map(|p| serde_json::to_value(p).expect("serialize direct provenance")))
        .bind(e.submit_copy_provenance.as_ref().map(|p| serde_json::to_value(p).expect("serialize submit provenance")))
        .bind(e.analyzed_copy_proof.as_ref().map(|p| serde_json::to_value(p).expect("serialize analyzed proof")))
        .bind(e.producer_revision)
        .bind(&e.data_test_key)
        .bind(e.clone_source_execution_id)
        .bind(e.principal.as_ref().map(|p| p.as_str()))
        .bind(&e.node_binding_hash)
        .bind(
            e.fallback_input_tables
                .as_ref()
                .map(|inputs| serde_json::to_value(inputs).unwrap_or_default()),
        )
        .bind(row.id)
        .execute(executor)
        .await?;
        Ok(())
    }

    /// Mark a pending execution confirmed, recording the outcome. Semantics
    /// (pinned by captured public lifecycle controls):
    ///
    ///   * The outcome fields are written ONLY on the pending→confirmed
    ///     transition. A `request_id` that is already confirmed is NOT mutated —
    ///     the first confirm's recorded `last_modified_epoch`/runtime is stable,
    ///     so a late/duplicate confirm cannot silently rewrite skippable history.
    ///   * Distinguishes publication, an immutable already-confirmed row, and
    ///     an unknown request, so the adapter can preserve hosted statuses.
    ///
    /// Scoped by `org_id` to honor the global org-isolation invariant, even
    /// though `request_id` is a unique server-minted UUID.
    #[allow(clippy::too_many_arguments)] // Mirrors the correlated wire outcome fields.
    pub async fn confirm(
        &self,
        org_id: &str,
        request_id: &str,
        last_modified_epoch: Option<i64>,
        table_type: Option<&str>,
        execution_runtime_ms: Option<i64>,
        execution_results: Option<&qc::Struct>,
        failed_to_clone: bool,
        confirmed_at_ms: i64,
    ) -> sqlx::Result<Confirmation> {
        // Transition pending→confirmed, writing the outcome exactly once.
        let affected = sqlx::query(
            r#"
            -- The next value of the write order, taken only when there is
            -- a pending row to confirm.
            WITH next_write AS (
                INSERT INTO write_order (org_id, seq)
                SELECT $1, 1 WHERE EXISTS (
                    SELECT 1 FROM executions
                    WHERE org_id = $1 AND request_id = ($2::uuid)::text AND status = 'pending')
                ON CONFLICT (org_id) DO UPDATE SET seq = write_order.seq + 1
                RETURNING seq
            ), frozen_sources AS (
                SELECT pending_copy.id, proof.kind,
                    current_source.last_modified_epoch AS source_epoch,
                    EXISTS (
                        SELECT 1
                        WHERE to_jsonb(current_source.id) = proof.body->'source_execution_id'
                          AND to_jsonb(current_source.last_modified_epoch) = proof.body->'source_epoch'
                          AND NOT EXISTS (
                              SELECT 1 FROM executions pending
                              WHERE pending.org_id = pending_copy.org_id
                                AND pending.warehouse_family = pending_copy.warehouse_family
                                AND NULLIF(pending.table_namespace, '') IS NOT DISTINCT FROM NULLIF(pending_copy.table_namespace, '')
                                AND to_jsonb(pending.physical_target_key) = proof.body->'source_physical_key'
                                AND pending.status = 'pending'
                          )
                          -- Nor a confirmed copy into the source whose order
                          -- with its current build the write order does not
                          -- establish (`Store::rows_unknown`, #271).
                          AND NOT EXISTS (
                              SELECT 1 FROM executions c
                              WHERE c.org_id = pending_copy.org_id
                                AND c.warehouse_family = pending_copy.warehouse_family
                                AND NULLIF(c.table_namespace, '') IS NOT DISTINCT FROM NULLIF(pending_copy.table_namespace, '')
                                AND to_jsonb(c.physical_target_key) = proof.body->'source_physical_key'
                                AND c.id <> current_source.id
                                AND c.status = 'confirmed' AND c.clone_source_table IS NOT NULL
                                AND NOT (current_source.inserted_pending AND c.confirmed_seq < current_source.granted_seq)
                                AND NOT (c.inserted_pending AND current_source.confirmed_seq < c.granted_seq)
                          )
                    ) AS source_current
                FROM executions pending_copy
                CROSS JOIN LATERAL (VALUES
                    ('direct', pending_copy.direct_copy_provenance),
                    ('submit', pending_copy.submit_copy_provenance)
                ) proof(kind, body)
                LEFT JOIN LATERAL (
                    SELECT source.id, source.last_modified_epoch, source.inserted_pending,
                        source.granted_seq, source.confirmed_seq
                    FROM executions source
                    WHERE proof.body IS NOT NULL
                      AND source.org_id = pending_copy.org_id
                      AND source.warehouse_family = pending_copy.warehouse_family
                      AND NULLIF(source.table_namespace, '') IS NOT DISTINCT FROM NULLIF(pending_copy.table_namespace, '')
                      AND to_jsonb(source.physical_target_key) = proof.body->'source_physical_key'
                      AND source.status = 'confirmed'
                    -- The relation's physical order (`PHYSICAL_ORDER`, #271).
                    ORDER BY source.order_epoch DESC NULLS FIRST,
                             source.last_modified_epoch DESC NULLS FIRST,
                             source.confirmed_seq DESC NULLS LAST,
                             source.confirmed_at DESC NULLS LAST, source.id DESC
                    LIMIT 1
                ) current_source ON TRUE
                WHERE pending_copy.org_id = $1
                  AND pending_copy.request_id = ($2::uuid)::text
                  AND pending_copy.status = 'pending'
            ), publication AS (
                SELECT id,
                    bool_or(kind = 'direct' AND source_current) AS direct_current,
                    -- Automatic copy additionally requires a completion
                    -- epoch no earlier than its source; direct v1 did not.
                    bool_or(kind = 'submit' AND source_current
                        AND $3::bigint >= source_epoch) AS submit_current
                FROM frozen_sources GROUP BY id
            )
            UPDATE executions
            SET status = 'confirmed',
                last_modified_epoch = $3,
                table_type = $4,
                -- A client-requested copy keeps its source build's runtime
                -- (inherited when it was registered) unless the confirmation
                -- reports one (#93).
                execution_runtime_ms = CASE
                    WHEN $7 THEN $5
                    ELSE COALESCE($5, execution_runtime_ms) END,
                execution_results = $6,
                clone_source_table = CASE WHEN $7 THEN NULL ELSE clone_source_table END,
                -- A failed copy's fallback build read its submit's inputs,
                -- not those of the build the copy would have held (#264).
                input_tables = CASE
                    WHEN $7 AND fallback_input_tables IS NOT NULL THEN fallback_input_tables
                    ELSE input_tables END,
                fallback_input_tables = NULL,
                clone_source_inputs = CASE WHEN $7 THEN NULL ELSE clone_source_inputs END,
                clone_source_execution_id = CASE WHEN $7 THEN NULL ELSE clone_source_execution_id END,
                -- When this confirmation was learned (#271, migration 0040).
                confirmed_seq = (SELECT seq FROM next_write),
                -- Ordered strictly after every write of the relation that had
                -- finished before this one was granted.
                order_epoch = CASE WHEN $3::bigint IS NULL THEN NULL ELSE GREATEST($3::bigint, 1 + (
                    SELECT before.order_epoch FROM executions before
                    WHERE before.org_id = executions.org_id
                      AND before.warehouse_family = executions.warehouse_family
                      AND before.physical_target_key = executions.physical_target_key
                      AND NULLIF(before.table_namespace, '') IS NOT DISTINCT FROM NULLIF(executions.table_namespace, '')
                      AND before.status = 'confirmed'
                      AND before.order_epoch IS NOT NULL
                      AND before.confirmed_seq < executions.granted_seq
                    ORDER BY before.order_epoch DESC NULLS FIRST
                    LIMIT 1)) END,
                -- A registered Databricks copy must still refer to the same
                -- current physical source at publication. A raced source write
                -- invalidates adoption evidence, without inventing a hosted
                -- source-epoch response field or changing Confirm's shape.
                direct_copy_provenance = CASE
                    WHEN $7 THEN NULL
                    WHEN clone_source_table IS NOT NULL AND direct_copy_provenance IS NOT NULL
                        AND NOT publication.direct_current THEN NULL
                    WHEN clone_source_table IS NOT NULL AND direct_copy_provenance->>'version' = '2'
                        THEN jsonb_set(direct_copy_provenance, '{published}',
                            to_jsonb(publication.direct_current AND $3::bigint >=
                                (direct_copy_provenance->>'source_epoch')::bigint))
                    ELSE direct_copy_provenance END,
                submit_copy_provenance = CASE
                    WHEN $7 THEN NULL
                    WHEN submit_copy_provenance IS NULL THEN NULL
                    ELSE jsonb_set(submit_copy_provenance, '{published}', to_jsonb(publication.submit_current)) END,
                node_namespace_logic_hash = CASE
                    WHEN $7 AND node_sql_hash IS NULL THEN NULL
                    ELSE node_namespace_logic_hash END,
                confirmed_at = to_timestamp($8::double precision / 1000.0)
            FROM publication
            WHERE executions.id = publication.id
              AND org_id = $1
              AND request_id = ($2::uuid)::text
              AND status = 'pending'
              AND ((target_table <> '') = ($3::bigint IS NOT NULL))
            "#,
        )
        .bind(org_id)
        .bind(request_id)
        .bind(last_modified_epoch)
        .bind(table_type)
        .bind(execution_runtime_ms)
        .bind(execution_results.map(Message::encode_to_vec))
        .bind(failed_to_clone)
        .bind(confirmed_at_ms)
        .execute(&self.pool)
        .await?
        .rows_affected();

        if affected > 0 {
            return Ok(Confirmation::Published);
        }

        // No pending row updated: either already confirmed
        // or genuinely unknown. Distinguish without mutating the outcome.
        let status: Option<String> = sqlx::query_scalar(
            r#"
            SELECT status FROM executions
            WHERE org_id = $1 AND request_id = ($2::uuid)::text
            LIMIT 1
            "#,
        )
        .bind(org_id)
        .bind(request_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(match status.as_deref() {
            Some("pending") => Confirmation::InvalidOutcome,
            Some(_) => Confirmation::AlreadyConfirmed,
            None => Confirmation::Missing,
        })
    }

    /// Upsert a node's comparison state for `state:*` selectors (latest wins),
    /// keyed by the logical (org, project_id, target env, node_unique_id). Called
    /// on every Submit/Record that carries a `dbt_node_state`, so a real build in
    /// the defer-to env seeds the state a later selector reads. See
    /// `selector.rs` and migration 0009.
    pub async fn upsert_node_state(&self, n: &NodeStateUpsert) -> sqlx::Result<()> {
        let mut tx = self.pool.begin().await?;
        Self::upsert_node_state_tx(&mut tx, n).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Upsert a node's comparison state inside an open transaction (shared by
    /// the standalone `upsert_node_state` and the atomic record batch).
    async fn upsert_node_state_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        n: &NodeStateUpsert,
    ) -> sqlx::Result<()> {
        sqlx::query(
            r#"
            INSERT INTO node_states (
                org_id, project_id, target_name, node_unique_id,
                node_body_hash, node_configs_hash, node_persisted_descriptions_hash,
                node_macros_hash, node_contract_hash, node_database_representation,
                target_table, updated_at
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11, now())
            ON CONFLICT (org_id, project_id, target_name, node_unique_id) DO UPDATE SET
                node_body_hash = EXCLUDED.node_body_hash,
                node_configs_hash = EXCLUDED.node_configs_hash,
                node_persisted_descriptions_hash = EXCLUDED.node_persisted_descriptions_hash,
                node_macros_hash = EXCLUDED.node_macros_hash,
                node_contract_hash = EXCLUDED.node_contract_hash,
                node_database_representation = EXCLUDED.node_database_representation,
                target_table = EXCLUDED.target_table,
                updated_at = now()
            "#,
        )
        .bind(&n.org_id)
        .bind(&n.project_id)
        .bind(&n.target_name)
        .bind(&n.node_unique_id)
        .bind(&n.node_body_hash)
        .bind(&n.node_configs_hash)
        .bind(&n.node_persisted_descriptions_hash)
        .bind(&n.node_macros_hash)
        .bind(&n.node_contract_hash)
        .bind(&n.node_database_representation)
        .bind(&n.target_table)
        .execute(&mut **tx)
        .await?;
        Ok(())
    }

    /// Fetch the recorded comparison state for the given node ids within one
    /// (org, project_id, target env) scope. Nodes with no row are absent from
    /// the map (the selector treats them as `new`). Scoped by `org_id` per the
    /// global org-isolation invariant.
    pub async fn fetch_node_states(
        &self,
        org_id: &str,
        project_id: &str,
        target_name: &str,
        node_unique_ids: &[String],
    ) -> sqlx::Result<std::collections::HashMap<String, crate::selector::RecordedNode>> {
        use crate::selector::RecordedNode;
        type Row = (
            String,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
        );
        let rows: Vec<Row> = sqlx::query_as(
            r#"
            SELECT node_unique_id, node_body_hash, node_configs_hash,
                   node_persisted_descriptions_hash, node_macros_hash,
                   node_contract_hash, node_database_representation
            FROM node_states
            WHERE org_id = $1 AND project_id = $2 AND target_name = $3
              AND node_unique_id = ANY($4)
            "#,
        )
        .bind(org_id)
        .bind(project_id)
        .bind(target_name)
        .bind(node_unique_ids)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|(uid, body, configs, pd, macros, contract, repr)| {
                (
                    uid,
                    RecordedNode {
                        node_body_hash: body,
                        node_configs_hash: configs,
                        node_persisted_descriptions_hash: pd,
                        node_macros_hash: macros,
                        node_contract_hash: contract,
                        node_database_representation: repr,
                    },
                )
            })
            .collect())
    }

    /// Hosted deferral resolves confirmed outcomes by profile and either a
    /// stable project ID or project name. A pending or failed execution cannot
    /// publish a relation. Scope keys are exact wire strings; the request has
    /// no warehouse/namespace field. Selector state remains independent.
    pub async fn resolve_confirmed_deferred_fqns(
        &self,
        org_id: &str,
        profile_name: &str,
        project_name: &str,
        project_id: Option<&str>,
        target_name: &str,
        node_unique_ids: &[String],
    ) -> sqlx::Result<std::collections::HashMap<String, String>> {
        let rows: Vec<(String, String)> = sqlx::query_as(
            r#"
            SELECT DISTINCT ON (node_unique_id) node_unique_id, target_table
            FROM executions
            WHERE org_id = $1 AND node_profile_name = $2
              AND (($4::text IS NULL AND node_project_name = $3) OR project_id = $4)
              AND node_target_name = $5 AND node_unique_id = ANY($6)
              AND status = 'confirmed' AND target_table <> ''
            ORDER BY node_unique_id, confirmed_at DESC, id DESC
            "#,
        )
        .bind(org_id)
        .bind(profile_name)
        .bind(project_name)
        .bind(project_id)
        .bind(target_name)
        .bind(node_unique_ids)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().collect())
    }

    /// Fetch the persisted `node_decisions` rows for the requested
    /// `execution_decision_id`s, scoped by `org_id`, for `GetExplainMessages`
    /// re-derivation (ADR 0005). Returns at most one row per id (the capture
    /// writes one decision per id); ids absent from the store (untracked nodes)
    /// are simply omitted — the caller builds no message for them. Org scoping
    /// is mandatory (AGENTS.md): never read another tenant's decisions.
    pub async fn fetch_explain_decisions(
        &self,
        org_id: &str,
        execution_decision_ids: &[String],
    ) -> sqlx::Result<Vec<ExplainDecisionRow>> {
        if execution_decision_ids.is_empty() {
            return Ok(Vec::new());
        }
        // DISTINCT ON keeps one row per id (the latest by id) in case a best-
        // effort capture wrote more than once for the same decision id.
        let mut rows: Vec<ExplainDecisionRow> = sqlx::query_as(
            r#"
            SELECT DISTINCT ON (execution_decision_id)
                   execution_decision_id, decision, execution_type, dialect,
                   decision_description, is_stale, target_table, clone_source,
                   input_tables, matched_execution_id, decision_reason,
                   freshness_tolerance_ms, build_age_ms, skip_rejection_reason,
                   unmatched_execution_id, reads_relation, query_dependencies, display_submitted_at_ms, template_comparison,
                   rendered_volatile_values, volatile_evaluation_requested,
                   volatile_rerun_form, anchor_input_tables,
                   (SELECT jsonb_build_object(
                       'target_table', held.target_table,
                       'input_tables', held.input_tables
                    )
                    FROM executions held
                    WHERE held.org_id = node_decisions.org_id
                      AND held.id = node_decisions.copy_source_build_id
                   ) AS copy_source_build
            FROM node_decisions
            WHERE org_id = $1
              AND execution_decision_id = ANY($2)
            ORDER BY execution_decision_id, id DESC
            "#,
        )
        .bind(org_id)
        .bind(execution_decision_ids)
        .fetch_all(&self.pool)
        .await?;

        // The matched `executions` anchors (ADR 0005 / ticket #30) and the
        // unmatched latest builds (migration 0017): the builds the explain
        // generator re-derives freshness against, read as complete rows.
        // Org-scoped like the decisions (AGENTS.md).
        let matched: Vec<i64> = rows
            .iter()
            .flat_map(|r| [r.matched_execution_id, r.unmatched_execution_id])
            .flatten()
            .collect();
        if matched.is_empty() {
            return Ok(rows);
        }
        let mut anchors: Vec<ExecutionRow> = sqlx::query_as(&format!(
            "SELECT {} FROM executions WHERE org_id = $1 AND id = ANY($2)",
            ExecutionRow::COLUMNS
        ))
        .bind(org_id)
        .bind(&matched)
        .fetch_all(&self.pool)
        .await?;
        // Only exact execution/request correlations selected above. No older
        // matching workload, relation or logical identity is consulted.
        let request_ids: Vec<_> = anchors
            .iter()
            .map(|anchor| anchor.request_id.clone())
            .collect();
        let comparisons: Vec<(String, Option<serde_json::Value>)> = sqlx::query_as(
            "SELECT DISTINCT ON (request_id) request_id, template_comparison FROM node_decisions \
             WHERE org_id = $1 AND request_id = ANY($2) ORDER BY request_id, id DESC",
        )
        .bind(org_id)
        .bind(&request_ids)
        .fetch_all(&self.pool)
        .await?;
        let comparisons: std::collections::HashMap<_, _> = comparisons.into_iter().collect();
        for anchor in &mut anchors {
            anchor.explain_comparison = comparisons
                .get(&anchor.request_id)
                .and_then(|value| value.clone())
                .and_then(|value| serde_json::from_value(value).ok());
        }
        let anchors: std::collections::HashMap<i64, ExecutionRow> =
            anchors.into_iter().map(|a| (a.id, a)).collect();
        for row in &mut rows {
            row.matched_execution = row
                .matched_execution_id
                .and_then(|id| anchors.get(&id).cloned());
            row.unmatched_execution = row
                .unmatched_execution_id
                .and_then(|id| anchors.get(&id).cloned());
        }
        Ok(rows)
    }
}

/// A `node_decisions` row projected for explain re-derivation (ADR 0005), with
/// its matched `executions` anchor (ticket #30) when one was recorded.
#[derive(sqlx::FromRow)]
pub struct ExplainDecisionRow {
    pub display_submitted_at_ms: Option<i64>,
    pub template_comparison: Option<serde_json::Value>,
    pub dialect: Option<String>,
    pub execution_decision_id: Option<String>,
    pub decision: String,
    pub execution_type: i32,
    pub decision_description: Option<String>,
    pub is_stale: bool,
    pub target_table: Option<String>,
    pub clone_source: Option<String>,
    /// The held build's target and recorded inputs, scoped to this decision.
    pub copy_source_build: Option<serde_json::Value>,
    pub input_tables: serde_json::Value,
    pub query_dependencies: serde_json::Value,
    /// The matched prior `executions` row id (NULL when the decision matched no
    /// prior build — first-build/fingerprint-miss EXECUTE or CLONE).
    pub matched_execution_id: Option<i64>,
    /// The decision reason's stored string (ADR 0006); NULL only for a row
    /// written before it was persisted.
    pub decision_reason: Option<String>,
    /// The node's Lag tolerance and the reuse candidate's build age at
    /// decision time (ADR 0007); NULL before they were persisted.
    pub freshness_tolerance_ms: Option<i64>,
    pub build_age_ms: Option<i64>,
    /// The decision's wire skip rejection code (migration 0016).
    pub skip_rejection_reason: Option<i32>,
    /// Migration 0017: for a rebuild without a matched build, the latest
    /// build in scope, whose identity did not match.
    pub unmatched_execution_id: Option<i64>,
    /// Migration 0019: for a view, whether its SQL reads a relation.
    pub reads_relation: Option<bool>,
    /// Migration 0027: the values the decision's Volatile evaluation
    /// rendered, as returned. NULL when none were, and before the migration.
    pub rendered_volatile_values: Option<serde_json::Value>,
    /// Migration 0028: whether the SQL submit requested Volatile evaluation.
    /// NULL for other decisions, and before the migration.
    pub volatile_evaluation_requested: Option<bool>,
    /// Migration 0037: the captured form of a rerun refused for its
    /// volatile SQL (#211). NULL otherwise, and before the migration.
    pub volatile_rerun_form: Option<String>,
    /// Migration 0038: the inputs the decision judged a client-requested
    /// copy anchor with (#271). NULL for every other anchor, and before the
    /// migration.
    pub anchor_input_tables: Option<serde_json::Value>,
    /// The complete `executions` row `matched_execution_id` names, loaded by
    /// [`Store::fetch_explain_decisions`].
    #[sqlx(skip)]
    pub matched_execution: Option<ExecutionRow>,
    /// The complete `executions` row `unmatched_execution_id` names.
    #[sqlx(skip)]
    pub unmatched_execution: Option<ExecutionRow>,
}

impl ExplainDecisionRow {
    /// The persisted decision reason. `None` for a NULL or unknown stored
    /// value, either of which renders no Explain tree.
    pub fn decision_reason(&self) -> Option<crate::decision::DecisionReason> {
        self.decision_reason
            .as_deref()
            .and_then(crate::decision::DecisionReason::from_stored)
    }

    /// The decision's Volatile evaluation, from its three columns.
    pub fn volatile_evaluation(&self) -> crate::volatile_evaluation::Evidence {
        crate::volatile_evaluation::Evidence::stored(
            self.rendered_volatile_values.clone(),
            self.volatile_evaluation_requested,
            self.volatile_rerun_form.as_deref(),
        )
    }

    /// Decode the JSONB `input_tables` column into the typed shape.
    pub fn input_tables(&self) -> Vec<InputTable> {
        serde_json::from_value::<Vec<InputTable>>(self.input_tables.clone()).unwrap_or_default()
    }

    /// The matched `executions` anchor row (ADR 0005 / ticket #30) for the
    /// explain freshness subtree, when the decision recorded one. `None` when
    /// no prior build was matched (the EXECUTE first-build / CLONE cases ADR
    /// 0005 leaves NULL), in which case the generator renders the
    /// anchor-independent tree.
    pub fn anchor(&self) -> Option<ExecutionRow> {
        let mut anchor = self.matched_execution.clone()?;
        // Re-derive against the same inputs the decision judged it with. A
        // client-requested copy records none: the decision persisted those
        // of the build it holds (#271). A decision recorded before then
        // substituted the decision-time inputs (one shared rule).
        let judged = self
            .anchor_input_tables
            .as_ref()
            .filter(|_| crate::copy_lifecycle::registered_without_inputs(&anchor))
            .and_then(|value| serde_json::from_value::<Vec<InputTable>>(value.clone()).ok());
        match judged {
            Some(inputs) => anchor.input_tables = inputs,
            None => crate::copy_lifecycle::adopt_current_inputs(&mut anchor, &self.input_tables()),
        }
        Some(anchor)
    }

    /// The unmatched latest build (migration 0017), as recorded. A
    /// client-requested copy records no inputs of its own: the decision-time
    /// inputs stand in, as for [`anchor`](Self::anchor) (VERIFIED LIVE
    /// 2026-11-11, explain_copy_logic_mismatch.jsonl: SHAPE 7 over a copy
    /// lists each upstream FRESH since the copy).
    pub fn unmatched(&self) -> Option<ExecutionRow> {
        let mut unmatched = self.unmatched_execution.clone()?;
        crate::copy_lifecycle::adopt_current_inputs(&mut unmatched, &self.input_tables());
        Some(unmatched)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decision_row(anchor_node_sql_hash: Option<&str>) -> ExplainDecisionRow {
        ExplainDecisionRow {
            display_submitted_at_ms: None,
            template_comparison: None,
            rendered_volatile_values: None,
            volatile_evaluation_requested: None,
            volatile_rerun_form: None,
            anchor_input_tables: None,
            dialect: None,
            execution_decision_id: Some("d".into()),
            decision: "skip".into(),
            execution_type: 1,
            decision_description: None,
            is_stale: false,
            target_table: Some("T".into()),
            clone_source: None,
            copy_source_build: None,
            input_tables: serde_json::json!([{ "name": "UP", "last_modified_epoch": 5 }]),
            query_dependencies: serde_json::json!([]),
            matched_execution_id: Some(1),
            decision_reason: Some("reused.fresh".into()),
            freshness_tolerance_ms: None,
            build_age_ms: None,
            skip_rejection_reason: None,
            unmatched_execution_id: None,
            reads_relation: None,
            matched_execution: Some(ExecutionRow {
                id: 1,
                org_id: "o".into(),
                target_table: "T".into(),
                execution_type: 1,
                node_sql_hash: anchor_node_sql_hash.map(str::to_owned),
                last_modified_epoch: Some(10),
                input_tables: Vec::new(),
                status: "confirmed".into(),
                clone_source_table: Some("PROD.T".into()),
                ..ExecutionRow::default()
            }),
            unmatched_execution: None,
        }
    }

    /// Explain re-derives against the same recorded inputs the decision used
    /// (`copy_lifecycle::adopt_current_inputs`): substituted for a
    /// client-requested copy, kept as recorded for a SQL-submit copy.
    #[test]
    fn explain_anchor_applies_the_decision_input_rule() {
        let register_clone = decision_row(None).anchor().unwrap();
        assert_eq!(register_clone.input_tables.len(), 1);
        assert_eq!(register_clone.input_tables[0].name, "UP");

        let sql_copy = decision_row(Some("h")).anchor().unwrap();
        assert!(sql_copy.input_tables.is_empty());
    }

    /// A client-requested copy anchor the decision judged with the inputs of
    /// the build it holds (#271) is re-derived with exactly those, not with
    /// the decision-time inputs at the copy's epoch.
    #[test]
    fn explain_anchor_reads_the_inputs_a_copy_was_judged_with() {
        let mut row = decision_row(None);
        row.anchor_input_tables =
            Some(serde_json::json!([{ "name": "PROD.UP", "last_modified_epoch": 3 }]));
        let judged = row.anchor().unwrap();
        assert_eq!(judged.input_tables.len(), 1);
        assert_eq!(judged.input_tables[0].name, "PROD.UP");
        assert_eq!(judged.input_tables[0].last_modified_epoch, Some(3));

        // Only a client-requested copy records none of its own.
        let mut sql_copy = decision_row(Some("h"));
        sql_copy.anchor_input_tables = row.anchor_input_tables.clone();
        assert!(sql_copy.anchor().unwrap().input_tables.is_empty());
    }

    /// The same rule for the unmatched latest build SHAPE 7 is judged
    /// against: a client-requested copy the submit could not adopt.
    #[test]
    fn explain_unmatched_applies_the_decision_input_rule() {
        let unmatched = |anchor_node_sql_hash| {
            let mut row = decision_row(anchor_node_sql_hash);
            row.unmatched_execution = row.matched_execution.take();
            row.unmatched().unwrap()
        };
        let register_clone = unmatched(None);
        assert_eq!(register_clone.input_tables.len(), 1);
        assert_eq!(register_clone.input_tables[0].name, "UP");
        assert_eq!(register_clone.input_tables[0].last_modified_epoch, Some(5));
        assert!(unmatched(Some("h")).input_tables.is_empty());
    }
}
