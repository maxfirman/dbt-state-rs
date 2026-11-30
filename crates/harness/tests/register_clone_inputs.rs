//! #271: a client-requested copy (RegisterClone) is reused only over the
//! inputs the build it holds read.
//!
//! The dev-clone pre-step copies prod's downstream into an absent dev
//! relation before the downstream's own submit. The copy holds the rows the
//! prod build computed from prod's upstream. When dev built its own upstream
//! (another relation, with other rows), the post-copy submit must rebuild
//! over dev's upstream; when both read the same physical upstream, it SKIPs.
//! VERIFIED LIVE 2026-11-28 (hosted, dbt 2.0.11,
//! `golden/fixtures/explain_register_clone_input_origin.jsonl`; report
//! `docs/reports/snowflake-register-clone-input-origin-2026-11-28.md`).

#[path = "support.rs"]
mod support;

use dbt_state_proto::query_cache as qc;
use support::demo::{self, relation, transient_at, DEV_SCHEMA, NS, PROD_SCHEMA};
use support::legacy;
use support::scenario::{
    duckdb_ctas_at, duckdb_model, into_clone, variant, ExecutionType, Scenario, Submit,
};
use support::start_server;

const BASE: i64 = 1_795_864_600_000;
const INPUT_EPOCH: i64 = BASE;
const PROD_UP_EPOCH: i64 = BASE + 5_000;
const PROD_DN_EPOCH: i64 = BASE + 10_000;
const DEV_UP_EPOCH: i64 = BASE + 20_000;
const COPY_EPOCH: i64 = BASE + 30_000;
const REBUILD_EPOCH: i64 = BASE + 40_000;
const NOW: i64 = BASE + 60_000;

/// The upstream table `name` of `schema`, over its own input `IN_<name>` of
/// that schema.
fn upstream(schema: &str, name: &str) -> Submit {
    demo::model(
        &relation(schema, name),
        schema,
        &format!("model.jaffle_shop.{}", name.to_lowercase()),
    )
    .sql(&format!(
        "select id, v from CDO_DEMO_DB.{schema}.in_{}",
        name.to_lowercase()
    ))
    .namespace(NS)
    .tolerance_seconds(0)
    .upstream(&relation(schema, &format!("IN_{name}")), INPUT_EPOCH)
}

/// The downstream `name` of `schema`, of `kind`, reading `from` at `epoch`,
/// its own relation reported at `own`.
fn downstream(
    kind: ExecutionType,
    schema: &str,
    name: &str,
    from: &str,
    epoch: i64,
    own: Option<i64>,
) -> Submit {
    let [_, from_schema, from_name] = split(from);
    let model = demo::model(
        &relation(schema, name),
        schema,
        &format!("model.jaffle_shop.{}", name.to_lowercase()),
    )
    .execution_type(kind)
    .sql(&format!(
        "select id, v from CDO_DEMO_DB.{}.{}",
        from_schema.to_lowercase(),
        from_name.to_lowercase()
    ))
    .namespace(NS)
    .own_epoch(own)
    .upstream(from, epoch);
    // A snapshot cannot set its Lag tolerance: the client sends 45 minutes.
    if kind == ExecutionType::Snapshot {
        model
    } else {
        model.tolerance_seconds(0)
    }
}

fn split(name: &str) -> [String; 3] {
    let parts: Vec<String> = name
        .split('.')
        .map(|p| p.trim_matches('"').into())
        .collect();
    parts.try_into().expect("a three-part name")
}

/// Prod builds its upstream and the downstream `name` over it; the
/// pre-step copies that build into the absent dev relation, confirmed at
/// [`COPY_EPOCH`].
async fn copy_prod_downstream(sc: &Scenario, kind: ExecutionType, name: &str, up: &str) {
    sc.build_with(
        downstream(kind, PROD_SCHEMA, name, up, PROD_UP_EPOCH, None),
        transient_at(PROD_DN_EPOCH).runtime(1_500),
    )
    .await;
    let copy = register(sc, kind, name, name, PROD_DN_EPOCH).await;
    assert!(sc.confirm(&copy, transient_at(COPY_EPOCH)).await);
}

/// A granted RegisterClone of prod's `source` into dev's `target`, of a
/// source built at `built`; its request id.
async fn register(
    sc: &Scenario,
    kind: ExecutionType,
    source: &str,
    target: &str,
    built: i64,
) -> String {
    sc.register_clone(
        demo::copy(
            &relation(PROD_SCHEMA, source),
            &relation(DEV_SCHEMA, target),
        )
        .execution_type(kind)
        // The client reports the source's warehouse metadata epoch,
        // slightly before the build's confirmation (379 ms in the
        // capture).
        .source_epoch(built - 379)
        .label(
            "dbt_node_unique_id",
            &format!("model.jaffle_shop.{}", target.to_lowercase()),
        ),
    )
    .await
    .expect("RegisterClone")
    .ready_to_clone
    .expect("the copy is granted")
    .request_id
}

fn render(lines: &[qc::ExplainLine], depth: usize, out: &mut Vec<String>) {
    for line in lines {
        out.push(format!("{}{}", "  ".repeat(depth), line.text));
        render(&line.children, depth + 1, out);
    }
}

async fn explained(sc: &Scenario, id: &str) -> Vec<String> {
    let explained = sc.explain(&[id]).await;
    assert_eq!(explained.messages.len(), 1);
    let mut out = Vec::new();
    render(&explained.messages[0].explain_lines, 0, &mut out);
    out
}

/// Case I: dev's upstream was built independently, from dev's own input,
/// before the copy. The first post-copy submit rebuilds over it, with
/// hosted's answer and tree: the dev upstream, which the copied build did
/// not read, is listed with its `last updated` line only. The unchanged
/// rerun reuses that rebuild.
#[tokio::test]
async fn a_copy_over_an_independently_built_dev_upstream_rebuilds_once_then_skips() {
    let server = start_server().await;
    let sc = Scenario::connect(&server).await.at(NOW);
    // Each downstream reads its own upstream, so neither is an equivalent of
    // the other's rebuild.
    for (kind, name, up, noun) in [
        (ExecutionType::Merge, "DM", "UM", "model"),
        (ExecutionType::Snapshot, "DS", "US", "snapshot"),
    ] {
        let prod_up = relation(PROD_SCHEMA, up);
        let dev_up = relation(DEV_SCHEMA, up);
        sc.build(upstream(PROD_SCHEMA, up), PROD_UP_EPOCH).await;
        sc.build(upstream(DEV_SCHEMA, up), DEV_UP_EPOCH).await;
        copy_prod_downstream(&sc, kind, name, &prod_up).await;

        let post_copy = downstream(
            kind,
            DEV_SCHEMA,
            name,
            &dev_up,
            DEV_UP_EPOCH,
            Some(COPY_EPOCH),
        );
        let x = sc.expect_execute(post_copy.clone()).await;
        let ed = x.explained_decision.expect("explained_decision");
        assert_eq!(
            (
                ed.skip_rejection_reason,
                ed.clone_rejection_reason,
                ed.is_stale
            ),
            (Some(6), Some(6), false),
            "{name}: hosted's 6 / 6"
        );
        assert_eq!(
            ed.decision_description,
            format!(
                "{noun} was executed because either its query didn't match or its upstream data is out of date"
            )
        );
        let tree = explained(&sc, x.execution_decision_id.as_deref().unwrap()).await;
        assert_eq!(
            tree,
            [
                format!("table analysis ({})", relation(DEV_SCHEMA, name)),
                format!("  the {noun} table exists already"),
                "query analysis".into(),
                format!("  the {noun} query has not changed"),
                "  upstream model queries have not changed".into(),
                "data freshness analysis".into(),
                "  upstream dependencies".into(),
                format!("    {dev_up}"),
                "      last updated: 40 seconds ago, 2026-11-28 11:17:00 UTC".into(),
            ],
            "{name}: hosted's tree (no verdict, no summary)"
        );
        assert!(
            sc.confirm(&x.request_id, transient_at(REBUILD_EPOCH)).await,
            "{name}: the rebuild over the copy is confirmed"
        );

        let rerun = downstream(
            kind,
            DEV_SCHEMA,
            name,
            &dev_up,
            DEV_UP_EPOCH,
            Some(REBUILD_EPOCH),
        );
        sc.expect_skip(rerun).await;
    }
}

/// Case S: both downstreams read prod's upstream. The copy holds a build of
/// exactly what the submit reads, so the post-copy submit reuses it.
#[tokio::test]
async fn a_copy_over_the_shared_physical_upstream_is_reused() {
    let server = start_server().await;
    let sc = Scenario::connect(&server).await.at(NOW);
    let prod_up = relation(PROD_SCHEMA, "UP");
    sc.build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH).await;
    for kind in [ExecutionType::Merge, ExecutionType::Snapshot] {
        let name = if kind == ExecutionType::Merge {
            "SM"
        } else {
            "SS"
        };
        copy_prod_downstream(&sc, kind, name, &prod_up).await;
        let post_copy = downstream(
            kind,
            DEV_SCHEMA,
            name,
            &prod_up,
            PROD_UP_EPOCH,
            Some(COPY_EPOCH),
        );
        let skip = sc.expect_skip(post_copy.clone()).await;
        assert_eq!(
            skip.execution_runtime_ms,
            Some(1_500),
            "the copied build's runtime"
        );
        let tree = explained(&sc, skip.execution_decision_id.as_deref().unwrap()).await;
        assert!(
            tree.contains(&format!(
                "      no updates since {} last executed",
                relation(DEV_SCHEMA, name)
            )) && tree
                .last()
                .unwrap()
                .ends_with("upstream data is up to date"),
            "{name}: the FRESH listing of the SKIP: {tree:#?}"
        );
        sc.expect_skip(post_copy).await;
    }
}

/// The copy holds the rows its source build computed from prod's upstream
/// at [`PROD_UP_EPOCH`]. A prod upstream rebuilt after that build, but
/// before the copy, is drift for the copy too: the copy's age proves
/// nothing about the inputs of the rows it holds.
#[tokio::test]
async fn a_copy_is_judged_against_the_inputs_of_the_build_it_holds() {
    let server = start_server().await;
    let sc = Scenario::connect(&server).await.at(NOW);
    let prod_up = relation(PROD_SCHEMA, "UP");
    sc.build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH).await;
    copy_prod_downstream(&sc, ExecutionType::Merge, "SM", &prod_up).await;
    let newer = PROD_DN_EPOCH + 5_000;
    assert!(newer < COPY_EPOCH);
    let post_copy = downstream(
        ExecutionType::Merge,
        DEV_SCHEMA,
        "SM",
        &prod_up,
        newer,
        Some(COPY_EPOCH),
    );
    let x = sc.expect_execute(post_copy).await;
    assert_eq!(
        x.explained_decision.unwrap().decision_description,
        "model was executed because either its query didn't match or its upstream data is out of date"
    );
}

/// A copy registered without the build it was copied from (before migration
/// 0029 recorded it) has no evidence of what its rows were computed from:
/// its copy time alone never proves its inputs, so a submit with upstreams
/// rebuilds.
#[tokio::test]
async fn a_copy_without_source_ancestry_is_not_reused_over_upstreams() {
    let server = start_server().await;
    let sc = Scenario::connect(&server).await.at(NOW);
    let prod_up = relation(PROD_SCHEMA, "UP");
    sc.build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH).await;
    copy_prod_downstream(&sc, ExecutionType::Merge, "SM", &prod_up).await;
    let dev = relation(DEV_SCHEMA, "SM");
    assert_eq!(legacy::forget_copy_source_execution(&server, &dev).await, 1);
    let post_copy = downstream(
        ExecutionType::Merge,
        DEV_SCHEMA,
        "SM",
        &prod_up,
        PROD_UP_EPOCH,
        Some(COPY_EPOCH),
    );
    // Prod's build, which read the submit's input, is reported as the
    // equivalent under another name (1 / 6); a MERGE is not copied on submit.
    let x = sc.expect_execute(post_copy).await;
    let ed = x.explained_decision.expect("explained_decision");
    assert_eq!(
        (ed.skip_rejection_reason, ed.clone_rejection_reason),
        (Some(1), Some(6))
    );
}

/// The downstream `name` of `schema`, of `kind`, selecting `A.v` from `A`
/// cross joined with `B`, both of `schema`, read at `epoch`.
fn two_input_downstream(
    kind: ExecutionType,
    schema: &str,
    name: &str,
    epoch: i64,
    own: Option<i64>,
) -> Submit {
    let model = demo::model(
        &relation(schema, name),
        schema,
        &format!("model.jaffle_shop.{}", name.to_lowercase()),
    )
    .execution_type(kind)
    .sql(&format!(
        "select a.id, a.v from CDO_DEMO_DB.{schema}.a a cross join CDO_DEMO_DB.{schema}.b b"
    ))
    .namespace(NS)
    .own_epoch(own)
    .upstream(&relation(schema, "A"), epoch)
    .upstream(&relation(schema, "B"), epoch);
    if kind == ExecutionType::Snapshot {
        model
    } else {
        model.tolerance_seconds(0)
    }
}

/// Dev's `A` and `B` are copies of prod's, but traded places: dev's `A`
/// holds prod's `B` and the other way round. The post-copy submit reads the
/// same two prod builds through its Stand-ins, but `A.v` now reads prod's
/// `B`, so a copy of prod's downstream holds other rows than the submit
/// computes: it rebuilds. With each copy under its own name, the copy is
/// reused (the positive control).
#[tokio::test]
async fn a_copy_over_inputs_that_traded_places_rebuilds() {
    for (swapped, kind) in [
        (true, ExecutionType::Merge),
        (true, ExecutionType::Snapshot),
        (false, ExecutionType::Merge),
        (false, ExecutionType::Snapshot),
    ] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        sc.build(upstream(PROD_SCHEMA, "A"), PROD_UP_EPOCH).await;
        sc.build(upstream(PROD_SCHEMA, "B"), PROD_UP_EPOCH).await;
        let (into_a, into_b) = if swapped { ("B", "A") } else { ("A", "B") };
        for (source, target) in [(into_a, "A"), (into_b, "B")] {
            let copy = register(&sc, ExecutionType::Full, source, target, PROD_UP_EPOCH).await;
            assert!(sc.confirm(&copy, transient_at(DEV_UP_EPOCH)).await);
        }
        sc.build_with(
            two_input_downstream(kind, PROD_SCHEMA, "D", PROD_UP_EPOCH, None),
            transient_at(PROD_DN_EPOCH),
        )
        .await;
        let copy = register(&sc, kind, "D", "D", PROD_DN_EPOCH).await;
        assert!(sc.confirm(&copy, transient_at(COPY_EPOCH)).await);

        let post_copy = two_input_downstream(kind, DEV_SCHEMA, "D", DEV_UP_EPOCH, Some(COPY_EPOCH));
        let verdict = sc.verdict(post_copy).await;
        let expected = if swapped {
            "ready_to_execute"
        } else {
            "skip_execution"
        };
        assert_eq!(verdict, expected, "{kind:?}, inputs swapped: {swapped}");
    }
}

/// Build B overwrites prod's relation while build A, submitted earlier,
/// confirms first. The client reads B's warehouse epoch, earlier than A's
/// confirmation, so the copy holds B's rows: with B's write pending, the
/// copy has no known build and the post-copy submit of A's SQL rebuilds,
/// also once B has confirmed, whether B's confirmation arrives before or
/// after the copy's. So does a copy whose source B, granted after the
/// copy's registration, overwrote before the copy confirmed, in either
/// delivery order.
#[tokio::test]
async fn a_copy_of_a_source_with_an_overlapping_write_has_no_known_build() {
    for (overlap_at_grant, b_confirms_first) in
        [(true, false), (true, true), (false, false), (false, true)]
    {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        let prod_up = relation(PROD_SCHEMA, "UP");
        sc.build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH).await;
        let build = |marker: &str| {
            downstream(
                ExecutionType::Merge,
                PROD_SCHEMA,
                "SM",
                &prod_up,
                PROD_UP_EPOCH,
                None,
            )
            .sql(&format!(
                "select id, v, '{marker}' as m from CDO_DEMO_DB.prod_state_demo.up"
            ))
        };
        let a = sc.execute_id(build("a")).await;
        let mut b = if overlap_at_grant {
            Some(sc.execute_id(build("b")).await)
        } else {
            None
        };
        assert!(sc.confirm(&a, transient_at(PROD_DN_EPOCH)).await);
        // B's write lands before A's confirmation.
        let b_epoch = PROD_DN_EPOCH - 100;
        let copy = sc
            .register_clone(
                demo::copy(&prod_relation("SM"), &relation(DEV_SCHEMA, "SM"))
                    .execution_type(ExecutionType::Merge)
                    .source_epoch(b_epoch)
                    .label("dbt_node_unique_id", "model.jaffle_shop.sm"),
            )
            .await
            .expect("RegisterClone")
            .ready_to_clone
            .expect("the copy is granted")
            .request_id;
        if b.is_none() {
            b = Some(sc.execute_id(build("b")).await);
        }
        let b = b.unwrap();
        if b_confirms_first {
            assert!(sc.confirm(&b, transient_at(b_epoch)).await);
        }
        assert!(sc.confirm(&copy, transient_at(COPY_EPOCH)).await);
        if !b_confirms_first {
            assert!(sc.confirm(&b, transient_at(b_epoch)).await);
        }

        let dev_a = downstream(
            ExecutionType::Merge,
            DEV_SCHEMA,
            "SM",
            &prod_up,
            PROD_UP_EPOCH,
            Some(COPY_EPOCH),
        )
        .sql("select id, v, 'a' as m from CDO_DEMO_DB.prod_state_demo.up");
        assert_eq!(
            sc.verdict(dev_a).await,
            "ready_to_execute",
            "B pending at the grant: {overlap_at_grant}, confirmed first: {b_confirms_first}"
        );
    }
}

fn prod_relation(name: &str) -> String {
    relation(PROD_SCHEMA, name)
}

/// Builds A and B both write prod's relation, A first, and report the same
/// epoch, so the epochs cannot tell which rows it holds. B's confirmation
/// arrives first, then A's, both before the copy: whichever build is
/// current, the copy has no known build, so the post-copy submit of A's SQL
/// rebuilds, in either grant order.
#[tokio::test]
async fn a_copy_of_a_source_written_twice_at_one_epoch_has_no_known_build() {
    for b_granted_first in [true, false] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        let prod_up = relation(PROD_SCHEMA, "UP");
        sc.build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH).await;
        let build = |marker: &str| {
            downstream(
                ExecutionType::Merge,
                PROD_SCHEMA,
                "SM",
                &prod_up,
                PROD_UP_EPOCH,
                None,
            )
            .sql(&format!(
                "select id, v, '{marker}' as m from CDO_DEMO_DB.prod_state_demo.up"
            ))
        };
        let (a, b) = if b_granted_first {
            let b = sc.execute_id(build("b")).await;
            (sc.execute_id(build("a")).await, b)
        } else {
            let a = sc.execute_id(build("a")).await;
            (a, sc.execute_id(build("b")).await)
        };
        assert!(sc.confirm(&b, transient_at(PROD_DN_EPOCH)).await);
        assert!(sc.confirm(&a, transient_at(PROD_DN_EPOCH)).await);
        let copy = register(&sc, ExecutionType::Merge, "SM", "SM", PROD_DN_EPOCH).await;
        assert!(sc.confirm(&copy, transient_at(COPY_EPOCH)).await);

        let dev_a = downstream(
            ExecutionType::Merge,
            DEV_SCHEMA,
            "SM",
            &prod_up,
            PROD_UP_EPOCH,
            Some(COPY_EPOCH),
        )
        .sql("select id, v, 'a' as m from CDO_DEMO_DB.prod_state_demo.up");
        assert_eq!(
            sc.verdict(dev_a).await,
            "ready_to_execute",
            "B granted first: {b_granted_first}"
        );
    }
}

/// An older outcome of prod's relation recorded after its current build
/// (RecordExecutions delivers it late) is no overlapping write: its epoch
/// is earlier. The copy keeps the current build, and the post-copy submit
/// over the shared upstream reuses it (the positive control of the overlap
/// guard).
#[tokio::test]
async fn a_late_record_of_an_older_build_keeps_the_copys_build() {
    let server = start_server().await;
    let sc = Scenario::connect(&server).await.at(NOW);
    let prod_up = relation(PROD_SCHEMA, "UP");
    sc.build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH).await;
    let prod = downstream(
        ExecutionType::Merge,
        PROD_SCHEMA,
        "SM",
        &prod_up,
        PROD_UP_EPOCH,
        None,
    );
    sc.build_with(prod.clone(), transient_at(PROD_DN_EPOCH).runtime(1_500))
        .await;
    assert_eq!(
        sc.record([prod.record(transient_at(PROD_DN_EPOCH - 3_000))])
            .await
            .expect("RecordExecutions"),
        1
    );
    let copy = register(&sc, ExecutionType::Merge, "SM", "SM", PROD_DN_EPOCH).await;
    assert!(sc.confirm(&copy, transient_at(COPY_EPOCH)).await);
    let post_copy = downstream(
        ExecutionType::Merge,
        DEV_SCHEMA,
        "SM",
        &prod_up,
        PROD_UP_EPOCH,
        Some(COPY_EPOCH),
    );
    sc.expect_skip(post_copy).await;
}

/// A competing write to dev's upstream relation during its copy.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Competitor {
    None,
    /// Still pending when the downstream reads the relation.
    Pending,
    /// Wrote after the copy's DDL, before the copy read its epoch, so both
    /// report the one epoch.
    ConfirmedAtTheCopysEpoch,
    /// Confirmed at an epoch before the copy's. It overlapped the copy, so
    /// that epoch does not show the copy wrote last.
    ConfirmedEarlier,
}

/// Prod's upstream and downstream are copied into dev. An independent dev
/// build of the upstream overwrites the upstream copy before that copy
/// confirms. Pending or confirmed, at any epoch, it overlapped the copy, so
/// nothing shows which rows the dev upstream holds: it stands for no prod
/// build, and the downstream copy over it rebuilds. Without a competing
/// write the dev upstream stands for prod's build and the copy is reused.
#[tokio::test]
async fn a_copy_overwritten_before_it_confirms_stands_for_no_build() {
    for competitor in [
        Competitor::None,
        Competitor::Pending,
        Competitor::ConfirmedAtTheCopysEpoch,
        Competitor::ConfirmedEarlier,
    ] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        let prod_up = relation(PROD_SCHEMA, "UP");
        let dev_up = relation(DEV_SCHEMA, "UP");
        sc.build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH).await;
        sc.build_with(
            downstream(
                ExecutionType::Merge,
                PROD_SCHEMA,
                "DM",
                &prod_up,
                PROD_UP_EPOCH,
                None,
            ),
            transient_at(PROD_DN_EPOCH),
        )
        .await;
        let up_copy = register(&sc, ExecutionType::Full, "UP", "UP", PROD_UP_EPOCH).await;
        let dev_build = match competitor {
            Competitor::None => None,
            _ => Some(sc.execute_id(upstream(DEV_SCHEMA, "UP")).await),
        };
        assert!(sc.confirm(&up_copy, transient_at(DEV_UP_EPOCH)).await);
        let competitor_epoch = match competitor {
            Competitor::ConfirmedAtTheCopysEpoch => Some(DEV_UP_EPOCH),
            Competitor::ConfirmedEarlier => Some(DEV_UP_EPOCH - 50),
            Competitor::None | Competitor::Pending => None,
        };
        if let (Some(epoch), Some(id)) = (competitor_epoch, &dev_build) {
            assert!(sc.confirm(id, transient_at(epoch)).await);
        }
        let dn_copy = register(&sc, ExecutionType::Merge, "DM", "DM", PROD_DN_EPOCH).await;
        assert!(sc.confirm(&dn_copy, transient_at(COPY_EPOCH)).await);

        let post_copy = downstream(
            ExecutionType::Merge,
            DEV_SCHEMA,
            "DM",
            &dev_up,
            DEV_UP_EPOCH,
            Some(COPY_EPOCH),
        );
        let expected = match competitor {
            Competitor::None => "skip_execution",
            _ => "ready_to_execute",
        };
        assert_eq!(sc.verdict(post_copy).await, expected, "{competitor:?}");
    }
}

/// A FULL model `M` of `schema` over `RAW.UP`, outside every Target's
/// schema, so each Target submits the same logic, with `marker` in its SQL.
fn table_over_raw(schema: &str, marker: &str) -> Submit {
    let raw_up = relation("raw", "UP");
    downstream(
        ExecutionType::Full,
        schema,
        "M",
        &raw_up,
        PROD_UP_EPOCH,
        None,
    )
    .sql(&format!(
        "select id, v, '{marker}' as m from CDO_DEMO_DB.raw.up"
    ))
}

/// Build A is copied from prod's `M` into dev's. Another write of other
/// rows to dev's `M` lands after the copy's DDL and reports the epoch the
/// copy reports, and the copy confirms last. Dev's relation may hold either
/// write's rows: dev's submit of A must not reuse the copy (it copies A from
/// prod, the proven source, or builds), and QA's submit of A must not copy
/// from dev (it copies from prod). Without the competing write dev reuses
/// the copy (the positive control).
#[tokio::test]
async fn an_overwritten_copy_is_neither_reused_nor_copied_from() {
    for contended in [true, false] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        sc.build(upstream("raw", "UP"), PROD_UP_EPOCH).await;
        sc.build_with(
            table_over_raw(PROD_SCHEMA, "a"),
            transient_at(PROD_DN_EPOCH),
        )
        .await;
        let copy = register(&sc, ExecutionType::Full, "M", "M", PROD_DN_EPOCH).await;
        if contended {
            sc.build_with(table_over_raw(DEV_SCHEMA, "x"), transient_at(COPY_EPOCH))
                .await;
        }
        // The copy confirms last, so it is the relation's current state.
        let later = sc.at(NOW + 1_000);
        assert!(later.confirm(&copy, transient_at(COPY_EPOCH)).await);
        let sc = later;

        let qa = sc
            .submit(table_over_raw("qa_demo", "a").own_epoch(None))
            .await;
        let dev = sc
            .submit(table_over_raw(DEV_SCHEMA, "a").own_epoch(Some(COPY_EPOCH)))
            .await;
        if contended {
            assert_eq!(
                into_clone(qa).clone_source,
                relation(PROD_SCHEMA, "M"),
                "QA copies from prod, not from the overwritten dev copy"
            );
            match variant(&dev) {
                "ready_to_execute" => {}
                "ready_to_clone" => assert_eq!(
                    into_clone(dev).clone_source,
                    relation(PROD_SCHEMA, "M"),
                    "dev copies A again from prod"
                ),
                other => panic!("dev reused an overwritten copy: {other}"),
            }
        } else {
            assert_eq!(into_clone(qa).clone_source, relation(DEV_SCHEMA, "M"));
            assert_eq!(variant(&dev), "skip_execution");
        }
    }
}

/// Another write to prod's relation, reported by RecordExecutions, decides
/// whether the copy of build A holds A's rows by its epoch alone, whether
/// its record arrives before or after the copy's confirmation: from A's
/// epoch through the copy's (both included) it may have overwritten A
/// before the copy, so dev's submit of A rebuilds; strictly before A, or
/// after the copy completed, it did not, and dev reuses the copy.
#[tokio::test]
async fn a_late_source_record_is_judged_by_its_epoch_alone() {
    for (offset, reused) in [
        (-3_000, true),
        (0, false),
        (50, false),
        (COPY_EPOCH - PROD_DN_EPOCH + 50, true),
    ] {
        for recorded_before_confirm in [true, false] {
            let server = start_server().await;
            let sc = Scenario::connect(&server).await.at(NOW);
            let prod_up = relation(PROD_SCHEMA, "UP");
            sc.build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH).await;
            let build = |marker: &str| {
                downstream(
                    ExecutionType::Merge,
                    PROD_SCHEMA,
                    "SM",
                    &prod_up,
                    PROD_UP_EPOCH,
                    None,
                )
                .sql(&format!(
                    "select id, v, '{marker}' as m from CDO_DEMO_DB.prod_state_demo.up"
                ))
            };
            sc.build_with(build("a"), transient_at(PROD_DN_EPOCH)).await;
            let copy = register(&sc, ExecutionType::Merge, "SM", "SM", PROD_DN_EPOCH).await;
            let other = build("c").record(transient_at(PROD_DN_EPOCH + offset));
            if recorded_before_confirm {
                assert_eq!(sc.record([other.clone()]).await.expect("record"), 1);
            }
            assert!(sc.confirm(&copy, transient_at(COPY_EPOCH)).await);
            if !recorded_before_confirm {
                assert_eq!(sc.record([other]).await.expect("record"), 1);
            }
            let dev_a = downstream(
                ExecutionType::Merge,
                DEV_SCHEMA,
                "SM",
                &prod_up,
                PROD_UP_EPOCH,
                Some(COPY_EPOCH),
            )
            .sql("select id, v, 'a' as m from CDO_DEMO_DB.prod_state_demo.up");
            let expected = if reused {
                "skip_execution"
            } else {
                "ready_to_execute"
            };
            assert_eq!(
                sc.verdict(dev_a).await,
                expected,
                "other write at A{offset:+} ms, recorded before the copy's confirmation: {recorded_before_confirm}"
            );
        }
    }
}

/// Build X of dev's `M` is granted, before or after build A is registered
/// as a copy into dev's `M`, and stays pending while the copy confirms. X
/// can write last either way, so dev's next submit of A does not reuse the
/// copy: it copies A again from prod (or builds). A lower request id does
/// not show X was abandoned.
#[tokio::test]
async fn a_pending_destination_write_blocks_reuse_in_either_grant_order() {
    for x_granted_first in [true, false] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        sc.build(upstream("raw", "UP"), PROD_UP_EPOCH).await;
        sc.build_with(
            table_over_raw(PROD_SCHEMA, "a"),
            transient_at(PROD_DN_EPOCH),
        )
        .await;
        let x = if x_granted_first {
            Some(sc.execute_id(table_over_raw(DEV_SCHEMA, "x")).await)
        } else {
            None
        };
        let copy = register(&sc, ExecutionType::Full, "M", "M", PROD_DN_EPOCH).await;
        if x.is_none() {
            sc.execute_id(table_over_raw(DEV_SCHEMA, "x")).await;
        }
        assert!(sc.confirm(&copy, transient_at(COPY_EPOCH)).await);
        let dev = sc
            .submit(table_over_raw(DEV_SCHEMA, "a").own_epoch(Some(COPY_EPOCH)))
            .await;
        match variant(&dev) {
            "ready_to_execute" => {}
            "ready_to_clone" => assert_eq!(
                into_clone(dev).clone_source,
                relation(PROD_SCHEMA, "M"),
                "X granted first: {x_granted_first}"
            ),
            other => panic!("X granted first: {x_granted_first}: {other}"),
        }
    }
}

/// When the source write X is confirmed decides nothing; its epoch does.
#[derive(Debug, Clone, Copy)]
enum SourceWrite {
    /// Pending while prod's submit looks for a copy source.
    PendingAtSelection,
    /// Granted after prod's copy, pending while it confirms, still pending.
    PendingAtCopy,
    /// As above, then confirmed at the epoch prod's copy required: the
    /// epoch cannot tell X's write from the build's.
    ConfirmedAtTheBuildsEpoch,
    /// As above, then confirmed after prod's copy completed.
    ConfirmedAfterTheCopy,
}

/// A chain over an ordinary source with a pending writer: `ci`'s `M` is
/// built, prod copies it on submit, dev copies prod's with RegisterClone.
/// While a write X to `ci`'s `M` is pending at prod's submit, prod does not
/// copy from it. Pending at prod's copy's confirmation, dev does not reuse
/// the chain while X is pending or once X reports an epoch no later than
/// that copy's; it does once X completed after the copy.
#[tokio::test]
async fn a_chain_over_a_source_with_a_pending_writer_is_unproven() {
    for case in [
        SourceWrite::PendingAtSelection,
        SourceWrite::PendingAtCopy,
        SourceWrite::ConfirmedAtTheBuildsEpoch,
        SourceWrite::ConfirmedAfterTheCopy,
    ] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        sc.build(upstream("raw", "UP"), PROD_UP_EPOCH).await;
        sc.build_with(table_over_raw("ci_demo", "a"), transient_at(PROD_DN_EPOCH))
            .await;
        let x_target = || table_over_raw("ci_demo", "x");
        if let SourceWrite::PendingAtSelection = case {
            sc.execute_id(x_target()).await;
            let prod = sc
                .submit(table_over_raw(PROD_SCHEMA, "a").own_epoch(None))
                .await;
            assert_eq!(variant(&prod), "ready_to_execute", "{case:?}");
            continue;
        }
        let prod = into_clone(
            sc.submit(table_over_raw(PROD_SCHEMA, "a").own_epoch(None))
                .await,
        );
        assert_eq!(prod.clone_source, relation("ci_demo", "M"));
        let x = sc.execute_id(x_target()).await;
        let prod_copy_epoch = PROD_DN_EPOCH + 5_000;
        assert!(
            sc.confirm(&prod.request_id, transient_at(prod_copy_epoch))
                .await
        );
        let dev = register(&sc, ExecutionType::Full, "M", "M", prod_copy_epoch).await;
        assert!(sc.confirm(&dev, transient_at(COPY_EPOCH)).await);
        let x_epoch = match case {
            SourceWrite::ConfirmedAtTheBuildsEpoch => Some(PROD_DN_EPOCH),
            SourceWrite::ConfirmedAfterTheCopy => Some(prod_copy_epoch + 50),
            _ => None,
        };
        if let Some(epoch) = x_epoch {
            assert!(sc.confirm(&x, transient_at(epoch)).await);
        }
        let dev_a = table_over_raw(DEV_SCHEMA, "a").own_epoch(Some(COPY_EPOCH));
        let reused = variant(&sc.submit(dev_a).await) == "skip_execution";
        assert_eq!(
            reused,
            matches!(case, SourceWrite::ConfirmedAfterTheCopy),
            "{case:?}"
        );
    }
}

/// A source write that completed after the copy is no overlap, whether its
/// confirmation arrives before or after the copy's.
#[tokio::test]
async fn a_source_write_after_the_copy_is_no_overlap_in_either_delivery_order() {
    for competitor_confirms_first in [true, false] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        let prod_up = relation(PROD_SCHEMA, "UP");
        sc.build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH).await;
        let build = |marker: &str| {
            downstream(
                ExecutionType::Merge,
                PROD_SCHEMA,
                "SM",
                &prod_up,
                PROD_UP_EPOCH,
                None,
            )
            .sql(&format!(
                "select id, v, '{marker}' as m from CDO_DEMO_DB.prod_state_demo.up"
            ))
        };
        sc.build_with(build("a"), transient_at(PROD_DN_EPOCH)).await;
        let copy = register(&sc, ExecutionType::Merge, "SM", "SM", PROD_DN_EPOCH).await;
        let competitor = sc.execute_id(build("c")).await;
        let (first, first_at, second, second_at) = if competitor_confirms_first {
            (competitor, COPY_EPOCH + 50, copy, COPY_EPOCH)
        } else {
            (copy, COPY_EPOCH, competitor, COPY_EPOCH + 50)
        };
        assert!(sc.confirm(&first, transient_at(first_at)).await);
        assert!(sc.confirm(&second, transient_at(second_at)).await);
        let dev_a = downstream(
            ExecutionType::Merge,
            DEV_SCHEMA,
            "SM",
            &prod_up,
            PROD_UP_EPOCH,
            Some(COPY_EPOCH),
        )
        .sql("select id, v, 'a' as m from CDO_DEMO_DB.prod_state_demo.up");
        assert_eq!(
            sc.verdict(dev_a).await,
            "skip_execution",
            "competitor confirms first: {competitor_confirms_first}"
        );
    }
}

/// Two overlapping prod builds report one epoch, and the copy reports an
/// epoch before them. The reversed interval between the build and the copy
/// hides nothing: the other build still counts, and dev rebuilds. Without
/// it, or when it confirmed before the copied build was granted (the
/// server's order shows the copied build wrote last), the copy is reused.
#[tokio::test]
async fn reversed_copy_epochs_do_not_hide_a_source_conflict() {
    for (other, contended) in [(Some(true), true), (Some(false), false), (None, false)] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        let prod_up = relation(PROD_SCHEMA, "UP");
        sc.build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH).await;
        let build = |marker: &str| {
            downstream(
                ExecutionType::Merge,
                PROD_SCHEMA,
                "SM",
                &prod_up,
                PROD_UP_EPOCH,
                None,
            )
            .sql(&format!(
                "select id, v, '{marker}' as m from CDO_DEMO_DB.prod_state_demo.up"
            ))
        };
        match other {
            // Both granted before either confirms.
            Some(true) => {
                let b = sc.execute_id(build("b")).await;
                let a = sc.execute_id(build("a")).await;
                assert!(sc.confirm(&b, transient_at(PROD_DN_EPOCH)).await);
                assert!(sc.confirm(&a, transient_at(PROD_DN_EPOCH)).await);
            }
            Some(false) => {
                sc.build_with(build("b"), transient_at(PROD_DN_EPOCH)).await;
                sc.build_with(build("a"), transient_at(PROD_DN_EPOCH)).await;
            }
            None => {
                sc.build_with(build("a"), transient_at(PROD_DN_EPOCH)).await;
            }
        }
        let copy = register(&sc, ExecutionType::Merge, "SM", "SM", PROD_DN_EPOCH).await;
        assert!(sc.confirm(&copy, transient_at(PROD_DN_EPOCH - 1)).await);
        let dev_a = downstream(
            ExecutionType::Merge,
            DEV_SCHEMA,
            "SM",
            &prod_up,
            PROD_UP_EPOCH,
            Some(PROD_DN_EPOCH - 1),
        )
        .sql("select id, v, 'a' as m from CDO_DEMO_DB.prod_state_demo.up");
        let expected = if contended {
            "ready_to_execute"
        } else {
            "skip_execution"
        };
        assert_eq!(sc.verdict(dev_a).await, expected, "other build: {other:?}");
    }
}

/// A write to prod's relation granted after the copy confirmed cannot have
/// supplied the copy's rows: dev reuses the copy while it is pending and
/// after it reports the copy's epoch, also with another organization's
/// write in between. The same epoch delivered by RecordExecutions, which
/// can describe an older write, still counts.
#[tokio::test]
async fn a_source_write_granted_after_the_copy_confirmed_is_no_overlap() {
    for recorded in [false, true] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        let prod_up = relation(PROD_SCHEMA, "UP");
        sc.build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH).await;
        let build = |marker: &str| {
            downstream(
                ExecutionType::Merge,
                PROD_SCHEMA,
                "SM",
                &prod_up,
                PROD_UP_EPOCH,
                None,
            )
            .sql(&format!(
                "select id, v, '{marker}' as m from CDO_DEMO_DB.prod_state_demo.up"
            ))
        };
        sc.build_with(build("a"), transient_at(PROD_DN_EPOCH)).await;
        let copy = register(&sc, ExecutionType::Merge, "SM", "SM", PROD_DN_EPOCH).await;
        assert!(sc.confirm(&copy, transient_at(COPY_EPOCH)).await);
        // Another organization's write in between changes nothing.
        sc.org("another-org")
            .build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH)
            .await;
        let dev_a = || {
            downstream(
                ExecutionType::Merge,
                DEV_SCHEMA,
                "SM",
                &prod_up,
                PROD_UP_EPOCH,
                Some(COPY_EPOCH),
            )
            .sql("select id, v, 'a' as m from CDO_DEMO_DB.prod_state_demo.up")
        };
        if recorded {
            assert_eq!(
                sc.record([build("c").record(transient_at(COPY_EPOCH))])
                    .await
                    .expect("record"),
                1
            );
            assert_eq!(sc.verdict(dev_a()).await, "ready_to_execute");
            continue;
        }
        let later = sc.execute_id(build("c")).await;
        assert_eq!(sc.verdict(dev_a()).await, "skip_execution", "while pending");
        assert!(sc.confirm(&later, transient_at(COPY_EPOCH)).await);
        assert_eq!(
            sc.verdict(dev_a()).await,
            "skip_execution",
            "once confirmed"
        );
    }
}

/// The copy source selected by the lookup is replaced before the grant:
/// another build of prod's relation, with the same logic (rebuilt after an
/// External modification), confirms 500 ms after the selected one. The
/// grant would still name the selected build and its epoch over the
/// replacement's rows, so the source is passed over and dev builds.
#[tokio::test]
async fn a_source_replaced_after_selection_is_not_granted() {
    let server = start_server().await;
    let sc = Scenario::connect(&server).await.at(NOW);
    sc.build(upstream("raw", "UP"), PROD_UP_EPOCH).await;
    sc.build_with(
        table_over_raw(PROD_SCHEMA, "a"),
        transient_at(PROD_DN_EPOCH),
    )
    .await;
    let replacement = sc
        .build_with(
            table_over_raw(PROD_SCHEMA, "a").own_epoch(Some(PROD_DN_EPOCH + 200)),
            transient_at(PROD_DN_EPOCH + 500),
        )
        .await;
    let replacement = support::rows::execution_in(&server, "local", &replacement)
        .await
        .expect("confirmed replacement");
    support::fault::replace_source_after_candidate_lookup(&server, replacement.id).await;
    let dev = sc
        .submit(table_over_raw(DEV_SCHEMA, "a").own_epoch(None))
        .await;
    assert_eq!(variant(&dev), "ready_to_execute");
}

/// Build B of other SQL overwrites a relation after a copy of A into it,
/// or A itself, finished, and reports an epoch 100 ms earlier. The epochs
/// keep A current, but the server granted B after A finished, so B wrote
/// last. Dev's copy of A is not reused for A's SQL; prod's overwritten A is
/// not copied from. Without B both are (the positive controls).
#[tokio::test]
async fn a_later_write_with_an_earlier_epoch_obsoletes_the_result() {
    for overwritten in [true, false] {
        // Dev's copy, overwritten in dev.
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        sc.build(upstream("raw", "UP"), PROD_UP_EPOCH).await;
        sc.build_with(
            table_over_raw(PROD_SCHEMA, "a"),
            transient_at(PROD_DN_EPOCH),
        )
        .await;
        let copy = register(&sc, ExecutionType::Full, "M", "M", PROD_DN_EPOCH).await;
        assert!(sc.confirm(&copy, transient_at(COPY_EPOCH)).await);
        let own = if overwritten {
            let b = sc
                .execute_id(table_over_raw(DEV_SCHEMA, "b").own_epoch(Some(COPY_EPOCH)))
                .await;
            assert!(sc.confirm(&b, transient_at(COPY_EPOCH - 100)).await);
            COPY_EPOCH - 100
        } else {
            COPY_EPOCH
        };
        let dev = sc
            .submit(table_over_raw(DEV_SCHEMA, "a").own_epoch(Some(own)))
            .await;
        if overwritten {
            assert_ne!(
                variant(&dev),
                "skip_execution",
                "dev's copy was overwritten"
            );
        } else {
            assert_eq!(variant(&dev), "skip_execution");
        }

        // Prod's build, overwritten in prod.
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        sc.build(upstream("raw", "UP"), PROD_UP_EPOCH).await;
        sc.build_with(
            table_over_raw(PROD_SCHEMA, "a"),
            transient_at(PROD_DN_EPOCH),
        )
        .await;
        if overwritten {
            let b = sc
                .execute_id(table_over_raw(PROD_SCHEMA, "b").own_epoch(Some(PROD_DN_EPOCH)))
                .await;
            assert!(sc.confirm(&b, transient_at(PROD_DN_EPOCH - 100)).await);
        }
        let dev = sc
            .submit(table_over_raw(DEV_SCHEMA, "a").own_epoch(None))
            .await;
        let expected = if overwritten {
            "ready_to_execute"
        } else {
            "ready_to_clone"
        };
        assert_eq!(variant(&dev), expected, "prod overwritten: {overwritten}");
    }
}

/// A RecordExecutions outcome for prod's relation recorded before the
/// copied build was granted described a write that had finished by then:
/// it is no overlap whatever its epoch, and dev reuses the copy.
#[tokio::test]
async fn an_outcome_recorded_before_the_build_was_granted_is_no_overlap() {
    let server = start_server().await;
    // The server's clock: a recorded outcome's confirmation time is the
    // database's, and the build must confirm after it to be the relation's
    // current state at their shared epoch.
    let sc = Scenario::connect(&server).await;
    let prod_up = relation(PROD_SCHEMA, "UP");
    sc.build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH).await;
    let build = |marker: &str| {
        downstream(
            ExecutionType::Merge,
            PROD_SCHEMA,
            "SM",
            &prod_up,
            PROD_UP_EPOCH,
            None,
        )
        .sql(&format!(
            "select id, v, '{marker}' as m from CDO_DEMO_DB.prod_state_demo.up"
        ))
    };
    // Recorded before A is granted, at A's own epoch: only the server's
    // order shows it wrote first.
    assert_eq!(
        sc.record([build("w").record(transient_at(PROD_DN_EPOCH + 100))])
            .await
            .expect("record"),
        1
    );
    sc.build_with(build("a"), transient_at(PROD_DN_EPOCH + 100))
        .await;
    let copy = register(&sc, ExecutionType::Merge, "SM", "SM", PROD_DN_EPOCH + 100).await;
    assert!(sc.confirm(&copy, transient_at(COPY_EPOCH)).await);
    let dev_a = downstream(
        ExecutionType::Merge,
        DEV_SCHEMA,
        "SM",
        &prod_up,
        PROD_UP_EPOCH,
        Some(COPY_EPOCH),
    )
    .sql("select id, v, 'a' as m from CDO_DEMO_DB.prod_state_demo.up");
    assert_eq!(sc.verdict(dev_a).await, "skip_execution");
}

/// How prod's build A was recorded.
#[derive(Debug, Clone, Copy)]
enum Recorded {
    SubmitAndConfirm,
    RecordExecutions,
}

/// After build A of prod's `M` was acknowledged, by either path, build B
/// of other SQL is granted and confirmed, reporting an epoch 100 ms
/// earlier. The server knows B wrote last, so prod's `M` holds B: dev's
/// fresh submit of A is not copied from it, and a RegisterClone of it into
/// dev copies B, which A's next submit does not reuse.
#[tokio::test]
async fn a_write_granted_after_a_recorded_build_wrote_last() {
    for recorded in [Recorded::SubmitAndConfirm, Recorded::RecordExecutions] {
        for register in [false, true] {
            let server = start_server().await;
            let sc = Scenario::connect(&server).await;
            sc.build(upstream("raw", "UP"), PROD_UP_EPOCH).await;
            let a = table_over_raw(PROD_SCHEMA, "a");
            match recorded {
                Recorded::SubmitAndConfirm => {
                    sc.build_with(a, transient_at(PROD_DN_EPOCH)).await;
                }
                Recorded::RecordExecutions => {
                    let stored = sc
                        .record([a.record(transient_at(PROD_DN_EPOCH))])
                        .await
                        .expect("record");
                    assert_eq!(stored, 1);
                }
            }
            let b = sc
                .execute_id(table_over_raw(PROD_SCHEMA, "b").own_epoch(Some(PROD_DN_EPOCH)))
                .await;
            assert!(sc.confirm(&b, transient_at(PROD_DN_EPOCH - 100)).await);
            let context = format!("{recorded:?}, registered: {register}");
            if !register {
                let dev = sc
                    .submit(table_over_raw(DEV_SCHEMA, "a").own_epoch(None))
                    .await;
                assert_eq!(variant(&dev), "ready_to_execute", "{context}");
                continue;
            }
            let copy = sc
                .register_clone(
                    demo::copy(&relation(PROD_SCHEMA, "M"), &relation(DEV_SCHEMA, "M"))
                        .source_epoch(PROD_DN_EPOCH - 100)
                        .label("dbt_node_unique_id", "model.jaffle_shop.m"),
                )
                .await
                .expect("RegisterClone")
                .ready_to_clone
                .expect("the copy is granted")
                .request_id;
            assert!(sc.confirm(&copy, transient_at(COPY_EPOCH)).await);
            let dev = sc
                .submit(table_over_raw(DEV_SCHEMA, "a").own_epoch(Some(COPY_EPOCH)))
                .await;
            assert_ne!(variant(&dev), "skip_execution", "{context}");
        }
    }
}

/// Dev built its own downstream over its own upstream. A copy of prod's
/// downstream then replaces it, reporting an epoch 100 ms below the dev
/// build's. The server granted the copy after the dev build finished, so
/// the copy is dev's current state and is judged as a copy: over dev's own
/// upstream it rebuilds.
#[tokio::test]
async fn a_copy_over_an_earlier_reported_build_is_the_current_state() {
    for (kind, name, up) in [
        (ExecutionType::Merge, "DM", "UM"),
        (ExecutionType::Snapshot, "DS", "US"),
    ] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        let prod_up = relation(PROD_SCHEMA, up);
        let dev_up = relation(DEV_SCHEMA, up);
        sc.build(upstream(PROD_SCHEMA, up), PROD_UP_EPOCH).await;
        sc.build(upstream(DEV_SCHEMA, up), DEV_UP_EPOCH).await;
        let dev_built = COPY_EPOCH;
        sc.build_with(
            downstream(kind, DEV_SCHEMA, name, &dev_up, DEV_UP_EPOCH, None),
            transient_at(dev_built),
        )
        .await;
        sc.build_with(
            downstream(kind, PROD_SCHEMA, name, &prod_up, PROD_UP_EPOCH, None),
            transient_at(PROD_DN_EPOCH),
        )
        .await;
        let copy = register(&sc, kind, name, name, PROD_DN_EPOCH).await;
        assert!(sc.confirm(&copy, transient_at(dev_built - 100)).await);
        let post_copy = downstream(
            kind,
            DEV_SCHEMA,
            name,
            &dev_up,
            DEV_UP_EPOCH,
            Some(dev_built - 100),
        );
        assert_eq!(sc.verdict(post_copy).await, "ready_to_execute", "{name}");
    }
}

/// Prod's upstream is replaced, after prod's downstream was built, by
/// other SQL reporting an epoch 100 ms earlier. The server knows the
/// replacement wrote last, so it is the upstream's producer now: the copy
/// of prod's downstream, which read the previous producer, is rebuilt in
/// dev at zero Lag tolerance.
#[tokio::test]
async fn a_replaced_upstream_producer_is_a_change_for_the_copy() {
    let server = start_server().await;
    let sc = Scenario::connect(&server).await.at(NOW);
    let prod_up = relation(PROD_SCHEMA, "UP");
    sc.build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH).await;
    sc.build_with(
        downstream(
            ExecutionType::Merge,
            PROD_SCHEMA,
            "SM",
            &prod_up,
            PROD_UP_EPOCH,
            None,
        ),
        transient_at(PROD_DN_EPOCH),
    )
    .await;
    let replacement = sc
        .execute_id(
            upstream(PROD_SCHEMA, "UP")
                .sql("select id, v, 'other' as m from CDO_DEMO_DB.prod_state_demo.in_up")
                .own_epoch(Some(PROD_UP_EPOCH)),
        )
        .await;
    assert!(
        sc.confirm(&replacement, transient_at(PROD_UP_EPOCH - 100))
            .await
    );
    let copy = register(&sc, ExecutionType::Merge, "SM", "SM", PROD_DN_EPOCH).await;
    assert!(sc.confirm(&copy, transient_at(COPY_EPOCH)).await);
    let post_copy = downstream(
        ExecutionType::Merge,
        DEV_SCHEMA,
        "SM",
        &prod_up,
        PROD_UP_EPOCH - 100,
        Some(COPY_EPOCH),
    );
    assert_eq!(sc.verdict(post_copy).await, "ready_to_execute");
}

/// Prod's B is confirmed, then A is granted and confirmed reporting an
/// epoch 100 ms earlier. The server knows A wrote last: a copy registered
/// after both holds A, and over the shared input dev reuses it.
#[tokio::test]
async fn a_copy_registered_after_a_later_write_with_an_earlier_epoch_holds_it() {
    let server = start_server().await;
    let sc = Scenario::connect(&server).await.at(NOW);
    let prod_up = relation(PROD_SCHEMA, "UP");
    sc.build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH).await;
    let build = |marker: &str| {
        downstream(
            ExecutionType::Merge,
            PROD_SCHEMA,
            "SM",
            &prod_up,
            PROD_UP_EPOCH,
            None,
        )
        .sql(&format!(
            "select id, v, '{marker}' as m from CDO_DEMO_DB.prod_state_demo.up"
        ))
    };
    sc.build_with(build("b"), transient_at(PROD_DN_EPOCH)).await;
    let a = sc
        .execute_id(build("a").own_epoch(Some(PROD_DN_EPOCH)))
        .await;
    assert!(sc.confirm(&a, transient_at(PROD_DN_EPOCH - 100)).await);
    let copy = register(&sc, ExecutionType::Merge, "SM", "SM", PROD_DN_EPOCH - 100).await;
    assert!(sc.confirm(&copy, transient_at(COPY_EPOCH)).await);
    let dev_a = downstream(
        ExecutionType::Merge,
        DEV_SCHEMA,
        "SM",
        &prod_up,
        PROD_UP_EPOCH,
        Some(COPY_EPOCH),
    )
    .sql("select id, v, 'a' as m from CDO_DEMO_DB.prod_state_demo.up");
    assert_eq!(sc.verdict(dev_a).await, "skip_execution");
}

/// A confirmation of an unknown request changes no write order.
#[tokio::test]
async fn confirming_an_unknown_request_takes_no_write_order() {
    let server = start_server().await;
    let sc = Scenario::connect(&server).await;
    let seq = || async {
        sqlx::query_scalar::<_, i64>("SELECT seq FROM write_order WHERE org_id = 'local'")
            .fetch_optional(support::rows::Db::pool(&server))
            .await
            .expect("read write order")
    };
    assert!(sc
        .try_confirm(transient_at(1).confirm(&uuid::Uuid::now_v7().to_string()))
        .await
        .is_err());
    assert_eq!(seq().await, None);
    sc.build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH).await;
    let after_build = seq().await;
    assert_eq!(after_build, Some(2), "the grant and its confirmation");
    assert!(sc
        .try_confirm(transient_at(1).confirm(&uuid::Uuid::now_v7().to_string()))
        .await
        .is_err());
    assert_eq!(seq().await, after_build);
}

/// When dev's own build over its upstream confirms, relative to a copy of
/// prod's downstream registered into the same relation.
#[derive(Debug, Clone, Copy, PartialEq)]
enum DevBuildConfirmed {
    /// Granted before the copy was registered, confirmed after the copy.
    AfterTheCopy,
    /// Granted before the copy was registered, confirmed before the copy.
    BeforeTheCopy,
    /// Confirmed before the copy was registered.
    BeforeRegistration,
}

/// Dev's build over its own upstream and a copy of prod's downstream both
/// write dev's relation, the dev build reporting an epoch 100 ms above the
/// copy's. While the two overlapped, the dev build is current by its epoch,
/// but the relation may hold the copy's rows: dev's next submit rebuilds,
/// in either confirmation order. Confirmed before the copy was registered,
/// the copy is current and is judged as a copy over dev's own upstream:
/// it rebuilds too.
#[tokio::test]
async fn an_overlapping_dev_build_does_not_hide_a_copy() {
    for dev_build in [
        DevBuildConfirmed::AfterTheCopy,
        DevBuildConfirmed::BeforeTheCopy,
        DevBuildConfirmed::BeforeRegistration,
    ] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        let prod_up = relation(PROD_SCHEMA, "UM");
        let dev_up = relation(DEV_SCHEMA, "UM");
        sc.build(upstream(PROD_SCHEMA, "UM"), PROD_UP_EPOCH).await;
        sc.build(upstream(DEV_SCHEMA, "UM"), DEV_UP_EPOCH).await;
        sc.build_with(
            downstream(
                ExecutionType::Merge,
                PROD_SCHEMA,
                "DM",
                &prod_up,
                PROD_UP_EPOCH,
                None,
            ),
            transient_at(PROD_DN_EPOCH),
        )
        .await;
        let dev = downstream(
            ExecutionType::Merge,
            DEV_SCHEMA,
            "DM",
            &dev_up,
            DEV_UP_EPOCH,
            None,
        );
        let dev_built = COPY_EPOCH + 100;
        let pending = sc.execute_id(dev.clone()).await;
        if dev_build == DevBuildConfirmed::BeforeRegistration {
            assert!(sc.confirm(&pending, transient_at(dev_built)).await);
        }
        let copy = register(&sc, ExecutionType::Merge, "DM", "DM", PROD_DN_EPOCH).await;
        if dev_build == DevBuildConfirmed::BeforeTheCopy {
            assert!(sc.confirm(&pending, transient_at(dev_built)).await);
        }
        assert!(sc.confirm(&copy, transient_at(COPY_EPOCH)).await);
        if dev_build == DevBuildConfirmed::AfterTheCopy {
            assert!(sc.confirm(&pending, transient_at(dev_built)).await);
        }
        let next = dev.own_epoch(Some(COPY_EPOCH));
        assert_eq!(sc.verdict(next).await, "ready_to_execute", "{dev_build:?}");
    }
}

/// Prod's W confirms at epoch 300, then X, of other SQL, is granted after
/// it and confirms at 100: X overwrote W. A historical outcome for A at 200
/// arrives late. Its arrival does not show A wrote after X, so prod's
/// relation holds X: a copy registered at X's epoch holds X, and dev's
/// submit of A rebuilds. Without the late report too.
#[tokio::test]
async fn a_late_report_does_not_place_its_write_after_a_known_later_one() {
    for reported in [true, false] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await;
        let prod_up = relation(PROD_SCHEMA, "UP");
        sc.build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH).await;
        let build = |marker: &str| {
            downstream(
                ExecutionType::Merge,
                PROD_SCHEMA,
                "SM",
                &prod_up,
                PROD_UP_EPOCH,
                None,
            )
            .sql(&format!(
                "select id, v, '{marker}' as m from CDO_DEMO_DB.prod_state_demo.up"
            ))
        };
        let at = |offset: i64| PROD_DN_EPOCH + offset;
        sc.build_with(build("w"), transient_at(at(300))).await;
        let x = sc.execute_id(build("x").own_epoch(Some(at(300)))).await;
        assert!(sc.confirm(&x, transient_at(at(100))).await);
        if reported {
            let stored = sc
                .record([build("a").record(transient_at(at(200)))])
                .await
                .expect("record");
            assert_eq!(stored, 1);
        }
        let copy = sc
            .register_clone(
                demo::copy(&relation(PROD_SCHEMA, "SM"), &relation(DEV_SCHEMA, "SM"))
                    .execution_type(ExecutionType::Merge)
                    .source_epoch(at(100))
                    .label("dbt_node_unique_id", "model.jaffle_shop.sm"),
            )
            .await
            .expect("RegisterClone")
            .ready_to_clone
            .expect("the copy is granted")
            .request_id;
        assert!(sc.confirm(&copy, transient_at(at(250))).await);
        let dev_a = downstream(
            ExecutionType::Merge,
            DEV_SCHEMA,
            "SM",
            &prod_up,
            PROD_UP_EPOCH,
            Some(at(250)),
        )
        .sql("select id, v, 'a' as m from CDO_DEMO_DB.prod_state_demo.up");
        assert_eq!(
            sc.verdict(dev_a).await,
            "ready_to_execute",
            "late report: {reported}"
        );
    }
}

/// After prod builds its downstream, its upstream is rebuilt with the same
/// SQL over newer input data, reporting its original epoch or one 100 ms
/// earlier. The server granted the rebuild after the downstream's build
/// read the upstream, so the upstream changed since: at zero Lag tolerance
/// dev's copy of the downstream rebuilds. Reporting a later epoch rebuilds
/// it too (the control).
#[tokio::test]
async fn a_same_sql_upstream_rebuild_after_the_read_is_drift() {
    for offset in [0, -100, 100] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        let prod_up = relation(PROD_SCHEMA, "UP");
        sc.build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH).await;
        sc.build_with(
            downstream(
                ExecutionType::Merge,
                PROD_SCHEMA,
                "SM",
                &prod_up,
                PROD_UP_EPOCH,
                None,
            ),
            transient_at(PROD_DN_EPOCH),
        )
        .await;
        let rebuild = sc
            .execute_id(
                upstream(PROD_SCHEMA, "UP")
                    .upstream(&relation(PROD_SCHEMA, "IN_UP"), INPUT_EPOCH + 1)
                    .own_epoch(Some(PROD_UP_EPOCH)),
            )
            .await;
        let reported = PROD_UP_EPOCH + offset;
        assert!(sc.confirm(&rebuild, transient_at(reported)).await);
        let copy = register(&sc, ExecutionType::Merge, "SM", "SM", PROD_DN_EPOCH).await;
        assert!(sc.confirm(&copy, transient_at(COPY_EPOCH)).await);
        let post_copy = downstream(
            ExecutionType::Merge,
            DEV_SCHEMA,
            "SM",
            &prod_up,
            reported,
            Some(COPY_EPOCH),
        );
        assert_eq!(
            sc.verdict(post_copy).await,
            "ready_to_execute",
            "upstream reported at {offset:+} ms"
        );
    }
}

/// Prod's upstream rebuilt with the same SQL over newer input data,
/// reporting `reported`.
async fn rebuild_prod_upstream(sc: &Scenario, reported: i64) {
    let rebuild = sc
        .execute_id(
            upstream(PROD_SCHEMA, "UP")
                .upstream(&relation(PROD_SCHEMA, "IN_UP"), INPUT_EPOCH + 1)
                .own_epoch(Some(PROD_UP_EPOCH)),
        )
        .await;
    assert!(sc.confirm(&rebuild, transient_at(reported)).await);
}

/// Prod's downstream is submitted over its upstream's build; the upstream
/// is then rebuilt with the same SQL over newer input data, reporting its
/// original epoch, and the downstream's confirmation arrives after the
/// rebuild's. The downstream read the build current at its submit,
/// whenever it confirmed: at zero Lag tolerance dev's copy of it rebuilds.
#[tokio::test]
async fn a_late_downstream_confirmation_does_not_hide_an_upstream_rebuild() {
    let server = start_server().await;
    let sc = Scenario::connect(&server).await.at(NOW);
    let prod_up = relation(PROD_SCHEMA, "UP");
    sc.build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH).await;
    let prod_dn = sc
        .execute_id(downstream(
            ExecutionType::Merge,
            PROD_SCHEMA,
            "SM",
            &prod_up,
            PROD_UP_EPOCH,
            None,
        ))
        .await;
    rebuild_prod_upstream(&sc, PROD_UP_EPOCH).await;
    assert!(sc.confirm(&prod_dn, transient_at(PROD_DN_EPOCH)).await);
    let copy = register(&sc, ExecutionType::Merge, "SM", "SM", PROD_DN_EPOCH).await;
    assert!(sc.confirm(&copy, transient_at(COPY_EPOCH)).await);
    let post_copy = downstream(
        ExecutionType::Merge,
        DEV_SCHEMA,
        "SM",
        &prod_up,
        PROD_UP_EPOCH,
        Some(COPY_EPOCH),
    );
    assert_eq!(sc.verdict(post_copy).await, "ready_to_execute");
}

/// Prod's downstream reads its upstream's build; then the upstream is
/// rebuilt with the same SQL over newer input data, reporting the same
/// epoch. Dev copies prod's upstream and downstream. Dev's copy of the
/// upstream holds the rebuild, which the copied downstream did not read:
/// at zero Lag tolerance dev's downstream rebuilds. Without the rebuild it
/// is reused over the copy (the control).
#[tokio::test]
async fn a_copy_of_a_rebuilt_upstream_is_not_the_build_the_downstream_read() {
    for rebuilt in [false, true] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        let prod_up = relation(PROD_SCHEMA, "UP");
        let dev_up = relation(DEV_SCHEMA, "UP");
        sc.build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH).await;
        sc.build_with(
            downstream(
                ExecutionType::Merge,
                PROD_SCHEMA,
                "SM",
                &prod_up,
                PROD_UP_EPOCH,
                None,
            ),
            transient_at(PROD_DN_EPOCH),
        )
        .await;
        if rebuilt {
            rebuild_prod_upstream(&sc, PROD_UP_EPOCH).await;
        }
        let up_copy = register(&sc, ExecutionType::Full, "UP", "UP", PROD_UP_EPOCH).await;
        assert!(sc.confirm(&up_copy, transient_at(COPY_EPOCH - 1_000)).await);
        let copy = register(&sc, ExecutionType::Merge, "SM", "SM", PROD_DN_EPOCH).await;
        assert!(sc.confirm(&copy, transient_at(COPY_EPOCH)).await);
        let post_copy = downstream(
            ExecutionType::Merge,
            DEV_SCHEMA,
            "SM",
            &dev_up,
            COPY_EPOCH - 1_000,
            Some(COPY_EPOCH),
        );
        assert_eq!(
            sc.verdict(post_copy).await,
            if rebuilt {
                "ready_to_execute"
            } else {
                "skip_execution"
            },
            "rebuilt: {rebuilt}"
        );
    }
}

/// Prod's downstream reads its upstream's build; then a copy of another
/// build of the upstream's logic replaces prod's upstream, reporting the
/// same epoch. Dev's copy of the downstream, which read the replaced
/// build, rebuilds over prod's upstream at zero Lag tolerance.
#[tokio::test]
async fn a_copy_over_the_read_upstream_replaces_the_build_the_downstream_read() {
    let server = start_server().await;
    let sc = Scenario::connect(&server).await.at(NOW);
    let prod_up = relation(PROD_SCHEMA, "UP");
    sc.build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH).await;
    sc.build_with(
        downstream(
            ExecutionType::Merge,
            PROD_SCHEMA,
            "SM",
            &prod_up,
            PROD_UP_EPOCH,
            None,
        ),
        transient_at(PROD_DN_EPOCH),
    )
    .await;
    sc.build(
        upstream(DEV_SCHEMA, "UP").upstream(&relation(DEV_SCHEMA, "IN_UP"), INPUT_EPOCH + 1),
        DEV_UP_EPOCH,
    )
    .await;
    let replacement = sc
        .register_clone(
            demo::copy(&relation(DEV_SCHEMA, "UP"), &prod_up)
                .execution_type(ExecutionType::Full)
                .source_epoch(DEV_UP_EPOCH - 379)
                .label("dbt_node_unique_id", "model.jaffle_shop.up"),
        )
        .await
        .expect("RegisterClone")
        .ready_to_clone
        .expect("the copy is granted")
        .request_id;
    assert!(sc.confirm(&replacement, transient_at(PROD_UP_EPOCH)).await);
    let copy = register(&sc, ExecutionType::Merge, "SM", "SM", PROD_DN_EPOCH).await;
    assert!(sc.confirm(&copy, transient_at(COPY_EPOCH)).await);
    let post_copy = downstream(
        ExecutionType::Merge,
        DEV_SCHEMA,
        "SM",
        &prod_up,
        PROD_UP_EPOCH,
        Some(COPY_EPOCH),
    );
    assert_eq!(sc.verdict(post_copy).await, "ready_to_execute");
}

/// Dev built its downstream over its own upstream; then a copy of prod's
/// downstream is granted into dev's relation. Dev's next submit reports
/// the copied table's metadata epoch, prod's, which is not later than dev's
/// build: the relation may hold the copy's rows, so it rebuilds, whether
/// or not the copy's confirmation has arrived.
#[tokio::test]
async fn a_copy_over_a_dev_build_blocks_its_reuse_while_unconfirmed() {
    for confirmed in [false, true] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        let prod_up = relation(PROD_SCHEMA, "UM");
        let dev_up = relation(DEV_SCHEMA, "UM");
        sc.build(upstream(PROD_SCHEMA, "UM"), PROD_UP_EPOCH).await;
        sc.build(upstream(DEV_SCHEMA, "UM"), DEV_UP_EPOCH).await;
        sc.build_with(
            downstream(
                ExecutionType::Merge,
                PROD_SCHEMA,
                "DM",
                &prod_up,
                PROD_UP_EPOCH,
                None,
            ),
            transient_at(PROD_DN_EPOCH),
        )
        .await;
        let dev = downstream(
            ExecutionType::Merge,
            DEV_SCHEMA,
            "DM",
            &dev_up,
            DEV_UP_EPOCH,
            None,
        );
        sc.build_with(dev.clone(), transient_at(DEV_UP_EPOCH + 1_000))
            .await;
        let copy = register(&sc, ExecutionType::Merge, "DM", "DM", PROD_DN_EPOCH).await;
        if confirmed {
            assert!(sc.confirm(&copy, transient_at(COPY_EPOCH)).await);
        }
        let next = dev.own_epoch(Some(PROD_DN_EPOCH - 379));
        assert_eq!(
            sc.verdict(next).await,
            "ready_to_execute",
            "confirmed: {confirmed}"
        );
    }
}

/// After prod's W confirms at epoch 300, X and Y, of other SQL each, are
/// granted, overlap, and confirm at 200 and 250: both follow W, and Y
/// reports the later completion. Y is the relation's current state in
/// either delivery order: it is reused at 250, and X is not, even
/// ignoring External modifications.
#[tokio::test]
async fn overlapping_writes_keep_their_reported_order_in_either_delivery_order() {
    for x_first in [true, false] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await;
        let prod_up = relation(PROD_SCHEMA, "UP");
        sc.build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH).await;
        let build = |marker: &str| {
            downstream(
                ExecutionType::Merge,
                PROD_SCHEMA,
                "SM",
                &prod_up,
                PROD_UP_EPOCH,
                None,
            )
            .sql(&format!(
                "select id, v, '{marker}' as m from CDO_DEMO_DB.prod_state_demo.up"
            ))
        };
        let at = |offset: i64| PROD_DN_EPOCH + offset;
        sc.build_with(build("w"), transient_at(at(300))).await;
        let x = sc.execute_id(build("x").own_epoch(Some(at(300)))).await;
        let y = sc.execute_id(build("y").own_epoch(Some(at(300)))).await;
        let deliveries = if x_first {
            [(&x, at(200)), (&y, at(250))]
        } else {
            [(&y, at(250)), (&x, at(200))]
        };
        for (id, epoch) in deliveries {
            assert!(sc.confirm(id, transient_at(epoch)).await);
        }
        assert_eq!(
            sc.verdict(build("y").own_epoch(Some(at(250)))).await,
            "skip_execution",
            "x first: {x_first}"
        );
        assert_eq!(
            sc.verdict(
                build("x")
                    .own_epoch(Some(at(250)))
                    .ignore_external_modifications()
            )
            .await,
            "ready_to_execute",
            "x first: {x_first}"
        );
    }
}

/// Prod's upstream is rebuilt with the same SQL over newer input data,
/// reporting its original epoch, after prod's downstream read it. The
/// downstream's rebuild is explained by that upstream, as when the rebuild
/// reports a later epoch.
#[tokio::test]
async fn a_rebuild_for_a_same_epoch_upstream_rebuild_is_explained() {
    for offset in [0, 100] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        let prod_up = relation(PROD_SCHEMA, "UP");
        sc.build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH).await;
        let dn = |up_epoch: i64, own: Option<i64>| {
            downstream(
                ExecutionType::Merge,
                PROD_SCHEMA,
                "SM",
                &prod_up,
                up_epoch,
                own,
            )
        };
        sc.build_with(dn(PROD_UP_EPOCH, None), transient_at(PROD_DN_EPOCH))
            .await;
        rebuild_prod_upstream(&sc, PROD_UP_EPOCH + offset).await;
        let x = sc
            .expect_execute(dn(PROD_UP_EPOCH + offset, Some(PROD_DN_EPOCH)))
            .await;
        let tree = explained(&sc, x.execution_decision_id.as_deref().unwrap()).await;
        assert!(
            tree.iter().any(|line| line.trim() == prod_up),
            "offset {offset}: {tree:#?}"
        );
        assert!(
            tree.iter().any(|line| line.contains("updated after")
                || line.contains("out of date")
                || line.contains("outdated")),
            "offset {offset}: {tree:#?}"
        );
    }
}

/// Prod's downstream over its upstream at [`PROD_UP_EPOCH`].
fn prod_downstream() -> Submit {
    downstream(
        ExecutionType::Merge,
        PROD_SCHEMA,
        "SM",
        &relation(PROD_SCHEMA, "UP"),
        PROD_UP_EPOCH,
        None,
    )
}

/// Copy prod's downstream into dev; dev's submit of it over prod's
/// upstream at [`PROD_UP_EPOCH`].
async fn dev_verdict_over_prod_upstream(sc: &Scenario) -> &'static str {
    let copy = register(sc, ExecutionType::Merge, "SM", "SM", PROD_DN_EPOCH).await;
    assert!(sc.confirm(&copy, transient_at(COPY_EPOCH)).await);
    sc.verdict(downstream(
        ExecutionType::Merge,
        DEV_SCHEMA,
        "SM",
        &relation(PROD_SCHEMA, "UP"),
        PROD_UP_EPOCH,
        Some(COPY_EPOCH),
    ))
    .await
}

/// Prod's upstream and downstream are recorded in one RecordExecutions
/// batch; then the upstream is rebuilt with the same SQL over newer input
/// data, reporting the same epoch. The recorded downstream read the
/// batch's upstream build: at zero Lag tolerance dev's copy of it rebuilds.
/// Without the rebuild it is reused (the control).
#[tokio::test]
async fn a_batch_consumer_read_the_batch_build_of_its_upstream() {
    for rebuilt in [false, true] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        let stored = sc
            .record([
                upstream(PROD_SCHEMA, "UP").record(transient_at(PROD_UP_EPOCH)),
                prod_downstream().record(transient_at(PROD_DN_EPOCH).runtime(1_000)),
            ])
            .await
            .expect("record");
        assert_eq!(stored, 2);
        if rebuilt {
            rebuild_prod_upstream(&sc, PROD_UP_EPOCH).await;
        }
        assert_eq!(
            dev_verdict_over_prod_upstream(&sc).await,
            if rebuilt {
                "ready_to_execute"
            } else {
                "skip_execution"
            },
            "rebuilt: {rebuilt}"
        );
    }
}

/// With an older build of the upstream in history, a batch records the
/// upstream's new build and its downstream over it: the unchanged
/// downstream is reused.
#[tokio::test]
async fn a_batch_consumer_over_a_new_upstream_build_is_reused() {
    let server = start_server().await;
    let sc = Scenario::connect(&server).await.at(NOW);
    sc.build(upstream(PROD_SCHEMA, "UP"), INPUT_EPOCH + 1_000)
        .await;
    let stored = sc
        .record([
            upstream(PROD_SCHEMA, "UP")
                .upstream(&relation(PROD_SCHEMA, "IN_UP"), INPUT_EPOCH + 1)
                .record(transient_at(PROD_UP_EPOCH)),
            prod_downstream().record(transient_at(PROD_DN_EPOCH).runtime(1_000)),
        ])
        .await
        .expect("record");
    assert_eq!(stored, 2);
    assert_eq!(
        sc.verdict(prod_downstream().own_epoch(Some(PROD_DN_EPOCH)))
            .await,
        "skip_execution"
    );
}

/// A record of prod's downstream, reading its upstream at its build's
/// epoch, arrives before or after the upstream is rebuilt with the same
/// SQL over newer input data at that epoch. After the rebuild, two builds
/// match the read, so which one it read is unknown: either way dev's copy
/// of the downstream rebuilds at zero Lag tolerance.
#[tokio::test]
async fn a_late_record_over_a_same_epoch_rebuild_read_an_unknown_build() {
    for recorded_first in [true, false] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        sc.build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH).await;
        let record = || async {
            let stored = sc
                .record([prod_downstream().record(transient_at(PROD_DN_EPOCH))])
                .await
                .expect("record");
            assert_eq!(stored, 1);
        };
        if recorded_first {
            record().await;
        }
        rebuild_prod_upstream(&sc, PROD_UP_EPOCH).await;
        if !recorded_first {
            record().await;
        }
        assert_eq!(
            dev_verdict_over_prod_upstream(&sc).await,
            "ready_to_execute",
            "recorded first: {recorded_first}"
        );
    }
}

/// Prod's downstream reads prod's ordinary upstream; then a copy of dev's
/// independently built upstream is granted into prod's. Whether or not the
/// copy has confirmed, the upstream may hold its rows: at zero Lag
/// tolerance dev's copy of the downstream rebuilds.
#[tokio::test]
async fn a_copy_granted_into_the_read_upstream_is_a_change() {
    for confirmed in [false, true] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        let prod_up = relation(PROD_SCHEMA, "UP");
        sc.build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH).await;
        sc.build_with(prod_downstream(), transient_at(PROD_DN_EPOCH))
            .await;
        sc.build(upstream(DEV_SCHEMA, "UP"), DEV_UP_EPOCH).await;
        let copy = sc
            .register_clone(
                demo::copy(&relation(DEV_SCHEMA, "UP"), &prod_up)
                    .execution_type(ExecutionType::Full)
                    .source_epoch(DEV_UP_EPOCH - 379)
                    .label("dbt_node_unique_id", "model.jaffle_shop.up"),
            )
            .await
            .expect("RegisterClone")
            .ready_to_clone
            .expect("the copy is granted")
            .request_id;
        if confirmed {
            assert!(sc.confirm(&copy, transient_at(PROD_UP_EPOCH)).await);
        }
        assert_eq!(
            dev_verdict_over_prod_upstream(&sc).await,
            "ready_to_execute",
            "confirmed: {confirmed}"
        );
    }
}

/// Prod's upstream is a copy of dev's whose source build is unknown (dev's
/// relation was modified since its build). Prod's downstream reads it.
/// Then dev's upstream is rebuilt and copied into prod's again, at the
/// same epoch: prod's upstream holds another copy's rows, so at zero Lag
/// tolerance dev's copy of the downstream rebuilds.
#[tokio::test]
async fn a_replaced_copy_of_unknown_origin_is_a_change() {
    let server = start_server().await;
    let sc = Scenario::connect(&server).await.at(NOW);
    let prod_up = relation(PROD_SCHEMA, "UP");
    let copy_dev_upstream = |source_epoch: i64| {
        let sc = &sc;
        let prod_up = &prod_up;
        async move {
            let copy = sc
                .register_clone(
                    demo::copy(&relation(DEV_SCHEMA, "UP"), prod_up)
                        .execution_type(ExecutionType::Full)
                        .source_epoch(source_epoch)
                        .label("dbt_node_unique_id", "model.jaffle_shop.up"),
                )
                .await
                .expect("RegisterClone")
                .ready_to_clone
                .expect("the copy is granted")
                .request_id;
            assert!(sc.confirm(&copy, transient_at(PROD_UP_EPOCH)).await);
        }
    };
    sc.build(upstream(DEV_SCHEMA, "UP"), INPUT_EPOCH + 1_000)
        .await;
    // Reported after dev's build: modified since, so no build is recorded.
    copy_dev_upstream(INPUT_EPOCH + 2_000).await;
    sc.build_with(prod_downstream(), transient_at(PROD_DN_EPOCH))
        .await;
    let rebuild = sc
        .execute_id(
            upstream(DEV_SCHEMA, "UP")
                .upstream(&relation(DEV_SCHEMA, "IN_UP"), INPUT_EPOCH + 1)
                .own_epoch(Some(INPUT_EPOCH + 2_000)),
        )
        .await;
    assert!(sc.confirm(&rebuild, transient_at(DEV_UP_EPOCH)).await);
    copy_dev_upstream(DEV_UP_EPOCH - 379).await;
    assert_eq!(
        dev_verdict_over_prod_upstream(&sc).await,
        "ready_to_execute"
    );
}

/// Within Lag tolerance, a downstream reused over an upstream rebuilt at
/// its recorded epoch is described as reused within Lag tolerance, as when
/// the rebuild reports a later epoch.
#[tokio::test]
async fn a_tolerated_same_epoch_upstream_rebuild_is_described_as_stale() {
    for offset in [0, 100] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        sc.build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH).await;
        sc.build_with(prod_downstream(), transient_at(PROD_DN_EPOCH))
            .await;
        rebuild_prod_upstream(&sc, PROD_UP_EPOCH + offset).await;
        let skip = sc
            .expect_skip(
                downstream(
                    ExecutionType::Merge,
                    PROD_SCHEMA,
                    "SM",
                    &relation(PROD_SCHEMA, "UP"),
                    PROD_UP_EPOCH + offset,
                    Some(PROD_DN_EPOCH),
                )
                .tolerance_seconds(3_600),
            )
            .await;
        let ed = skip.explained_decision.expect("explained_decision");
        assert!(ed.is_stale, "offset {offset}");
        assert!(
            ed.decision_description.contains("lag tolerance"),
            "offset {offset}: {}",
            ed.decision_description
        );
    }
}

/// Copy prod's downstream, built at `built`, into dev; dev's submit of it
/// over prod's upstream at `up_epoch`, within `tolerance_seconds`.
async fn dev_verdict_over(
    sc: &Scenario,
    built: i64,
    up_epoch: i64,
    tolerance_seconds: i64,
) -> &'static str {
    let copy = register(sc, ExecutionType::Merge, "SM", "SM", built).await;
    assert!(sc.confirm(&copy, transient_at(COPY_EPOCH)).await);
    sc.verdict(
        downstream(
            ExecutionType::Merge,
            DEV_SCHEMA,
            "SM",
            &relation(PROD_SCHEMA, "UP"),
            up_epoch,
            Some(COPY_EPOCH),
        )
        .tolerance_seconds(tolerance_seconds),
    )
    .await
}

/// A record of prod's downstream, which read prod's upstream while no
/// recorded build had written it and finished before the upstream's first
/// build, arrives before or after that build. The build cannot be what it
/// read: either way the upstream's producer changed since, and dev's copy
/// of the downstream rebuilds, even within Lag tolerance.
#[tokio::test]
async fn a_late_record_does_not_read_a_later_first_build() {
    for recorded_first in [true, false] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        let read = INPUT_EPOCH + 5;
        let finished = INPUT_EPOCH + 10;
        let record = || async {
            let stored = sc
                .record([downstream(
                    ExecutionType::Merge,
                    PROD_SCHEMA,
                    "SM",
                    &relation(PROD_SCHEMA, "UP"),
                    read,
                    None,
                )
                .record(transient_at(finished))])
                .await
                .expect("record");
            assert_eq!(stored, 1);
        };
        if recorded_first {
            record().await;
        }
        sc.build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH).await;
        if !recorded_first {
            record().await;
        }
        assert_eq!(
            dev_verdict_over(&sc, finished, PROD_UP_EPOCH, 1_000_000).await,
            "ready_to_execute",
            "recorded first: {recorded_first}"
        );
    }
}

/// Prod's downstream, recorded reading its upstream's build at its epoch,
/// arrives before or after a same-SQL rebuild of the upstream over newer
/// input data that reports an epoch 100 ms earlier. Either way it read the
/// first build, so at zero Lag tolerance dev's copy of it rebuilds.
#[tokio::test]
async fn a_record_over_an_earlier_reported_rebuild_read_the_first_build() {
    for recorded_first in [true, false] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        sc.build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH).await;
        let record = || async {
            let stored = sc
                .record([prod_downstream().record(transient_at(PROD_DN_EPOCH))])
                .await
                .expect("record");
            assert_eq!(stored, 1);
        };
        if recorded_first {
            record().await;
        }
        rebuild_prod_upstream(&sc, PROD_UP_EPOCH - 100).await;
        if !recorded_first {
            record().await;
        }
        assert_eq!(
            dev_verdict_over(&sc, PROD_DN_EPOCH, PROD_UP_EPOCH - 100, 0).await,
            "ready_to_execute",
            "recorded first: {recorded_first}"
        );
    }
}

/// Prod's upstream is written at one epoch by A, (with the control
/// without it) A again, and then by B, of other SQL; prod's downstream is
/// recorded reading it at that epoch. Which producer it read is unknown,
/// so when the upstream is rebuilt as A, the downstream rebuilds, even
/// within Lag tolerance.
#[tokio::test]
async fn a_record_over_writes_of_two_producers_at_one_epoch_names_neither() {
    for twice in [false, true] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        let sql = |marker: &str| {
            format!("select id, v, '{marker}' as m from CDO_DEMO_DB.prod_state_demo.in_up")
        };
        sc.build(upstream(PROD_SCHEMA, "UP").sql(&sql("a")), PROD_UP_EPOCH)
            .await;
        if twice {
            let again = sc
                .execute_id(
                    upstream(PROD_SCHEMA, "UP")
                        .sql(&sql("a"))
                        .upstream(&relation(PROD_SCHEMA, "IN_UP"), INPUT_EPOCH + 1)
                        .own_epoch(Some(PROD_UP_EPOCH)),
                )
                .await;
            assert!(sc.confirm(&again, transient_at(PROD_UP_EPOCH)).await);
        }
        for marker in ["b", "a"] {
            let write = sc
                .execute_id(
                    upstream(PROD_SCHEMA, "UP")
                        .sql(&sql(marker))
                        .own_epoch(Some(PROD_UP_EPOCH)),
                )
                .await;
            assert!(sc.confirm(&write, transient_at(PROD_UP_EPOCH)).await);
            if marker == "b" {
                let stored = sc
                    .record([prod_downstream().record(transient_at(PROD_DN_EPOCH))])
                    .await
                    .expect("record");
                assert_eq!(stored, 1);
            }
        }
        assert_eq!(
            sc.verdict(
                prod_downstream()
                    .own_epoch(Some(PROD_DN_EPOCH))
                    .tolerance_seconds(1_000_000)
            )
            .await,
            "ready_to_execute",
            "A twice: {twice}"
        );
    }
}

/// Prod's downstream reads an upstream no recorded build wrote; then a copy
/// of dev's upstream is granted into it. While the copy is pending the
/// upstream may hold its rows: at zero Lag tolerance dev's copy of the
/// downstream rebuilds.
#[tokio::test]
async fn a_pending_copy_into_an_unmanaged_upstream_is_a_change() {
    let server = start_server().await;
    let sc = Scenario::connect(&server).await.at(NOW);
    sc.build_with(prod_downstream(), transient_at(PROD_DN_EPOCH))
        .await;
    sc.build(upstream(DEV_SCHEMA, "UP"), DEV_UP_EPOCH).await;
    sc.register_clone(
        demo::copy(&relation(DEV_SCHEMA, "UP"), &relation(PROD_SCHEMA, "UP"))
            .execution_type(ExecutionType::Full)
            .source_epoch(DEV_UP_EPOCH - 379)
            .label("dbt_node_unique_id", "model.jaffle_shop.up"),
    )
    .await
    .expect("RegisterClone")
    .ready_to_clone
    .expect("the copy is granted");
    assert_eq!(
        dev_verdict_over(&sc, PROD_DN_EPOCH, PROD_UP_EPOCH, 0).await,
        "ready_to_execute"
    );
}

/// Prod's downstream reads its upstream's build; then a build of other SQL
/// into the upstream is granted and stays pending. It may have replaced the
/// rows the downstream read: at zero Lag tolerance dev's copy of the
/// downstream rebuilds, with the upstream in its Explain tree. Once dev's
/// downstream has rebuilt over the upstream with that build still pending,
/// it is reused: a build granted before a read is not waited for.
#[tokio::test]
async fn a_pending_upstream_build_granted_after_the_read_is_a_change() {
    let server = start_server().await;
    let sc = Scenario::connect(&server).await.at(NOW);
    let prod_up = relation(PROD_SCHEMA, "UP");
    sc.build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH).await;
    sc.build_with(prod_downstream(), transient_at(PROD_DN_EPOCH))
        .await;
    sc.execute_id(
        upstream(PROD_SCHEMA, "UP")
            .sql("select id, v, 'other' as m from CDO_DEMO_DB.prod_state_demo.in_up")
            .own_epoch(Some(PROD_UP_EPOCH)),
    )
    .await;
    let copy = register(&sc, ExecutionType::Merge, "SM", "SM", PROD_DN_EPOCH).await;
    assert!(sc.confirm(&copy, transient_at(COPY_EPOCH)).await);
    let dev = |own: i64| {
        downstream(
            ExecutionType::Merge,
            DEV_SCHEMA,
            "SM",
            &prod_up,
            PROD_UP_EPOCH,
            Some(own),
        )
    };
    let x = sc.expect_execute(dev(COPY_EPOCH)).await;
    let tree = explained(&sc, x.execution_decision_id.as_deref().unwrap()).await;
    assert!(tree.iter().any(|line| line.trim() == prod_up), "{tree:#?}");
    assert!(sc.confirm(&x.request_id, transient_at(REBUILD_EPOCH)).await);
    sc.expect_skip(dev(REBUILD_EPOCH)).await;
}

/// Prod's upstream is written by A, then by B, at one epoch; prod's
/// downstream is recorded reading it at that epoch, before or after B's
/// confirmation. When the upstream is rebuilt as A, the downstream
/// rebuilds either way, even within Lag tolerance.
#[tokio::test]
async fn a_record_between_two_producers_at_one_epoch_names_neither() {
    for recorded_first in [true, false] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        let sql = |marker: &str| {
            format!("select id, v, '{marker}' as m from CDO_DEMO_DB.prod_state_demo.in_up")
        };
        sc.build(upstream(PROD_SCHEMA, "UP").sql(&sql("a")), PROD_UP_EPOCH)
            .await;
        let b = sc
            .execute_id(
                upstream(PROD_SCHEMA, "UP")
                    .sql(&sql("b"))
                    .own_epoch(Some(PROD_UP_EPOCH)),
            )
            .await;
        let record = || async {
            let stored = sc
                .record([prod_downstream().record(transient_at(PROD_DN_EPOCH))])
                .await
                .expect("record");
            assert_eq!(stored, 1);
        };
        if recorded_first {
            record().await;
        }
        assert!(sc.confirm(&b, transient_at(PROD_UP_EPOCH)).await);
        if !recorded_first {
            record().await;
        }
        let a = sc
            .execute_id(
                upstream(PROD_SCHEMA, "UP")
                    .sql(&sql("a"))
                    .own_epoch(Some(PROD_UP_EPOCH)),
            )
            .await;
        assert!(sc.confirm(&a, transient_at(PROD_UP_EPOCH)).await);
        assert_eq!(
            sc.verdict(
                prod_downstream()
                    .own_epoch(Some(PROD_DN_EPOCH))
                    .tolerance_seconds(1_000_000)
            )
            .await,
            "ready_to_execute",
            "recorded first: {recorded_first}"
        );
    }
}

/// Prod's downstream is recorded reading an upstream written at one epoch
/// by two builds of different SQL; then the upstream is modified outside
/// dbt. The producer the downstream read is unknown, not "no build": it
/// rebuilds, even within Lag tolerance.
#[tokio::test]
async fn an_unknown_recorded_producer_is_not_an_external_modification() {
    let server = start_server().await;
    let sc = Scenario::connect(&server).await.at(NOW);
    let sql = |marker: &str| {
        format!("select id, v, '{marker}' as m from CDO_DEMO_DB.prod_state_demo.in_up")
    };
    sc.build(upstream(PROD_SCHEMA, "UP").sql(&sql("a")), PROD_UP_EPOCH)
        .await;
    let b = sc
        .execute_id(
            upstream(PROD_SCHEMA, "UP")
                .sql(&sql("b"))
                .own_epoch(Some(PROD_UP_EPOCH)),
        )
        .await;
    assert!(sc.confirm(&b, transient_at(PROD_UP_EPOCH)).await);
    let stored = sc
        .record([prod_downstream().record(transient_at(PROD_DN_EPOCH))])
        .await
        .expect("record");
    assert_eq!(stored, 1);
    assert_eq!(
        sc.verdict(
            downstream(
                ExecutionType::Merge,
                PROD_SCHEMA,
                "SM",
                &relation(PROD_SCHEMA, "UP"),
                PROD_UP_EPOCH + 500,
                Some(PROD_DN_EPOCH),
            )
            .tolerance_seconds(1_000_000)
        )
        .await,
        "ready_to_execute"
    );
}

/// When prod's upstream's first build confirms, relative to a record of
/// prod's downstream that read the upstream at that build's epoch.
#[derive(Debug, Clone, Copy, PartialEq)]
enum UpstreamBuild {
    /// Pending when the record arrives, confirmed after the downstream
    /// finished.
    PendingAtTheRecord,
    /// Confirmed before the record arrives, but after the downstream
    /// finished.
    ConfirmedAfterTheDownstream,
    /// Confirmed before the downstream finished: the producer is known.
    ConfirmedBeforeTheDownstream,
}

/// Prod's downstream, recorded reading its upstream at the epoch the
/// upstream's first build reports. A build the server learned of only
/// after the downstream finished may have been in flight during the read:
/// whether the record arrives before or after its confirmation, dev's copy
/// of the downstream rebuilds at zero Lag tolerance. A build confirmed
/// before the downstream finished is what it read: dev reuses the copy.
#[tokio::test]
async fn a_record_names_a_build_only_when_it_finished_before_the_downstream() {
    use UpstreamBuild::*;
    for upstream_build in [
        PendingAtTheRecord,
        ConfirmedAfterTheDownstream,
        ConfirmedBeforeTheDownstream,
    ] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        let record = || async {
            let stored = sc
                .record([prod_downstream().record(transient_at(PROD_DN_EPOCH).runtime(1_000))])
                .await
                .expect("record");
            assert_eq!(stored, 1);
        };
        if upstream_build == ConfirmedBeforeTheDownstream {
            sc.at(PROD_UP_EPOCH + 1)
                .build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH)
                .await;
            record().await;
        } else {
            let build = sc.execute_id(upstream(PROD_SCHEMA, "UP")).await;
            if upstream_build == PendingAtTheRecord {
                record().await;
            }
            assert!(sc.confirm(&build, transient_at(PROD_UP_EPOCH)).await);
            if upstream_build == ConfirmedAfterTheDownstream {
                record().await;
            }
        }
        assert_eq!(
            dev_verdict_over(&sc, PROD_DN_EPOCH, PROD_UP_EPOCH, 0).await,
            if upstream_build == ConfirmedBeforeTheDownstream {
                "skip_execution"
            } else {
                "ready_to_execute"
            },
            "{upstream_build:?}"
        );
    }
}

/// Prod's downstream is recorded reading its upstream's build; after the
/// record is acknowledged, a build of other SQL into the upstream is
/// granted and stays pending. The record's read preceded that grant: the
/// upstream's producer may have changed since, so dev's copy of the
/// downstream rebuilds, even within Lag tolerance.
#[tokio::test]
async fn a_build_of_other_logic_granted_after_a_record_is_a_producer_change() {
    for tolerance_seconds in [0, 1_000_000] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        sc.at(PROD_UP_EPOCH + 1)
            .build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH)
            .await;
        let stored = sc
            .record([prod_downstream().record(transient_at(PROD_DN_EPOCH))])
            .await
            .expect("record");
        assert_eq!(stored, 1);
        sc.execute_id(
            upstream(PROD_SCHEMA, "UP")
                .sql("select id, v, 'other' as m from CDO_DEMO_DB.prod_state_demo.in_up")
                .own_epoch(Some(PROD_UP_EPOCH)),
        )
        .await;
        assert_eq!(
            dev_verdict_over(&sc, PROD_DN_EPOCH, PROD_UP_EPOCH, tolerance_seconds).await,
            "ready_to_execute",
            "tolerance {tolerance_seconds} s"
        );
    }
}

/// Prod's downstream reads its upstream's build; then a build of other SQL
/// into the upstream is granted and stays pending. Within an hour's Lag
/// tolerance the downstream rebuilds, as it does once that build confirms:
/// a pending build of other logic is a possible producer change.
#[tokio::test]
async fn a_pending_build_of_other_logic_is_not_covered_by_lag_tolerance() {
    for confirmed in [false, true] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        sc.build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH).await;
        sc.build_with(prod_downstream(), transient_at(PROD_DN_EPOCH))
            .await;
        let other = sc
            .execute_id(
                upstream(PROD_SCHEMA, "UP")
                    .sql("select id, v, 'other' as m from CDO_DEMO_DB.prod_state_demo.in_up")
                    .own_epoch(Some(PROD_UP_EPOCH)),
            )
            .await;
        if confirmed {
            assert!(sc.confirm(&other, transient_at(PROD_UP_EPOCH)).await);
        }
        assert_eq!(
            sc.verdict(
                prod_downstream()
                    .own_epoch(Some(PROD_DN_EPOCH))
                    .tolerance_seconds(3_600)
            )
            .await,
            "ready_to_execute",
            "confirmed: {confirmed}"
        );
    }
}

/// Prod's upstream is built twice with the same SQL at one epoch, and
/// prod's downstream is recorded reading it at that epoch, before or after
/// the second build confirms. Either way the producer is that logic and
/// the rows are either build's: within Lag tolerance the downstream is
/// reused, and at zero tolerance it rebuilds.
#[tokio::test]
async fn a_record_over_same_logic_builds_is_judged_alike_in_either_order() {
    for (recorded_first, tolerance_seconds) in
        [(true, 3_600), (false, 3_600), (true, 0), (false, 0)]
    {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        let early = sc.at(PROD_UP_EPOCH + 1);
        early
            .build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH)
            .await;
        let second = early
            .execute_id(
                upstream(PROD_SCHEMA, "UP")
                    .upstream(&relation(PROD_SCHEMA, "IN_UP"), INPUT_EPOCH + 1)
                    .own_epoch(Some(PROD_UP_EPOCH)),
            )
            .await;
        let record = || async {
            let stored = sc
                .record([prod_downstream().record(transient_at(PROD_DN_EPOCH).runtime(1_000))])
                .await
                .expect("record");
            assert_eq!(stored, 1);
        };
        if recorded_first {
            record().await;
        }
        assert!(early.confirm(&second, transient_at(PROD_UP_EPOCH)).await);
        if !recorded_first {
            record().await;
        }
        assert_eq!(
            sc.verdict(
                prod_downstream()
                    .own_epoch(Some(PROD_DN_EPOCH))
                    .tolerance_seconds(tolerance_seconds)
            )
            .await,
            if tolerance_seconds > 0 {
                "skip_execution"
            } else {
                "ready_to_execute"
            },
            "recorded first: {recorded_first}, tolerance {tolerance_seconds} s"
        );
    }
}

/// Prod's downstream ran from 6 s to 10 s after its upstream's first build
/// reported its epoch, and is recorded reading that epoch. A build whose
/// confirmation the server learned of during the downstream's run (9 s,
/// 10 s), with the record delivered before or after it, is not shown to
/// precede the read: dev's copy of the downstream rebuilds at zero Lag
/// tolerance. One confirmed before the run (5 s) is what it read.
#[tokio::test]
async fn a_record_names_a_build_only_when_it_confirmed_before_the_read() {
    for (confirmed_after, recorded_first, reused) in [
        (9_000, false, false),
        (10_000, true, false),
        (10_000, false, false),
        (5_000, false, true),
    ] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        let build = sc
            .at(PROD_UP_EPOCH - 1_000)
            .execute_id(upstream(PROD_SCHEMA, "UP"))
            .await;
        let finished = PROD_UP_EPOCH + 10_000;
        let record = || async {
            let stored = sc
                .record([prod_downstream().record(transient_at(finished).runtime(4_000))])
                .await
                .expect("record");
            assert_eq!(stored, 1);
        };
        if recorded_first {
            record().await;
        }
        assert!(
            sc.at(PROD_UP_EPOCH + confirmed_after)
                .confirm(&build, transient_at(PROD_UP_EPOCH))
                .await
        );
        if !recorded_first {
            record().await;
        }
        assert_eq!(
            dev_verdict_over(&sc, finished, PROD_UP_EPOCH, 0).await,
            if reused {
                "skip_execution"
            } else {
                "ready_to_execute"
            },
            "confirmed after {confirmed_after} ms, recorded first: {recorded_first}"
        );
    }
}

/// Prod's upstream is built twice with the same SQL at one epoch: the first
/// confirms before prod's downstream runs, the second after it finished.
/// The downstream is recorded before or after the second confirmation.
/// Either way the producer is that logic and the rows either build's:
/// within Lag tolerance the downstream is reused, at zero it rebuilds.
#[tokio::test]
async fn a_late_same_logic_confirmation_keeps_the_known_producer() {
    for (recorded_first, tolerance_seconds) in
        [(true, 3_600), (false, 3_600), (true, 0), (false, 0)]
    {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        let early = sc.at(PROD_UP_EPOCH + 1);
        early
            .build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH)
            .await;
        let second = early
            .execute_id(
                upstream(PROD_SCHEMA, "UP")
                    .upstream(&relation(PROD_SCHEMA, "IN_UP"), INPUT_EPOCH + 1)
                    .own_epoch(Some(PROD_UP_EPOCH)),
            )
            .await;
        let record = || async {
            let stored = sc
                .record([prod_downstream().record(transient_at(PROD_DN_EPOCH).runtime(1_000))])
                .await
                .expect("record");
            assert_eq!(stored, 1);
        };
        if recorded_first {
            record().await;
        }
        assert!(
            sc.at(PROD_DN_EPOCH + 1_000)
                .confirm(&second, transient_at(PROD_UP_EPOCH))
                .await
        );
        if !recorded_first {
            record().await;
        }
        assert_eq!(
            sc.verdict(
                prod_downstream()
                    .own_epoch(Some(PROD_DN_EPOCH))
                    .tolerance_seconds(tolerance_seconds)
            )
            .await,
            if tolerance_seconds > 0 {
                "skip_execution"
            } else {
                "ready_to_execute"
            },
            "recorded first: {recorded_first}, tolerance {tolerance_seconds} s"
        );
    }
}

/// DuckDB: the upstream confirms at ordinal 11, and a downstream recorded
/// reading it at 11 finishes at 12. Ordinals order DuckDB's writes, so the
/// downstream read that build: its unchanged resubmit is reused, as when
/// the upstream itself was recorded.
#[tokio::test]
async fn a_duckdb_record_at_a_builds_ordinal_read_that_build() {
    for upstream_recorded in [false, true] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await;
        let up = "\"db\".\"up\".\"result\"";
        if upstream_recorded {
            let stored = sc
                .record([duckdb_model("up").record(duckdb_ctas_at(11))])
                .await
                .expect("record");
            assert_eq!(stored, 1);
        } else {
            sc.build_with(duckdb_model("up"), duckdb_ctas_at(11)).await;
        }
        let downstream = duckdb_model("dn")
            .sql("select id, amount from db.up.result")
            .no_tables()
            .upstream(up, 11);
        let stored = sc
            .record([downstream.record(duckdb_ctas_at(12))])
            .await
            .expect("record");
        assert_eq!(stored, 1);
        assert_eq!(
            sc.verdict(downstream.own_epoch(Some(12))).await,
            "skip_execution",
            "upstream recorded: {upstream_recorded}"
        );
    }
}

/// Dev copies prod's upstream from build A at epoch E; then build B, of
/// other SQL, confirms at E + 100 ms, before prod's downstream starts. The
/// downstream is recorded reading the upstream at E: a client can report a
/// metadata epoch behind the write it read, so it may have read B. Dev's
/// downstream over its frozen copy of A rebuilds at zero Lag tolerance.
#[tokio::test]
async fn a_later_write_before_the_run_may_be_what_an_exact_epoch_read() {
    let server = start_server().await;
    let sc = Scenario::connect(&server).await.at(NOW);
    let early = sc.at(PROD_UP_EPOCH + 1);
    early
        .build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH)
        .await;
    let up_copy = early
        .register_clone(
            demo::copy(&relation(PROD_SCHEMA, "UP"), &relation(DEV_SCHEMA, "UP"))
                .execution_type(ExecutionType::Full)
                .source_epoch(PROD_UP_EPOCH)
                .label("dbt_node_unique_id", "model.jaffle_shop.up"),
        )
        .await
        .expect("RegisterClone")
        .ready_to_clone
        .expect("the copy is granted")
        .request_id;
    assert!(
        early
            .confirm(&up_copy, transient_at(PROD_UP_EPOCH + 50))
            .await
    );
    let b = early
        .execute_id(
            upstream(PROD_SCHEMA, "UP")
                .sql("select id, 0 as v from CDO_DEMO_DB.prod_state_demo.in_up")
                .own_epoch(Some(PROD_UP_EPOCH)),
        )
        .await;
    assert!(early.confirm(&b, transient_at(PROD_UP_EPOCH + 100)).await);
    let stored = sc
        .record([prod_downstream().record(transient_at(PROD_DN_EPOCH).runtime(1_000))])
        .await
        .expect("record");
    assert_eq!(stored, 1);
    let copy = register(&sc, ExecutionType::Merge, "SM", "SM", PROD_DN_EPOCH).await;
    assert!(sc.confirm(&copy, transient_at(COPY_EPOCH)).await);
    let dev = downstream(
        ExecutionType::Merge,
        DEV_SCHEMA,
        "SM",
        &relation(DEV_SCHEMA, "UP"),
        PROD_UP_EPOCH + 50,
        Some(COPY_EPOCH),
    );
    assert_eq!(sc.verdict(dev).await, "ready_to_execute");
}

/// Prod's downstream ran from 6 s to 10 s after T and read its upstream at
/// the epoch a recorded build of it reports: 9 s, recorded in the same
/// batch or in an earlier one. The build completed during the run, so it
/// is not shown to precede the read: dev's copy of the downstream rebuilds
/// at zero Lag tolerance. A build recorded at 5 s preceded it.
#[tokio::test]
async fn a_recorded_build_names_the_producer_only_when_it_preceded_the_run() {
    for (built_after, same_batch, reused) in [
        (9_000, true, false),
        (9_000, false, false),
        (5_000, false, true),
    ] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        let built = PROD_UP_EPOCH + built_after;
        let finished = PROD_UP_EPOCH + 10_000;
        let producer = upstream(PROD_SCHEMA, "UP").record(transient_at(built));
        let consumer = downstream(
            ExecutionType::Merge,
            PROD_SCHEMA,
            "SM",
            &relation(PROD_SCHEMA, "UP"),
            built,
            None,
        )
        .record(transient_at(finished).runtime(4_000));
        let batches = if same_batch {
            vec![vec![producer, consumer]]
        } else {
            vec![vec![producer], vec![consumer]]
        };
        for batch in batches {
            sc.record(batch).await.expect("record");
        }
        assert_eq!(
            dev_verdict_over(&sc, finished, built, 0).await,
            if reused {
                "skip_execution"
            } else {
                "ready_to_execute"
            },
            "built after {built_after} ms, same batch: {same_batch}"
        );
    }
}

/// A four-second run whose record reaches the server 10.02 s after T must
/// have started by 6.02 s on the server's clock. Its upstream's build
/// confirmed at 6.2 s: even with the warehouse's clock 400 ms ahead, so
/// that its start reads 6.4 s, the build is not shown to precede the read,
/// and dev's copy of the downstream rebuilds at zero Lag tolerance.
#[tokio::test]
async fn the_records_receipt_bounds_when_its_run_started() {
    let server = start_server().await;
    let sc = Scenario::connect(&server).await.at(NOW);
    let t = PROD_UP_EPOCH;
    let build = sc.at(t).execute_id(upstream(PROD_SCHEMA, "UP")).await;
    assert!(
        sc.at(t + 6_200)
            .confirm(&build, transient_at(t + 6_100))
            .await
    );
    let consumer = downstream(
        ExecutionType::Merge,
        PROD_SCHEMA,
        "SM",
        &relation(PROD_SCHEMA, "UP"),
        t + 6_100,
        None,
    )
    .record(transient_at(t + 10_400).runtime(4_000));
    sc.at(t + 10_020).record([consumer]).await.expect("record");
    assert_eq!(
        dev_verdict_over(&sc, t + 10_400, t + 6_100, 0).await,
        "ready_to_execute"
    );
}

/// DuckDB: the upstream confirms at ordinal 11, and a replacement build of
/// it is granted and stays pending. A downstream recorded reading 11 and
/// finishing at 12 read the build at 11, which no other write can have
/// supplied: its unchanged resubmit is reused, as a submitted downstream's
/// is.
#[tokio::test]
async fn a_duckdb_ordinal_identifies_its_writer_despite_a_pending_one() {
    for recorded in [true, false] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await;
        let up = "\"db\".\"up\".\"result\"";
        sc.build_with(duckdb_model("up"), duckdb_ctas_at(11)).await;
        sc.execute_id(
            duckdb_model("up")
                .sql("select id, amount + 2 as amount from db.raw.input")
                .own_epoch(Some(11)),
        )
        .await;
        let downstream = duckdb_model("dn")
            .sql("select id, amount from db.up.result")
            .no_tables()
            .upstream(up, 11);
        if recorded {
            sc.record([downstream.record(duckdb_ctas_at(12))])
                .await
                .expect("record");
        } else {
            sc.build_with(downstream.clone(), duckdb_ctas_at(12)).await;
        }
        assert_eq!(
            sc.verdict(downstream.own_epoch(Some(12))).await,
            "skip_execution",
            "recorded: {recorded}"
        );
    }
}

/// Dev freezes a copy of prod's upstream build A. Prod's downstream reads
/// the upstream at A's epoch and is published, submitted or recorded.
/// Then a record of build B, of other SQL, arrives: B completed after A and
/// before the downstream finished, so it may be what the downstream read.
/// Dev's downstream over its frozen copy of A rebuilds at zero Lag
/// tolerance, as it does when B's record arrives first.
#[tokio::test]
async fn a_late_producer_record_reopens_a_published_read() {
    for (submitted, b_first) in [(true, false), (false, false), (false, true)] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        let early = sc.at(PROD_UP_EPOCH + 1);
        early
            .build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH)
            .await;
        let up_copy = early
            .register_clone(
                demo::copy(&relation(PROD_SCHEMA, "UP"), &relation(DEV_SCHEMA, "UP"))
                    .execution_type(ExecutionType::Full)
                    .source_epoch(PROD_UP_EPOCH)
                    .label("dbt_node_unique_id", "model.jaffle_shop.up"),
            )
            .await
            .expect("RegisterClone")
            .ready_to_clone
            .expect("the copy is granted")
            .request_id;
        assert!(
            early
                .confirm(&up_copy, transient_at(PROD_UP_EPOCH + 50))
                .await
        );
        let b = || async {
            sc.record([upstream(PROD_SCHEMA, "UP")
                .sql("select id, 0 as v from CDO_DEMO_DB.prod_state_demo.in_up")
                .record(transient_at(PROD_UP_EPOCH + 100))])
                .await
                .expect("record B");
        };
        if b_first {
            b().await;
        }
        if submitted {
            sc.at(PROD_DN_EPOCH - 1_000)
                .build_with(prod_downstream(), transient_at(PROD_DN_EPOCH))
                .await;
        } else {
            sc.record([prod_downstream().record(transient_at(PROD_DN_EPOCH).runtime(1_000))])
                .await
                .expect("record");
        }
        if !b_first {
            b().await;
        }
        let copy = register(&sc, ExecutionType::Merge, "SM", "SM", PROD_DN_EPOCH).await;
        assert!(sc.confirm(&copy, transient_at(COPY_EPOCH)).await);
        let dev = downstream(
            ExecutionType::Merge,
            DEV_SCHEMA,
            "SM",
            &relation(DEV_SCHEMA, "UP"),
            PROD_UP_EPOCH + 50,
            Some(COPY_EPOCH),
        );
        assert_eq!(
            sc.verdict(dev).await,
            "ready_to_execute",
            "submitted: {submitted}, B first: {b_first}"
        );
    }
}

/// Dev freezes a copy of prod's upstream build A. B, of other SQL, is
/// granted after the copy and confirms before prod's downstream runs, but
/// reports an epoch 100 ms below A's: the server knows it wrote after A, so
/// a downstream recorded reading A's epoch may have read B. Dev's
/// downstream over its frozen copy of A rebuilds at zero Lag tolerance, as
/// with the downstream submitted.
#[tokio::test]
async fn a_write_known_to_follow_the_read_writer_may_have_supplied_the_read() {
    for submitted in [false, true] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        let early = sc.at(PROD_UP_EPOCH + 1);
        early
            .build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH)
            .await;
        let up_copy = early
            .register_clone(
                demo::copy(&relation(PROD_SCHEMA, "UP"), &relation(DEV_SCHEMA, "UP"))
                    .execution_type(ExecutionType::Full)
                    .source_epoch(PROD_UP_EPOCH)
                    .label("dbt_node_unique_id", "model.jaffle_shop.up"),
            )
            .await
            .expect("RegisterClone")
            .ready_to_clone
            .expect("the copy is granted")
            .request_id;
        assert!(
            early
                .confirm(&up_copy, transient_at(PROD_UP_EPOCH + 50))
                .await
        );
        let b = early
            .execute_id(
                upstream(PROD_SCHEMA, "UP")
                    .sql("select id, 0 as v from CDO_DEMO_DB.prod_state_demo.in_up")
                    .own_epoch(Some(PROD_UP_EPOCH)),
            )
            .await;
        assert!(early.confirm(&b, transient_at(PROD_UP_EPOCH - 100)).await);
        let read_a = downstream(
            ExecutionType::Merge,
            PROD_SCHEMA,
            "SM",
            &relation(PROD_SCHEMA, "UP"),
            PROD_UP_EPOCH,
            None,
        );
        if submitted {
            sc.at(PROD_DN_EPOCH - 1_000)
                .build_with(read_a, transient_at(PROD_DN_EPOCH))
                .await;
        } else {
            sc.record([read_a.record(transient_at(PROD_DN_EPOCH).runtime(1_000))])
                .await
                .expect("record");
        }
        let copy = register(&sc, ExecutionType::Merge, "SM", "SM", PROD_DN_EPOCH).await;
        assert!(sc.confirm(&copy, transient_at(COPY_EPOCH)).await);
        let dev = downstream(
            ExecutionType::Merge,
            DEV_SCHEMA,
            "SM",
            &relation(DEV_SCHEMA, "UP"),
            PROD_UP_EPOCH + 50,
            Some(COPY_EPOCH),
        );
        assert_eq!(
            sc.verdict(dev).await,
            "ready_to_execute",
            "submitted: {submitted}"
        );
    }
}

/// Dev freezes a copy of prod's upstream build A. A build of other SQL is
/// granted before prod's downstream runs and confirms after it finished,
/// reporting an epoch beyond the downstream's completion; then the
/// downstream is recorded reading A's epoch. The build was granted before
/// the read and may have written before it: dev's downstream over its
/// frozen copy of A rebuilds at zero Lag tolerance.
#[tokio::test]
async fn a_write_granted_before_the_read_counts_whatever_epoch_it_reports() {
    let server = start_server().await;
    let sc = Scenario::connect(&server).await.at(NOW);
    let early = sc.at(PROD_UP_EPOCH + 1);
    early
        .build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH)
        .await;
    let up_copy = early
        .register_clone(
            demo::copy(&relation(PROD_SCHEMA, "UP"), &relation(DEV_SCHEMA, "UP"))
                .execution_type(ExecutionType::Full)
                .source_epoch(PROD_UP_EPOCH)
                .label("dbt_node_unique_id", "model.jaffle_shop.up"),
        )
        .await
        .expect("RegisterClone")
        .ready_to_clone
        .expect("the copy is granted")
        .request_id;
    assert!(
        early
            .confirm(&up_copy, transient_at(PROD_UP_EPOCH + 50))
            .await
    );
    let other = sc
        .at(PROD_DN_EPOCH - 2_000)
        .execute_id(
            upstream(PROD_SCHEMA, "UP")
                .sql("select id, 0 as v from CDO_DEMO_DB.prod_state_demo.in_up")
                .own_epoch(Some(PROD_UP_EPOCH)),
        )
        .await;
    assert!(
        sc.at(PROD_DN_EPOCH + 500)
            .confirm(&other, transient_at(PROD_DN_EPOCH + 1))
            .await
    );
    sc.record([prod_downstream().record(transient_at(PROD_DN_EPOCH).runtime(1_000))])
        .await
        .expect("record");
    let copy = register(&sc, ExecutionType::Merge, "SM", "SM", PROD_DN_EPOCH).await;
    assert!(sc.confirm(&copy, transient_at(COPY_EPOCH)).await);
    let dev = downstream(
        ExecutionType::Merge,
        DEV_SCHEMA,
        "SM",
        &relation(DEV_SCHEMA, "UP"),
        PROD_UP_EPOCH + 50,
        Some(COPY_EPOCH),
    );
    assert_eq!(sc.verdict(dev).await, "ready_to_execute");
}

/// Prod's upstream is written 65 more times with the same SQL after the
/// build prod's downstream read, before the downstream finished; the
/// downstream is recorded, separately or in one batch with the writes.
/// The producer is that one logic: within Lag tolerance it is reused.
#[tokio::test]
async fn many_same_logic_writes_keep_the_known_producer() {
    for one_batch in [false, true] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(NOW);
        sc.at(PROD_UP_EPOCH + 1)
            .build(upstream(PROD_SCHEMA, "UP"), PROD_UP_EPOCH)
            .await;
        let writes: Vec<_> = (1..=65)
            .map(|n| upstream(PROD_SCHEMA, "UP").record(transient_at(PROD_UP_EPOCH + n)))
            .collect();
        let consumer = prod_downstream().record(transient_at(PROD_DN_EPOCH).runtime(1_000));
        if one_batch {
            let mut batch = writes;
            batch.push(consumer);
            sc.record(batch).await.expect("record");
        } else {
            sc.record(writes).await.expect("record writes");
            sc.record([consumer]).await.expect("record");
        }
        assert_eq!(
            sc.verdict(
                downstream(
                    ExecutionType::Merge,
                    PROD_SCHEMA,
                    "SM",
                    &relation(PROD_SCHEMA, "UP"),
                    PROD_UP_EPOCH + 65,
                    Some(PROD_DN_EPOCH),
                )
                .tolerance_seconds(3_600)
            )
            .await,
            "skip_execution",
            "one batch: {one_batch}"
        );
    }
}

/// DuckDB: A writes the upstream at ordinal 11, other SQL at 12; then a
/// downstream reports reading 11. It read A: on its resubmit over 12,
/// within Lag tolerance, it rebuilds, whether it was recorded or
/// submitted, as the producer changed.
#[tokio::test]
async fn a_duckdb_read_is_attributed_to_its_exact_ordinal_on_both_paths() {
    for recorded in [true, false] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await;
        let up = "\"db\".\"up\".\"result\"";
        sc.build_with(duckdb_model("up"), duckdb_ctas_at(11)).await;
        sc.build_with(
            duckdb_model("up")
                .sql("select id, amount + 2 as amount from db.raw.input")
                .own_epoch(Some(11)),
            duckdb_ctas_at(12),
        )
        .await;
        let downstream = duckdb_model("dn")
            .sql("select id, amount from db.up.result")
            .no_tables()
            .upstream(up, 11)
            .tolerance_seconds(3_600);
        if recorded {
            sc.record([downstream.record(duckdb_ctas_at(13))])
                .await
                .expect("record");
        } else {
            sc.build_with(downstream.clone(), duckdb_ctas_at(13)).await;
        }
        let resubmit = downstream.upstream(up, 12).own_epoch(Some(13));
        assert_eq!(
            sc.verdict(resubmit).await,
            "ready_to_execute",
            "recorded: {recorded}"
        );
    }
}

/// DuckDB: the upstream's build at ordinal 11 is recorded twice, and a
/// replacement is granted after a downstream read 11. The unchanged
/// resubmit still reads 11, which identifies one write: it is reused.
#[tokio::test]
async fn a_duckdb_ordinal_read_unchanged_is_reused_over_duplicates_and_later_grants() {
    let server = start_server().await;
    let sc = Scenario::connect(&server).await;
    let up = "\"db\".\"up\".\"result\"";
    for _ in 0..2 {
        sc.record([duckdb_model("up").record(duckdb_ctas_at(11))])
            .await
            .expect("record");
    }
    let downstream = duckdb_model("dn")
        .sql("select id, amount from db.up.result")
        .no_tables()
        .upstream(up, 11);
    sc.build_with(downstream.clone(), duckdb_ctas_at(12)).await;
    sc.execute_id(
        duckdb_model("up")
            .sql("select id, amount + 2 as amount from db.raw.input")
            .own_epoch(Some(11)),
    )
    .await;
    assert_eq!(
        sc.verdict(downstream.own_epoch(Some(12))).await,
        "skip_execution"
    );
}
