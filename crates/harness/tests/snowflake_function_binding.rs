//! Cross-target Result copy over function calls (#272). Each pair of
//! targets reads one physical input ([`demo::SHARED_UP`]), so only what a
//! function call executes can differ. No request carries a user
//! function's definition or the relations its body reads, so a workload
//! calling one is never copied.
#[path = "support.rs"]
mod support;

use support::demo::{self, transient_at, NS};
use support::scenario::{Scenario, Submit};
use support::{rows, start_server, TestServer};

/// A model building `M` in `schema` projecting `expr` (`{schema}` replaced
/// by the target's schema) over the shared input.
fn model(schema: &str, expr: &str) -> Submit {
    demo::model(&demo::relation(schema, "M"), schema, "model.p.m")
        .sql(&format!(
            "select {} as id from CDO_DEMO_DB.raw.lp_up_a",
            expr.replace("{schema}", schema)
        ))
        .namespace(NS)
        .tolerance_seconds(0)
        .upstream(demo::SHARED_UP, 100)
}

/// [`model`] reading the shared input through the view `SHARED.V`, whose
/// definition projects `expr`.
fn over_shared_view(schema: &str, expr: &str) -> Submit {
    model(schema, "id")
        .sql("select id from CDO_DEMO_DB.SHARED.V")
        .dependency_in(
            &demo::relation("SHARED", "V"),
            &format!("create view V as select {expr} as id from CDO_DEMO_DB.raw.lp_up_a"),
            demo::CATALOG,
            "SHARED",
        )
}

/// A scenario on `server` with `prod` built.
async fn built(server: &TestServer, prod: Submit) -> Scenario {
    let sc = Scenario::connect(server).await;
    sc.build_with(prod, transient_at(500)).await;
    sc
}

async fn dev_builds(prod: Submit, dev: Submit) {
    let server = start_server().await;
    built(&server, prod).await.expect_execute(dev).await;
}

async fn dev_copies_prod(prod: Submit, dev: Submit) {
    let server = start_server().await;
    let grant = built(&server, prod).await.expect_clone(dev).await;
    assert_eq!(grant.clone_source, demo::relation("PROD", "M"));
}

/// An unqualified call resolves through each session's search path: the
/// two schemas can hold different functions of one name.
#[tokio::test]
async fn an_unqualified_user_function_builds() {
    dev_builds(model("PROD", "my_udf(id)"), model("DEV", "my_udf(id)")).await;
}

#[tokio::test]
async fn built_in_functions_copy() {
    let expr = "coalesce(upper(id::varchar), 'none')";
    dev_copies_prod(model("PROD", expr), model("DEV", expr)).await;
}

/// One function named in full (a function deferred to prod): its body may
/// have been replaced, or a table it reads changed, since prod's build.
#[tokio::test]
async fn a_shared_fully_qualified_function_builds() {
    let expr = "CDO_DEMO_DB.UTIL.MY_UDF(id)";
    dev_builds(model("PROD", expr), model("DEV", expr)).await;
}

/// dbt's `{{ function() }}` renders each target's own function in full.
#[tokio::test]
async fn a_per_target_function_builds() {
    let expr = "CDO_DEMO_DB.{schema}.MY_UDF(id)";
    dev_builds(model("PROD", expr), model("DEV", expr)).await;
}

/// The same view, read by both targets, calls a user function.
#[tokio::test]
async fn a_shared_view_calling_a_user_function_builds() {
    dev_builds(
        over_shared_view("PROD", "my_udf(id)"),
        over_shared_view("DEV", "my_udf(id)"),
    )
    .await;
    dev_copies_prod(
        over_shared_view("PROD", "abs(id)"),
        over_shared_view("DEV", "abs(id)"),
    )
    .await;
}

/// Snowflake has no built-in `CONVERT`; the parser reads it as its own
/// syntax rather than a function call.
#[tokio::test]
async fn a_user_function_the_parser_reads_as_syntax_builds() {
    dev_builds(
        model("PROD", "convert(id, id)"),
        model("DEV", "convert(id, id)"),
    )
    .await;
}

/// `GET_DDL` reads the object it names in the session's namespace.
#[tokio::test]
async fn a_built_in_reading_an_object_builds() {
    let expr = "get_ddl('TABLE', 'T')";
    dev_builds(model("PROD", expr), model("DEV", expr)).await;
}

/// `DATE_TRUNC('week', ..)` follows the session's `WEEK_START`, and
/// `ENCRYPT` draws a fresh random IV: neither result follows from the call.
#[tokio::test]
async fn a_built_in_reading_a_session_parameter_or_a_random_source_builds() {
    for expr in [
        "date_trunc('week', DATE '2025-04-05')",
        "encrypt(id::varchar, 'passphrase')",
    ] {
        let strict = |schema| model(schema, expr).tolerate_nondeterminism(false);
        dev_builds(strict("PROD"), strict("DEV")).await;
    }
    let expr = "date_trunc('month', DATE '2025-04-05')";
    let strict = |schema| model(schema, expr).tolerate_nondeterminism(false);
    dev_copies_prod(strict("PROD"), strict("DEV")).await;
}

/// `"RANDOM"()` is the built-in, so it is volatile as `RANDOM()` is.
#[tokio::test]
async fn a_quoted_volatile_built_in_builds_without_tolerance() {
    for expr in ["random()", "\"RANDOM\"()"] {
        let strict = |schema| model(schema, expr).tolerate_nondeterminism(false);
        dev_builds(strict("PROD"), strict("DEV")).await;
    }
}

/// Builds recorded before #272 keep their Physical binding (v5). A
/// built-in workload binds as it did; a build that called a user function
/// recorded a binding no later submit has, so it is never copied.
#[tokio::test]
async fn bindings_recorded_before_272_stay_safe() {
    // Each recorded by the binder at origin/main (500e823) for these
    // builds.
    const V5_BUILT_IN: &str = "f2417ccdcf812acf20d281e47fe3c4461a53aa12366626e2175806f8e7723f33";
    const V5_USER_FUNCTION: &str =
        "e2f2b0f015aa1be67477edbb19466d82b7cf5199b71409549bfd8bfabcdf4da2";
    let expr = "coalesce(upper(id::varchar), 'none')";
    let server = start_server().await;
    let sc = Scenario::connect(&server).await;
    let id = sc.build_with(model("PROD", expr), transient_at(500)).await;
    assert_eq!(
        rows::complete_execution(&server, &id).await["node_binding_hash"],
        V5_BUILT_IN,
        "the v5 binding of a built-in workload is unchanged"
    );

    let server = start_server().await;
    let sc = built(&server, model("PROD", "my_udf(id)")).await;
    support::legacy::stamp_physical_binding(
        &server,
        &demo::relation("PROD", "M"),
        V5_USER_FUNCTION,
    )
    .await;
    sc.expect_execute(model("DEV", "my_udf(id)")).await;
}

/// A client-requested copy (RegisterClone) of prod's build is judged on
/// the destination's first submit, when its SQL is known, by the same
/// binding check (#271): over a user function it rebuilds, as dev's
/// function may differ; over built-ins it is reused.
#[tokio::test]
async fn a_registered_copy_over_a_user_function_rebuilds() {
    use support::scenario::ExecutionType;
    const BASE: i64 = 1_795_864_600_000;
    const BUILT: i64 = BASE + 10_000;
    const COPIED: i64 = BASE + 30_000;
    let target = |schema: &str, kind: ExecutionType| {
        let name = format!("M_{}", kind.as_str_name());
        (demo::relation(schema, &name), name)
    };
    let model = |schema: &str, kind: ExecutionType, expr: &str, own: Option<i64>| {
        let (relation, name) = target(schema, kind);
        let model = demo::model(
            &relation,
            schema,
            &format!("model.p.{}", name.to_lowercase()),
        )
        .execution_type(kind)
        .sql(&format!("select {expr} as id from CDO_DEMO_DB.raw.lp_up_a"))
        .namespace(NS)
        .own_epoch(own)
        .upstream(demo::SHARED_UP, BASE);
        // A snapshot cannot set its Lag tolerance.
        if kind == ExecutionType::Snapshot {
            model
        } else {
            model.tolerance_seconds(0)
        }
    };
    for (expr, reused) in [("my_udf(id)", false), ("abs(id)", true)] {
        let server = start_server().await;
        let sc = Scenario::connect(&server).await.at(BASE + 60_000);
        for kind in [
            ExecutionType::Full,
            ExecutionType::Merge,
            ExecutionType::Snapshot,
        ] {
            sc.build_with(model("PROD", kind, expr, None), transient_at(BUILT))
                .await;
            let copy = sc
                .register_clone(
                    demo::copy(&target("PROD", kind).0, &target("DEV", kind).0)
                        .execution_type(kind)
                        .source_epoch(BUILT - 379),
                )
                .await
                .expect("RegisterClone")
                .ready_to_clone
                .expect("the copy is granted")
                .request_id;
            assert!(sc.confirm(&copy, transient_at(COPIED)).await);
            let dev = model("DEV", kind, expr, Some(COPIED));
            if reused {
                sc.expect_skip(dev).await;
            } else {
                sc.expect_execute(dev).await;
            }
        }
    }
}
