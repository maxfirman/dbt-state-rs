# AGENTS.md

Compact orientation for coding agents working in this repo. Read the linked docs
in [`docs/`](docs/) before non-trivial changes.

## What this is
An open-source reimplementation of the **dbt State** ("query cache") gRPC
decision service (`api.state.dbt.com`) in Rust + Postgres. The server decides
BUILD / SKIP / CLONE / DEFER for each dbt node and records outcomes.
→ [docs/overview.md](docs/overview.md)

## Layout
- `crates/proto`: generated tonic stubs (server+client) from `proto/`.
- `crates/server`: the server. Modules to know:
  - `decision.rs`: the pure decision engine (`decide`), freshness, descriptions.
  - `reuse_candidate.rs`: pure Reuse candidate selection and Reuse qualification.
  - `data_test_history.rs`: Snowflake data-test inputs read through recorded copies (#200).
  - `submit_decision/`: how one submit is decided, end to end.
  - `copy_registration.rs`: how one RegisterClone request is decided and recorded.
  - `result_copy.rs`: pure Result copy planning (submit fallback and RegisterClone).
  - `explain.rs`: pure re-derivation of `dbt state explain` trees.
  - `volatile_evaluation.rs`: pure Volatile evaluation (`transformed_nodes_by_query`).
  - `warehouse.rs` + `warehouse/`: dialect policy and the Warehouse rules.
  - `store.rs` + `store/history.rs`: Postgres writes and scoped State history reads.
  - `request_scope.rs`: the one request scope (Organization, invocation and
    session ids) each gRPC handler and decision capture takes.
  - `services.rs` (gRPC handlers), `lib.rs` (`AppState`, `build_router`),
    `main.rs`, `admin.rs` (the `revoke-sessions` command).
  - `grpc_auth.rs`: `oidc` mode authentication layer (all RPCs but health).
- `crates/auth`: auth core shared by server, Token broker and UI (scope
  format, TOML auth config, tokens and JWKS, mapping rules, authenticated
  context). Pure apart from reading config and key files.
- `crates/broker`: the Token broker (discovery, JWKS, browser sign-in through
  the Upstream IdP, refresh, `client_credentials` pass-through, session check
  and revocation); in-process or standalone binary.
- `crates/harness`: recording proxy, `state-probe`, golden fixtures, differential
  and fuzz tools, integration tests.
  `crates/harness/fusion-driver` (outside the workspace) compiles against
  dbt-fusion (ELv2) for an opt-in suite: never vendor or copy Fusion source.
- `crates/ui`: optional read-only web console.
→ full module table in [docs/architecture.md](docs/architecture.md); deploying
`oidc` mode, with the revocation bounds and the tests behind them, in
[docs/operator-guide.md](docs/operator-guide.md)

## Build / test
```bash
cargo build
cargo test                              # needs Postgres at $DATABASE_URL
cargo test -p dbt-state-server --lib    # server library tests, no DB
cargo clippy --workspace --all-targets --features fuzz -- -D warnings   # CI lint
./scripts/duckdb-ci.sh                  # DuckDB acceptance cases (needs uv, Python 3.12, Postgres)
```
- `DATABASE_URL` default `postgres://dbtstate:dbtstate@localhost:55441/dbtstate`.
- `protoc` is required and must be on `PATH` (or set `PROTOC`). `tonic-prost-build`
  invokes it at build time.
→ [docs/development.md](docs/development.md)

## Critical gotchas
- **Preserve on-wire proto service/method names.** The service literally named
  `Clone` collides with `std::clone::Clone`; `crates/proto/build.rs` patches the
  generated std-derive impl. Do not rename the service to "fix" it.
- **Decision engine is pure** (`decision.rs::decide`). Keep it I/O-free so the
  property tests (`decision_proptest.rs`) and conformance replay stay valid.
- **Reuse requires current evidence.** Invariants
  (→ [docs/correctness-handoff.md](docs/correctness-handoff.md), ADR 0007):
  1. Physical State history is scoped by organization, warehouse family,
     connection namespace (`table_namespace`) and Target relation. Only the
     latest row in that scope can be reused, and its versioned
     SQL/dependency/context/config fingerprints must match. When the latest
     row has the submit's identity under another execution type and recorded
     the submit's genuine upstream names, the rebuild is judged against the
     latest row of the submit's type, never reused (ADR 0007 "Execution type
     change"); other upstream names are another identity (#116). A Snowflake
     data test has no Target relation: its history is its key (normalized
     SQL with inputs read through unchanged copies this server recorded,
     result-setting config) in the organization, family and namespace. Each
     key's latest confirmed run is reusable; an older run of the same test
     under another key is that key's latest, so it stays reusable (ADR 0007
     "Data-test history key", #200).
  2. Upstream drift is measured against the epoch recorded for each upstream at
     the build, by exact physical name; unknown epochs never prove freshness. A
     changed Upstream producer always rebuilds. Lag tolerance only turns a
     policy rebuild into a reuse.
  3. The Target relation's existence and External modifications are checked
     separately from upstream freshness.
  4. Cross-target Result copy: Snowflake matches by `table_namespace` +
     schema-abstracted logic + execution type, copies only FULL on submit
     (`Warehouse::submit_copy_admits`, #101) with one exception: a seed is
     copied on submit from the latest load of its reuse identity
     (`values_hash` + seed config) in another schema of its namespace, into
     an absent table or over one holding other values (#91,
     `result_copy::seed_lookup`). The schema-abstracted logic identity binds
     each dependency's schema-abstracted name to its definition (swapping two
     dependency definitions between references is not equivalent). A source
     qualifies only when the build it holds (a copy's, through its copy
     chain) recorded the inputs the submit reads, each by name or as its
     Stand-in at the exact recorded epoch, and on Snowflake the submit has
     that build's Physical binding (each reference resolved to the relation
     it reads; a user function call, which no request describes, has
     none, #272); it is then judged like a Reuse candidate, and an existing
     copy is revalidated the same way before reuse (#264, ADR 0007). A
     client-requested copy (RegisterClone) is reused only over the inputs of
     the build it holds, bound as that build's, at its recorded epochs,
     never because of its copy time. A RegisterClone or submit Result copy
     holds its recorded build only while the server's own write order (never
     client epochs) rules out every other write to each relation in its
     chain; otherwise the build is unknown and the copy rebuilds
     (`Store::write_between`, #271). Seed copies, upstream reads and
     own-target reuse under concurrent writes are not covered yet (#280).
     DuckDB has
     its own checked copy subset ([docs/duckdb.md](docs/duckdb.md)). Other
     dialects keep exact SQL and do no automatic cross-target reuse. A namespace
     alone never justifies SKIP.
  5. Data tests require their scoped identity (the history key on
     Snowflake, the unique id elsewhere) and complete cached results. Under
     `compare_unrendered_code`, models and data tests both use the dual
     rendered/template identity (a data test's template alternative stays
     scoped by unique id). A Snowflake `store_failures` test's audit
     relation is not an input: named exactly (#88), or as the only reported
     table in its schema its SQL and query dependencies never mention (#123,
     ADR 0008).
- **Org isolation.** Every store query is scoped by `org_id`: in
  `DBT_STATE_AUTH=none` from the `x-organization-id` metadata header (default
  `local`); in `oidc` mode from the authenticated context, after the token and
  the header's Organization are verified (`grpc_auth.rs`). Never weaken this.
- **Replay clock is test-only.** `Clock::Replay` lets a request's
  `x-dbt-state-replay-now-ms` header set the server clock
  (`crates/server/src/lib.rs`). Never enable it in a deployment: a client could
  choose its own build age.
- **Response shapes must match the hosted service exactly** (decision ints,
  rejection reasons, `decision_description` strings, both `ready_to_clone` and
  the deprecated `ready_to_clone_v1` oneof). → [docs/protocol.md](docs/protocol.md)
- **Hosted dbt State does not engage for DuckDB**, so live hosted validation
  needs Snowflake. Local DuckDB runs go through `dbt-state-duckdb` against this
  server ([docs/duckdb.md](docs/duckdb.md)).

## Validating faithfulness (do this when touching decision logic)
1. `cargo test`: includes the conformance replay of real captured traffic
   (`crates/harness/tests/conformance.rs`) and property invariants.
2. Opt-in differential fuzz vs the REAL service (burns dbt State metering, needs
   `~/.dbt/dbt_cloud.yml`):
   ```bash
   cargo run -p dbt-state-harness --features fuzz --bin diff-fuzz -- \
     --seeds golden/fixtures/<file>.jsonl --iterations 200
   ```
   This is empty-history discovery, not a conformance gate. New real-skip cases can be promoted into
   `golden/fixtures/` to grow the conformance corpus.
→ [docs/testing.md](docs/testing.md), [docs/harness.md](docs/harness.md)

## Conventions
- TDD: characterize behavior against the REAL service first when possible
  (recording proxy + `experiments/` drivers, see `docs/harness.md`), promote a
  golden fixture, add the assertion, then implement. Live captures require a dbt
  Cloud credential in `~/.dbt/dbt_cloud.yml` and a Snowflake target; **only ever
  mutate the demo database (`CDO_DEMO_DB`)**. When live access is unavailable,
  use primary client/protocol evidence and offline regressions; do not infer
  unresolved hosted policy. Record open questions in
  [docs/correctness-handoff.md](docs/correctness-handoff.md).
- Keep golden session files out of the tree; only `golden/fixtures/` is tracked
  (see `golden/README.md`).
- Don't commit unless asked; prefer small, focused commits.

## Agent guidance

- Before GitHub issue operations, read [issue-tracker.md](docs/agents/issue-tracker.md).
- Before triaging issues, read [triage-labels.md](docs/agents/triage-labels.md).
- Before domain exploration or design, read [domain.md](docs/agents/domain.md).
