//! Read-only SQL guard for the two network transports (TBD-39 R09, generalised).
//!
//! Rustrino exposes one shared `SessionContext` over HTTP (`POST /query`,
//! `POST /api/explain`) and pgwire (simple + extended protocol), without
//! authentication. Before this module every transport accepted DDL
//! (`CREATE VIEW` persisted in the shared catalog, `CREATE EXTERNAL TABLE ...
//! LOCATION '<local file>'` read arbitrary server files), `COPY ... TO
//! '<path>'` (wrote arbitrary server files, also through `EXPLAIN ANALYZE
//! COPY`), `SET datafusion.*` (process-global engine configuration —
//! `datafusion.runtime.memory_limit = '1K'` breaks every later query for every
//! client) and DML.
//!
//! Policy — secure by default, opt-out by env var, read once at startup:
//! * default: queries only (`SELECT`/`WITH`/`VALUES`, `EXPLAIN` of a query,
//!   `SHOW`, `DESCRIBE`, transaction-control no-ops, session-local `SET`s);
//! * `RUSTRINO_ALLOW_DML=1`: additionally `INSERT`/`UPDATE`/`DELETE` — not
//!   `COPY`, even though DataFusion's `SQLOptions` bundles COPY with DML;
//! * `RUSTRINO_ALLOW_WRITE_SQL=1`: the pre-guard behaviour on every transport.
//!
//! Two enforcement layers, both allowlists (default-deny):
//! * **plan level** ([`SqlGuard::verify_plan`]): DataFusion's own
//!   `SQLOptions::verify_plan` over the `LogicalPlan`. It walks inputs *and*
//!   subqueries, so `EXPLAIN ANALYZE COPY`, `CREATE VIEW ... AS`, `SELECT ...
//!   INTO` (planned as `CreateMemoryTable`) and DML under a CTE are caught.
//!   Used by HTTP ([`SqlGuard::sql`] is the body of
//!   `SessionContext::sql_with_options` with the COPY refinement in between)
//!   and as defence in depth at the pgwire extended-protocol execute phase.
//! * **statement level** ([`SqlGuard::classify`]): an explicit `matches!`
//!   allowlist over the sqlparser `Statement` that `datafusion-postgres` hands
//!   to its `QueryHook`s. Needed because the simple protocol executes
//!   `statement.to_string()` through `SessionContext::sql` with no plan hook.
//!   `EXPLAIN` classifies its inner statement; queries are walked with the
//!   sqlparser visitor for `SELECT ... INTO` and data-modifying set
//!   expressions (`WITH ... INSERT`).
//!
//! `SET` over pgwire: the library's `SetShowHook` keeps `statement_timeout`,
//! `datestyle`, `bytea_output`, `intervalstyle`, `application_name`,
//! `extra_float_digits`, `search_path` and `SET TIME ZONE` in client metadata
//! but forwards every other `SET` to the shared `SessionContext`
//! (`execute_set_statement`). [`SqlGuardHook`] therefore runs *first* in the
//! hook chain: the session-local variables pass through to the library,
//! engine configuration (any dotted key such as `datafusion.execution.
//! batch_size`, plus the bare `timezone` alias the planner maps to
//! `datafusion.execution.time_zone`) is rejected, `SET timezone = ...` is
//! re-dispatched as the session-local `SET TIME ZONE`, and the remaining
//! driver-handshake `SET`s (`client_encoding`, `standard_conforming_strings`,
//! `SET SESSION CHARACTERISTICS ...`) succeed as no-ops that never reach the
//! engine.
//!
//! The local operator shell (`shell.rs`: `rustrino -c SQL` and the
//! interactive REPL) is deliberately NOT guarded — it is an operator tool on
//! the server host, not a network endpoint, and keeps full DDL/COPY/SET.
//!
//! Rejections: HTTP 403 with a message naming the env vars; pgwire SQLSTATE
//! 42501 (`insufficient_privilege`) with the same message.

use std::ops::ControlFlow;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DFSchema, ParamValues};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{EmptyRelation, LogicalPlan};
use datafusion::prelude::{DataFrame, SQLOptions, SessionContext};
use datafusion::sql::sqlparser::ast::{
    ObjectName, ObjectNamePart, Query, Set, SetExpr, Statement, Visit, Visitor,
};
use datafusion_postgres::hooks::set_show::SetShowHook;
use datafusion_postgres::hooks::{HookClient, QueryHook};
use datafusion_postgres::pgwire::api::results::{Response, Tag};
use datafusion_postgres::pgwire::api::ClientInfo;
use datafusion_postgres::pgwire::error::{ErrorInfo, PgWireError, PgWireResult};

/// Env var that restores the pre-guard behaviour (DDL + COPY + SET + DML).
pub const ENV_ALLOW_WRITE_SQL: &str = "RUSTRINO_ALLOW_WRITE_SQL";
/// Env var that re-enables only INSERT/UPDATE/DELETE.
pub const ENV_ALLOW_DML: &str = "RUSTRINO_ALLOW_DML";

/// SQLSTATE `insufficient_privilege`, the code pgwire clients see on rejection.
pub const SQLSTATE_INSUFFICIENT_PRIVILEGE: &str = "42501";

/// `SET` variables the pgwire library keeps in per-client metadata
/// (`datafusion-postgres` 0.16 `SetShowHook::try_respond_set_statements`).
/// They never reach the engine: even on the library's fallback path a key
/// without a `.` fails `ConfigOptions::set` ("could not find config
/// namespace") and is ignored.
const SESSION_LOCAL_SET_VARS: &[&str] = &[
    "statement_timeout",
    "datestyle",
    "bytea_output",
    "intervalstyle",
    "application_name",
    "extra_float_digits",
    "search_path",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GuardMode {
    /// Queries only (default).
    ReadOnly,
    /// Queries plus INSERT/UPDATE/DELETE (`RUSTRINO_ALLOW_DML=1`).
    ReadOnlyWithDml,
    /// Everything — the pre-guard behaviour (`RUSTRINO_ALLOW_WRITE_SQL=1`).
    AllowWriteSql,
}

/// Outcome of the statement-level classification used by the pgwire hook.
#[derive(Debug, Clone, PartialEq)]
pub enum Verdict {
    /// Hand the statement to the library / engine unchanged.
    Allow,
    /// Driver-handshake `SET`: answer `SET` without touching the engine.
    SetNoop,
    /// `SET timezone = <v>` / `SET timezone TO <v>`: the Postgres spelling of
    /// `SET TIME ZONE <v>`. The library keeps only the `SET TIME ZONE` form in
    /// client metadata; this form would be planned as the *global*
    /// `datafusion.execution.time_zone`. Carries the rewritten statement
    /// (boxed: `Statement` is large, the other variants are tiny).
    SetTimeZoneAlias(Box<Statement>),
    /// Reject with the carried message (HTTP 403 / SQLSTATE 42501).
    Deny(String),
}

/// Error of the guarded HTTP path: a guard rejection (4xx) or a DataFusion
/// error from parsing / planning / executing (mapped as before).
#[derive(Debug)]
pub enum GuardedSqlError {
    Rejected(String),
    DataFusion(DataFusionError),
}

#[derive(Debug)]
pub struct SqlGuard {
    mode: GuardMode,
    /// Rejections issued to clients so far (HTTP 403 + pgwire 42501), read
    /// by `/metrics` as `rustrino_sql_guard_rejected_total`.
    rejected: AtomicU64,
}

impl SqlGuard {
    pub fn new(mode: GuardMode) -> Self {
        SqlGuard {
            mode,
            rejected: AtomicU64::new(0),
        }
    }

    /// Statements rejected so far on any transport.
    pub fn rejected_total(&self) -> u64 {
        self.rejected.load(Ordering::Relaxed)
    }

    fn note_rejection(&self) {
        self.rejected.fetch_add(1, Ordering::Relaxed);
    }

    /// Read once at startup. `RUSTRINO_ALLOW_WRITE_SQL` wins over
    /// `RUSTRINO_ALLOW_DML`; truthy = `1`/`true`/`yes`/`on` (case-insensitive,
    /// same rule as the OpenAPI connector's `RUSTRINO_ALLOW_WRITES`).
    pub fn from_env() -> Self {
        let mode = if env_truthy(ENV_ALLOW_WRITE_SQL) {
            GuardMode::AllowWriteSql
        } else if env_truthy(ENV_ALLOW_DML) {
            GuardMode::ReadOnlyWithDml
        } else {
            GuardMode::ReadOnly
        };
        SqlGuard::new(mode)
    }

    /// Short mode tag for the startup log line.
    pub fn mode_name(&self) -> &'static str {
        match self.mode {
            GuardMode::ReadOnly => "read-only",
            GuardMode::ReadOnlyWithDml => "read-only+dml",
            GuardMode::AllowWriteSql => "write-sql-allowed",
        }
    }

    /// One-line description of the effective policy for the startup log.
    pub fn describe(&self) -> String {
        match self.mode {
            GuardMode::ReadOnly => format!(
                "SQL guard: read-only — DDL, COPY, engine SET and INSERT/UPDATE/DELETE are \
                 rejected on HTTP and pgwire ({ENV_ALLOW_WRITE_SQL}=1 restores write SQL, \
                 {ENV_ALLOW_DML}=1 allows INSERT/UPDATE/DELETE)"
            ),
            GuardMode::ReadOnlyWithDml => format!(
                "SQL guard: read-only + DML — INSERT/UPDATE/DELETE allowed ({ENV_ALLOW_DML}=1); \
                 DDL, COPY and engine SET are still rejected ({ENV_ALLOW_WRITE_SQL}=1 restores them)"
            ),
            GuardMode::AllowWriteSql => format!(
                "SQL guard: DISABLED ({ENV_ALLOW_WRITE_SQL}=1) — unauthenticated clients may run \
                 DDL/COPY/SET/DML on the shared engine"
            ),
        }
    }

    fn allows_dml(&self) -> bool {
        matches!(
            self.mode,
            GuardMode::ReadOnlyWithDml | GuardMode::AllowWriteSql
        )
    }

    /// DataFusion options for the plan-level check.
    pub fn sql_options(&self) -> SQLOptions {
        match self.mode {
            GuardMode::AllowWriteSql => SQLOptions::new(),
            GuardMode::ReadOnlyWithDml => SQLOptions::new()
                .with_allow_ddl(false)
                .with_allow_dml(true)
                .with_allow_statements(false),
            GuardMode::ReadOnly => SQLOptions::new()
                .with_allow_ddl(false)
                .with_allow_dml(false)
                .with_allow_statements(false),
        }
    }

    /// Plan-level check: DataFusion's `SQLOptions::verify_plan` (walks inputs
    /// and subqueries: `Analyze`/`Explain` wrappers, CTEs, nested DDL) plus,
    /// in DML-only mode, an explicit rejection of `COPY`, which `SQLOptions`
    /// files under DML. `Err` carries the client-facing rejection message.
    pub fn verify_plan(&self, plan: &LogicalPlan) -> Result<(), String> {
        if self.mode == GuardMode::AllowWriteSql {
            return Ok(());
        }
        self.sql_options()
            .verify_plan(plan)
            .map_err(|e| rejection(&plan_error_message(e)))?;
        if self.allows_dml() {
            plan.apply_with_subqueries(|node| {
                if matches!(node, LogicalPlan::Copy(_)) {
                    Err(DataFusionError::Plan("COPY not supported".to_string()))
                } else {
                    Ok(TreeNodeRecursion::Continue)
                }
            })
            .map_err(|e| rejection(&plan_error_message(e)))?;
        }
        Ok(())
    }

    /// HTTP path: parse + plan, verify, then execute — the three steps of
    /// `SessionContext::sql_with_options`, with [`Self::verify_plan`] in the
    /// middle so the COPY/DML distinction applies and the plan is built only
    /// once. In `AllowWriteSql` mode this is exactly `SessionContext::sql`.
    pub async fn sql(&self, ctx: &SessionContext, sql: &str) -> Result<DataFrame, GuardedSqlError> {
        let plan = ctx
            .state()
            .create_logical_plan(sql)
            .await
            .map_err(GuardedSqlError::DataFusion)?;
        self.verify_plan(&plan).map_err(|msg| {
            self.note_rejection();
            GuardedSqlError::Rejected(msg)
        })?;
        ctx.execute_logical_plan(plan)
            .await
            .map_err(GuardedSqlError::DataFusion)
    }

    /// Statement-level classification for pgwire (both protocols).
    /// Explicit allowlist; any variant not named here is denied.
    pub fn classify(&self, stmt: &Statement) -> Verdict {
        if self.mode == GuardMode::AllowWriteSql {
            return Verdict::Allow;
        }
        match stmt {
            Statement::Query(_) => self.allow_unless_nested_write(stmt),

            // EXPLAIN [ANALYZE] <inner>: ANALYZE executes the inner statement,
            // so the verdict is the inner statement's verdict.
            Statement::Explain { statement, .. } => self.classify(statement),
            // DESCRIBE <table>
            Statement::ExplainTable { .. } => Verdict::Allow,

            // Read-only SHOW variants (library answers some from client
            // metadata, DataFusion answers the rest from information_schema).
            Statement::ShowVariable { .. }
            | Statement::ShowVariables { .. }
            | Statement::ShowStatus { .. }
            | Statement::ShowTables { .. }
            | Statement::ShowColumns { .. }
            | Statement::ShowFunctions { .. }
            | Statement::ShowCreate { .. }
            | Statement::ShowDatabases { .. }
            | Statement::ShowSchemas { .. }
            | Statement::ShowViews { .. }
            | Statement::ShowObjects { .. }
            | Statement::ShowCollation { .. }
            | Statement::ShowCharset { .. } => Verdict::Allow,

            // Transaction control: the library answers BEGIN/COMMIT/ROLLBACK
            // as no-ops; drivers send them. SAVEPOINT/RELEASE keep whatever
            // behaviour they had (the planner rejects them, no side effect).
            Statement::StartTransaction { .. }
            | Statement::Commit { .. }
            | Statement::Rollback { .. }
            | Statement::Savepoint { .. }
            | Statement::ReleaseSavepoint { .. } => Verdict::Allow,

            Statement::Set(set) => self.classify_set(set),

            Statement::Insert { .. }
            | Statement::Update { .. }
            | Statement::Delete { .. }
            | Statement::Merge { .. } => {
                if self.allows_dml() {
                    self.allow_unless_nested_write(stmt)
                } else {
                    Verdict::Deny(rejection(&format!(
                        "{} (DML; {ENV_ALLOW_DML}=1 re-enables INSERT/UPDATE/DELETE)",
                        statement_kind(stmt)
                    )))
                }
            }

            // Default-deny: CREATE*/DROP*/ALTER*/COPY/TRUNCATE/PREPARE/EXECUTE/
            // DEALLOCATE/CALL/DISCARD/RESET/LOAD/ATTACH/PRAGMA/LISTEN/NOTIFY/
            // LOCK/GRANT/... and every variant a future sqlparser adds.
            other => Verdict::Deny(rejection(&statement_kind(other))),
        }
    }

    /// Queries (and, when allowed, DML) are walked for writes hidden inside:
    /// `SELECT ... INTO t` (planned as `CreateMemoryTable`) and data-modifying
    /// set expressions (`WITH ... INSERT`), at any nesting depth.
    fn allow_unless_nested_write(&self, stmt: &Statement) -> Verdict {
        match find_nested_write(stmt) {
            None => Verdict::Allow,
            Some(what) => Verdict::Deny(rejection(&what)),
        }
    }

    /// `SET` is the one statement family where "deny" would break drivers:
    /// pass session-local variables to the library, keep driver handshakes
    /// as no-ops, reject anything that would reach the engine's
    /// `SetVariable` (`datafusion.*`, any other dotted config namespace, and
    /// the planner's `timezone` alias of `datafusion.execution.time_zone`).
    /// Enumerated without a wildcard on purpose: a new `Set` variant in a
    /// future sqlparser must be classified explicitly.
    fn classify_set(&self, set: &Set) -> Verdict {
        match set {
            Set::SingleAssignment {
                scope,
                hivevar,
                variable,
                values,
            } => {
                let Some(name) = object_name_lower(variable) else {
                    return Verdict::Deny(rejection("SET with a function-valued variable name"));
                };
                let plain = scope.is_none() && !*hivevar;
                if plain && SESSION_LOCAL_SET_VARS.contains(&name.as_str()) {
                    return Verdict::Allow;
                }
                if plain && name == "timezone" && values.len() == 1 {
                    return Verdict::SetTimeZoneAlias(Box::new(Statement::Set(Set::SetTimeZone {
                        local: false,
                        value: values[0].clone(),
                    })));
                }
                if is_engine_config_key(&name) {
                    return Verdict::Deny(rejection(&format!(
                        "SET {name} (shared engine configuration, process-wide for every client)"
                    )));
                }
                Verdict::SetNoop
            }
            Set::ParenthesizedAssignments { variables, .. } => {
                deny_if_any_engine_key(variables.iter())
            }
            Set::MultipleAssignments { assignments } => {
                deny_if_any_engine_key(assignments.iter().map(|a| &a.name))
            }
            // Library keeps the time zone in client metadata (session-local).
            Set::SetTimeZone { local: false, .. } => Verdict::Allow,
            // `SET LOCAL TIME ZONE`: the planner rejects it; keep it a no-op.
            Set::SetTimeZone { local: true, .. } => Verdict::SetNoop,
            // Driver handshake forms with no engine meaning here.
            Set::SetNames { .. }
            | Set::SetNamesDefault {}
            | Set::SetRole { .. }
            | Set::SetTransaction { .. }
            | Set::SetSessionAuthorization(_)
            | Set::SetSessionParam(_) => Verdict::SetNoop,
        }
    }
}

fn deny_if_any_engine_key<'a>(names: impl Iterator<Item = &'a ObjectName>) -> Verdict {
    for name in names {
        match object_name_lower(name) {
            Some(n) if !is_engine_config_key(&n) => {}
            Some(n) => {
                return Verdict::Deny(rejection(&format!(
                    "SET {n} (shared engine configuration, process-wide for every client)"
                )))
            }
            None => return Verdict::Deny(rejection("SET with a function-valued variable name")),
        }
    }
    Verdict::SetNoop
}

/// Engine configuration keys are namespaced (`datafusion.execution.batch_size`,
/// `datafusion.runtime.memory_limit`, `<extension>.<key>`): `ConfigOptions::set`
/// requires a `.`; keys without one can never succeed. `timezone` is the one
/// bare alias the planner rewrites to `datafusion.execution.time_zone`.
fn is_engine_config_key(name: &str) -> bool {
    name.contains('.') || name == "timezone"
}

/// Unquoted, lowercased, dot-joined variable name (`"DataFusion"."execution".x`
/// and `"datafusion.execution.x"` both become `datafusion.execution.x`).
/// `None` for function-valued name parts (dialect-specific, never valid here).
fn object_name_lower(name: &ObjectName) -> Option<String> {
    let mut parts = Vec::with_capacity(name.0.len());
    for part in &name.0 {
        match part {
            ObjectNamePart::Identifier(ident) => parts.push(ident.value.to_lowercase()),
            ObjectNamePart::Function(_) => return None,
        }
    }
    Some(parts.join("."))
}

/// Walks a statement with the sqlparser visitor. Returns what was found:
/// a nested non-query statement (`WITH ... INSERT`, `(INSERT ...) UNION ...`)
/// or a `SELECT ... INTO` at any depth.
fn find_nested_write(stmt: &Statement) -> Option<String> {
    struct Finder {
        depth: usize,
    }
    impl Visitor for Finder {
        type Break = String;
        fn pre_visit_statement(&mut self, s: &Statement) -> ControlFlow<String> {
            self.depth += 1;
            if self.depth > 1 && !matches!(s, Statement::Query(_)) {
                return ControlFlow::Break(format!(
                    "{} nested inside a query (data-modifying set expression)",
                    statement_kind(s)
                ));
            }
            ControlFlow::Continue(())
        }
        fn post_visit_statement(&mut self, _s: &Statement) -> ControlFlow<String> {
            self.depth -= 1;
            ControlFlow::Continue(())
        }
        fn pre_visit_query(&mut self, q: &Query) -> ControlFlow<String> {
            match select_into_target(&q.body) {
                Some(target) => ControlFlow::Break(format!(
                    "SELECT ... INTO {target} (creates a table in the shared catalog)"
                )),
                None => ControlFlow::Continue(()),
            }
        }
    }
    match stmt.visit(&mut Finder { depth: 0 }) {
        ControlFlow::Break(what) => Some(what),
        ControlFlow::Continue(()) => None,
    }
}

/// `SELECT ... INTO <target>` anywhere in a set-expression tree. Exhaustive so
/// a new `SetExpr` variant must be classified explicitly.
fn select_into_target(body: &SetExpr) -> Option<String> {
    match body {
        SetExpr::Select(select) => select.into.as_ref().map(|into| into.name.to_string()),
        SetExpr::SetOperation { left, right, .. } => {
            select_into_target(left).or_else(|| select_into_target(right))
        }
        SetExpr::Query(query) => select_into_target(&query.body),
        // Nested statements are reported by `Finder::pre_visit_statement`.
        SetExpr::Insert(_)
        | SetExpr::Update(_)
        | SetExpr::Delete(_)
        | SetExpr::Merge(_)
        | SetExpr::Values(_)
        | SetExpr::Table(_) => None,
    }
}

/// Leading keywords of a statement for messages ("CREATE EXTERNAL TABLE",
/// "COPY", "DROP VIEW"): at most three alphabetic words of its display form.
fn statement_kind(stmt: &Statement) -> String {
    let text = stmt.to_string();
    let words: Vec<&str> = text
        .split_whitespace()
        .take_while(|w| w.chars().all(|c| c.is_ascii_alphabetic()))
        .take(3)
        .collect();
    if words.is_empty() {
        "statement".to_string()
    } else {
        words.join(" ")
    }
}

/// Inner message of a `DataFusionError::Plan` ("DDL not supported: CreateView"),
/// full display form for anything else.
fn plan_error_message(e: DataFusionError) -> String {
    match e {
        DataFusionError::Plan(msg) => msg,
        other => other.to_string(),
    }
}

/// The client-facing rejection text; always names both env vars.
fn rejection(what: &str) -> String {
    format!(
        "rejected by the read-only SQL guard: {what}. The shared engine accepts queries only; \
         set {ENV_ALLOW_WRITE_SQL}=1 to allow DDL/COPY/SET/DML, or {ENV_ALLOW_DML}=1 for \
         INSERT/UPDATE/DELETE only"
    )
}

fn env_truthy(name: &str) -> bool {
    std::env::var(name)
        .map(|v| {
            let v = v.trim().to_ascii_lowercase();
            v == "1" || v == "true" || v == "yes" || v == "on"
        })
        .unwrap_or(false)
}

// ─── pgwire hook ─────────────────────────────────────────────────────────────

/// First `QueryHook` in the `DfSessionService` chain (before `SetShowHook`
/// and `TransactionStatementHook`). Implements all three phases: Parse of the
/// extended protocol (so `prepare()` fails), the simple protocol (per
/// statement, so `SELECT 1; DROP VIEW v` rejects the second statement), and
/// the extended execute phase (defence in depth, additionally plan-checked).
pub struct SqlGuardHook {
    guard: Arc<SqlGuard>,
    /// Used only to re-dispatch `SET timezone = ...` as `SET TIME ZONE ...`.
    set_show: SetShowHook,
}

impl SqlGuardHook {
    pub fn new(guard: Arc<SqlGuard>) -> Self {
        SqlGuardHook {
            guard,
            set_show: SetShowHook,
        }
    }

    /// The 42501 error for a rejection, counted for `/metrics`.
    fn deny(&self, message: String) -> PgWireError {
        self.guard.note_rejection();
        deny(message)
    }
}

fn deny(message: String) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_string(),
        SQLSTATE_INSUFFICIENT_PRIVILEGE.to_string(),
        message,
    )))
}

fn set_ok() -> Response {
    Response::Execution(Tag::new("SET"))
}

/// The plan the library's own hooks return for `SET` at Parse time.
fn set_noop_plan() -> LogicalPlan {
    LogicalPlan::EmptyRelation(EmptyRelation {
        produce_one_row: true,
        schema: Arc::new(DFSchema::empty()),
    })
}

#[async_trait]
impl QueryHook for SqlGuardHook {
    async fn handle_simple_query(
        &self,
        statement: &Statement,
        session_context: &SessionContext,
        client: &mut dyn HookClient,
    ) -> Option<PgWireResult<Response>> {
        match self.guard.classify(statement) {
            Verdict::Allow => None,
            Verdict::SetNoop => Some(Ok(set_ok())),
            Verdict::SetTimeZoneAlias(stmt) => {
                self.set_show
                    .handle_simple_query(&stmt, session_context, client)
                    .await
            }
            Verdict::Deny(msg) => Some(Err(self.deny(msg))),
        }
    }

    async fn handle_extended_parse_query(
        &self,
        statement: &Statement,
        session_context: &SessionContext,
        client: &(dyn ClientInfo + Send + Sync),
    ) -> Option<PgWireResult<LogicalPlan>> {
        match self.guard.classify(statement) {
            Verdict::Allow => None,
            Verdict::SetNoop => Some(Ok(set_noop_plan())),
            Verdict::SetTimeZoneAlias(stmt) => {
                self.set_show
                    .handle_extended_parse_query(&stmt, session_context, client)
                    .await
            }
            Verdict::Deny(msg) => Some(Err(self.deny(msg))),
        }
    }

    async fn handle_extended_query(
        &self,
        statement: &Statement,
        logical_plan: &LogicalPlan,
        params: &ParamValues,
        session_context: &SessionContext,
        client: &mut dyn HookClient,
    ) -> Option<PgWireResult<Response>> {
        match self.guard.classify(statement) {
            Verdict::Allow => match self.guard.verify_plan(logical_plan) {
                Ok(()) => None,
                Err(msg) => Some(Err(self.deny(msg))),
            },
            Verdict::SetNoop => Some(Ok(set_ok())),
            Verdict::SetTimeZoneAlias(stmt) => {
                self.set_show
                    .handle_extended_query(&stmt, logical_plan, params, session_context, client)
                    .await
            }
            Verdict::Deny(msg) => Some(Err(self.deny(msg))),
        }
    }
}

// ─── tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    /// What the pgwire library hands to the hooks: sqlparser, Postgres dialect
    /// (`PostgresCompatibilityParser` adds rewrites that never change the
    /// statement kind).
    fn parse_pg(sql: &str) -> Vec<Statement> {
        Parser::new(&PostgreSqlDialect {})
            .try_with_sql(sql)
            .unwrap_or_else(|e| panic!("tokenize {sql:?}: {e}"))
            .parse_statements()
            .unwrap_or_else(|e| panic!("parse {sql:?}: {e}"))
    }

    fn one(sql: &str) -> Statement {
        let mut stmts = parse_pg(sql);
        assert_eq!(stmts.len(), 1, "{sql:?} should be one statement");
        stmts.remove(0)
    }

    fn ro() -> SqlGuard {
        SqlGuard::new(GuardMode::ReadOnly)
    }
    fn dml() -> SqlGuard {
        SqlGuard::new(GuardMode::ReadOnlyWithDml)
    }
    fn all() -> SqlGuard {
        SqlGuard::new(GuardMode::AllowWriteSql)
    }

    fn assert_denied(guard: &SqlGuard, sql: &str) {
        match guard.classify(&one(sql)) {
            Verdict::Deny(msg) => {
                assert!(
                    msg.contains(ENV_ALLOW_WRITE_SQL),
                    "{sql:?}: message must name the env var: {msg}"
                );
                assert!(
                    msg.contains(ENV_ALLOW_DML),
                    "{sql:?}: message must name the DML env var: {msg}"
                );
            }
            other => panic!("{sql:?} should be denied, got {other:?}"),
        }
    }

    fn assert_allowed(guard: &SqlGuard, sql: &str) {
        assert_eq!(
            guard.classify(&one(sql)),
            Verdict::Allow,
            "{sql:?} should be allowed"
        );
    }

    /// Representative shapes of the real dashboard corpus (538 queries, all
    /// SELECT/WITH): CTEs, UNION, subqueries, TVF calls, `::` casts, comments,
    /// leading whitespace, semicolons, Grafana macro leftovers.
    const CORPUS_SHAPES: &[&str] = &[
        "SELECT 1",
        "  \n\t SELECT 2 AS n ;",
        "-- leading comment\nSELECT 3 AS n /* trailing */",
        "/* block */ select 4",
        "WITH x AS (SELECT 1 AS a) SELECT a FROM x",
        "WITH a AS (SELECT 1 AS n), b AS (SELECT n FROM a) SELECT b.n FROM b JOIN a ON a.n = b.n",
        "SELECT 1 AS n UNION ALL SELECT 2 AS n",
        "(SELECT 1 AS n) UNION (SELECT 2 AS n) ORDER BY n LIMIT 10",
        "SELECT * FROM (SELECT 1 AS n) sub WHERE n IN (SELECT 1)",
        "SELECT CAST('7' AS INT)::BIGINT AS n, '2024-01-01'::TIMESTAMP AS ts",
        "SELECT ts_bin AS time, qw_terms(\"host_uuid\", 'size=10,min=1') AS c, max(\"max_score\") \
         FROM qw.default.\"events-by-host\" WHERE \"scored_at\" >= to_timestamp(1700000000) \
         GROUP BY ts_bin ORDER BY 1",
        "SELECT * FROM qw_raw('idx', 'query', 100, 'ts', 'now-1h', 'now')",
        "SELECT * FROM qw_agg('idx', 'query', 'terms:field=host,size=10', 'now-1h', 'now')",
        "SELECT value, timestamp FROM prom_instant('up')",
        "SELECT date_bin(INTERVAL '60' SECOND, ts, TIMESTAMP '1970-01-01') AS t, count(*) \
         FROM tenant.public.events GROUP BY 1",
        "SELECT host FROM tenant.public.sites WHERE regexp_match(host, '^(a|b)$') IS NOT NULL",
        "SELECT json_get_str(payload, 'k') AS v FROM tenant.public.t WHERE payload LIKE '%\"x\"%'",
        "SELECT CASE WHEN up IS NULL THEN 0 ELSE up END AS up FROM tenant.public.t",
        "SELECT a.x, b.y FROM tenant.public.a LEFT JOIN (SELECT 1 AS y, 1 AS k) b ON a.k = b.k",
        "SELECT * FROM tenant.public.t WHERE site IN ('a', 'b') AND ts BETWEEN 1 AND 2",
        "SELECT * FROM tenant.public.t WHERE 1 IN (NULL)",
        "SELECT count(*) FROM information_schema.tables",
        "SELECT DISTINCT host FROM tenant.public.t ORDER BY host DESC NULLS LAST",
        "SELECT coalesce(ts, 1) AS t, split_part(name, '-', 1) AS p FROM tenant.public.t",
        "SELECT list_element(regexp_match(h, '(x)'), 1) FROM tenant.public.t",
        "SELECT EXISTS (SELECT 1 FROM tenant.public.t WHERE x = 1) AS e",
        "VALUES (1, 'a'), (2, 'b')",
        "SELECT * FROM t WHERE 1 = 1 ; ",
    ];

    #[test]
    fn corpus_shapes_are_allowed() {
        let guard = ro();
        assert!(CORPUS_SHAPES.len() >= 25);
        for sql in CORPUS_SHAPES {
            assert_allowed(&guard, sql);
            // DataFusion's own parser (the HTTP side) sees the same kind.
            let df = datafusion::sql::parser::DFParser::parse_sql(sql)
                .unwrap_or_else(|e| panic!("DFParser {sql:?}: {e}"));
            for stmt in df {
                match stmt {
                    datafusion::sql::parser::Statement::Statement(s) => {
                        assert_eq!(guard.classify(&s), Verdict::Allow, "{sql:?}")
                    }
                    other => panic!("{sql:?}: unexpected DataFusion statement {other}"),
                }
            }
        }
    }

    #[test]
    fn read_only_statements_are_allowed() {
        let guard = ro();
        for sql in [
            "SHOW TABLES",
            "show tables",
            "SHOW COLUMNS FROM t",
            "SHOW datafusion.execution.batch_size",
            "SHOW statement_timeout",
            "SHOW TIME ZONE",
            "SHOW transaction isolation level",
            "SHOW FUNCTIONS",
            "DESCRIBE t",
            "DESCRIBE SELECT 1",
            "EXPLAIN SELECT 1",
            "EXPLAIN ANALYZE SELECT 1",
            "EXPLAIN VERBOSE WITH x AS (SELECT 1) SELECT * FROM x",
            "BEGIN",
            "START TRANSACTION",
            "COMMIT",
            "ROLLBACK",
            "SAVEPOINT s1",
            "RELEASE SAVEPOINT s1",
            "SET statement_timeout = 5000",
            "SET statement_timeout TO '5s'",
            "SET application_name = 'grafana'",
            "SET extra_float_digits = 3",
            "SET datestyle = 'ISO, MDY'",
            "SET intervalstyle = 'postgres'",
            "SET bytea_output = 'hex'",
            "SET search_path = public",
            "SET TIME ZONE 'UTC'",
            "set time zone 'Europe/Istanbul'",
        ] {
            assert_allowed(&guard, sql);
        }
    }

    #[test]
    fn write_statements_are_denied_by_default() {
        let guard = ro();
        for sql in [
            "CREATE VIEW v AS SELECT 42",
            "create view v as select 42",
            "CREATE OR REPLACE VIEW v AS SELECT 1",
            "CREATE TABLE t (a INT)",
            "CREATE TABLE t AS SELECT 1 AS a",
            // sqlparser-Postgres only knows Hive file formats here; DataFusion's
            // `STORED AS CSV` form is unparseable over pgwire (HTTP e2e covers it).
            "CREATE EXTERNAL TABLE e (a VARCHAR) STORED AS PARQUET LOCATION '/etc/passwd'",
            "CREATE SCHEMA s",
            "CREATE DATABASE d",
            "CREATE INDEX i ON t (a)",
            "CREATE FUNCTION f() RETURNS INT LANGUAGE SQL AS 'SELECT 1'",
            "DROP TABLE t",
            "DROP TABLE IF EXISTS t",
            "DROP VIEW v",
            "DROP SCHEMA s",
            "DROP FUNCTION f",
            "ALTER TABLE t ADD COLUMN b INT",
            "ALTER TABLE t RENAME TO u",
            "TRUNCATE TABLE t",
            "COPY (SELECT 1) TO '/tmp/x.csv'",
            "COPY t TO '/tmp/x.csv'",
            "COPY t FROM '/etc/passwd'",
            "INSERT INTO t VALUES (1)",
            "INSERT INTO t SELECT 1",
            "UPDATE t SET a = 1",
            "DELETE FROM t",
            "MERGE INTO t USING s ON t.a = s.a WHEN MATCHED THEN DELETE",
            "SELECT 1 AS a INTO t",
            "SELECT * INTO t FROM u",
            "WITH x AS (SELECT 1 AS a) SELECT a INTO t FROM x",
            "WITH x AS (SELECT 1 AS a INTO t) SELECT a FROM x",
            "SELECT * FROM (SELECT 1 AS a INTO t) sub",
            "SELECT 1 UNION SELECT 2 INTO t",
            "WITH x AS (SELECT 1 AS a) INSERT INTO t SELECT a FROM x",
            "WITH x AS (SELECT 1) DELETE FROM t",
            "WITH x AS (SELECT 1) UPDATE t SET a = 1",
            "PREPARE p AS SELECT 1",
            "EXECUTE p",
            "DEALLOCATE p",
            "DEALLOCATE ALL",
            "CALL f()",
            "DISCARD ALL",
            "RESET datafusion.execution.batch_size",
            "RESET ALL",
            "LISTEN chan",
            "NOTIFY chan",
            "GRANT SELECT ON t TO u",
            "VACUUM",
            "USE db",
            "COMMENT ON TABLE t IS 'x'",
            // EXPLAIN [ANALYZE] takes the inner statement's verdict
            "EXPLAIN ANALYZE COPY (SELECT 5) TO '/tmp/x.csv'",
            "EXPLAIN COPY (SELECT 5) TO '/tmp/x.csv'",
            "EXPLAIN ANALYZE CREATE VIEW v AS SELECT 1",
            "EXPLAIN CREATE TABLE t AS SELECT 1",
            "EXPLAIN ANALYZE INSERT INTO t VALUES (1)",
            "EXPLAIN ANALYZE SELECT 1 INTO t",
            "EXPLAIN ANALYZE SET datafusion.execution.batch_size = 7",
            // comments / case / whitespace cannot hide the kind
            "/* hi */ create /* there */ view v as select 1",
            "\n\t  DrOp   TaBlE   t  ;",
            "-- a comment\nCOPY (SELECT 1) TO '/tmp/x.csv' -- trailing",
        ] {
            assert_denied(&guard, sql);
        }
        // Dialect-specific forms: sqlparser-Postgres (what the pgwire library
        // uses) may refuse them at parse time, in which case they never reach
        // the hook; if a sqlparser upgrade starts accepting one, it must be
        // denied. Default-deny either way.
        let mut parsed = 0;
        for sql in [
            "LOAD 'x'",
            "ATTACH DATABASE 'x' AS y",
            "ATTACH 'x' AS y",
            "PRAGMA foo",
            "LOCK TABLES t READ",
            "LOCK TABLE t IN ACCESS EXCLUSIVE MODE",
            "ANALYZE TABLE t",
            "ANALYZE t",
            "UNLOAD (SELECT 1) TO 's3://x'",
            "INSTALL json",
            "KILL 1",
            "FLUSH TABLES",
            "CACHE TABLE t",
            "MSCK REPAIR TABLE t",
            "OPTIMIZE TABLE t",
            "DECLARE c CURSOR FOR SELECT 1",
            "FETCH NEXT FROM c",
            "CLOSE c",
            "CREATE ROLE r",
            "CREATE EXTENSION x",
            "ALTER ROLE r WITH LOGIN",
            "DENY SELECT ON t TO u",
            "RENAME TABLE t TO u",
        ] {
            match Parser::new(&PostgreSqlDialect {})
                .try_with_sql(sql)
                .and_then(|mut p| p.parse_statements())
            {
                Ok(stmts) => {
                    parsed += 1;
                    for s in &stmts {
                        assert!(
                            matches!(guard.classify(s), Verdict::Deny(_)),
                            "{sql:?} must be denied"
                        );
                    }
                }
                Err(_) => {} // unparseable over pgwire: cannot reach the hook
            }
        }
        assert!(
            parsed >= 5,
            "expected several of the dialect-specific forms to parse, got {parsed}"
        );
    }

    #[test]
    fn multi_statement_strings_classify_each_statement() {
        let guard = ro();
        let stmts = parse_pg("SELECT 1; DROP VIEW v; SELECT 2");
        assert_eq!(stmts.len(), 3);
        assert_eq!(guard.classify(&stmts[0]), Verdict::Allow);
        assert!(matches!(guard.classify(&stmts[1]), Verdict::Deny(_)));
        assert_eq!(guard.classify(&stmts[2]), Verdict::Allow);
    }

    #[test]
    fn set_classification() {
        let guard = ro();
        // engine configuration: dotted keys and the planner's timezone alias
        for sql in [
            "SET datafusion.execution.batch_size = 7",
            "set DATAFUSION.Execution.batch_size=7",
            "SET datafusion.execution.batch_size TO 7",
            "SET datafusion.runtime.memory_limit = '1K'",
            "SET datafusion.execution.time_zone = 'Asia/Tokyo'",
            "SET \"datafusion.execution.batch_size\" = 7",
            "SET \"DataFusion\".\"execution\".batch_size = 7",
            "SET some_extension.key = 1",
            "SET LOCAL datafusion.execution.batch_size = 7",
            "SET SESSION datafusion.execution.batch_size = 7",
            "SET LOCAL timezone = 'UTC'",
            "SET timezone = 'UTC', datafusion.execution.batch_size = 7",
        ] {
            assert_denied(&guard, sql);
        }
        // `SET timezone` → session-local SET TIME ZONE
        for sql in [
            "SET timezone = 'Asia/Tokyo'",
            "SET timezone TO 'Asia/Tokyo'",
            "SET TimeZone = UTC",
        ] {
            match guard.classify(&one(sql)) {
                Verdict::SetTimeZoneAlias(stmt) => match *stmt {
                    Statement::Set(Set::SetTimeZone {
                        local: false,
                        value,
                    }) => {
                        assert!(
                            value.to_string().contains("Asia/Tokyo")
                                || value.to_string().contains("UTC"),
                            "{sql}"
                        );
                    }
                    other => panic!("{sql:?}: expected SET TIME ZONE, got {other}"),
                },
                other => panic!("{sql:?}: expected SetTimeZoneAlias, got {other:?}"),
            }
        }
        // driver handshakes: no-op, never forwarded
        for sql in [
            "SET client_encoding = 'UTF8'",
            "SET client_encoding TO 'UTF8'",
            "SET standard_conforming_strings = on",
            "SET client_min_messages = warning",
            "SET LOCAL TIME ZONE 'UTC'",
            "SET LOCAL statement_timeout = 5",
            "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY",
            "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
            "SET NAMES 'UTF8'",
            "SET ROLE none",
            "SET SESSION AUTHORIZATION DEFAULT",
        ] {
            assert_eq!(guard.classify(&one(sql)), Verdict::SetNoop, "{sql:?}");
        }
    }

    #[test]
    fn dml_mode_allows_only_insert_update_delete() {
        let guard = dml();
        for sql in [
            "INSERT INTO t VALUES (1)",
            "INSERT INTO t SELECT 1",
            "UPDATE t SET a = 1",
            "DELETE FROM t",
            "EXPLAIN ANALYZE INSERT INTO t VALUES (1)",
        ] {
            assert_allowed(&guard, sql);
        }
        for sql in [
            "CREATE VIEW v AS SELECT 1",
            "COPY (SELECT 1) TO '/tmp/x.csv'",
            "COPY t FROM '/etc/passwd'",
            "SET datafusion.execution.batch_size = 7",
            "SELECT 1 AS a INTO t",
            "INSERT INTO t SELECT 1 AS a INTO u",
            "DROP TABLE t",
            "PREPARE p AS SELECT 1",
        ] {
            assert_denied(&guard, sql);
        }
    }

    #[test]
    fn allow_write_sql_mode_allows_everything() {
        let guard = all();
        for sql in [
            "SELECT 1",
            "CREATE VIEW v AS SELECT 42",
            "DROP TABLE t",
            "COPY (SELECT 1) TO '/tmp/x.csv'",
            "SET datafusion.execution.batch_size = 7",
            "SET timezone = 'UTC'",
            "SET client_encoding = 'UTF8'",
            "INSERT INTO t VALUES (1)",
            "SELECT 1 INTO t",
            "PREPARE p AS SELECT 1",
            "EXPLAIN ANALYZE COPY (SELECT 5) TO '/tmp/x.csv'",
        ] {
            assert_allowed(&guard, sql);
        }
    }

    #[test]
    fn rejection_messages_and_modes() {
        assert!(rejection("CREATE VIEW").contains("RUSTRINO_ALLOW_WRITE_SQL=1"));
        assert!(rejection("CREATE VIEW").contains("RUSTRINO_ALLOW_DML=1"));
        assert_eq!(
            statement_kind(&one(
                "CREATE EXTERNAL TABLE e (a VARCHAR) STORED AS PARQUET LOCATION '/x'"
            )),
            "CREATE EXTERNAL TABLE"
        );
        assert_eq!(statement_kind(&one("COPY (SELECT 1) TO '/x'")), "COPY");
        assert_eq!(
            statement_kind(&one("DROP VIEW IF EXISTS v")),
            "DROP VIEW IF"
        );
        assert_eq!(ro().mode_name(), "read-only");
        assert_eq!(dml().mode_name(), "read-only+dml");
        assert_eq!(all().mode_name(), "write-sql-allowed");
        assert!(ro().describe().contains(ENV_ALLOW_WRITE_SQL));
        assert!(all().describe().contains("DISABLED"));
        assert!(is_engine_config_key("datafusion.execution.batch_size"));
        assert!(is_engine_config_key("timezone"));
        assert!(!is_engine_config_key("client_encoding"));
    }

    // ── plan level ──────────────────────────────────────────────────────────

    async fn ctx_with_table() -> SessionContext {
        use datafusion::arrow::array::{ArrayRef, Int32Array};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::prelude::SessionConfig;
        let ctx =
            SessionContext::new_with_config(SessionConfig::new().with_information_schema(true));
        let batch = RecordBatch::try_from_iter(vec![(
            "a",
            Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef,
        )])
        .expect("batch");
        ctx.register_batch("t", batch).expect("register t");
        ctx
    }

    async fn plan(ctx: &SessionContext, sql: &str) -> LogicalPlan {
        ctx.state()
            .create_logical_plan(sql)
            .await
            .unwrap_or_else(|e| panic!("plan {sql:?}: {e}"))
    }

    #[tokio::test]
    async fn plan_level_verify_matches_mode() {
        let ctx = ctx_with_table().await;
        let read_only = [
            "SELECT 1",
            "SELECT a FROM t WHERE a IN (SELECT a FROM t)",
            "WITH x AS (SELECT a FROM t) SELECT * FROM x",
            "EXPLAIN SELECT a FROM t",
            "EXPLAIN ANALYZE SELECT a FROM t",
            "SHOW datafusion.execution.batch_size",
            "SHOW TABLES",
            "DESCRIBE t",
            "SELECT count(*) FROM information_schema.tables",
        ];
        let ddl = [
            "CREATE VIEW v AS SELECT a FROM t",
            "CREATE TABLE t2 AS SELECT a FROM t",
            "SELECT a INTO t3 FROM t",
            "CREATE EXTERNAL TABLE e (a VARCHAR) STORED AS CSV LOCATION '/dev/null'",
            "DROP TABLE t",
            "EXPLAIN ANALYZE CREATE VIEW v AS SELECT a FROM t",
            "EXPLAIN CREATE VIEW v AS SELECT a FROM t",
        ];
        let dml_sqls = [
            "INSERT INTO t VALUES (3)",
            "INSERT INTO t SELECT a FROM t",
            "UPDATE t SET a = 9",
            "DELETE FROM t",
            "EXPLAIN ANALYZE INSERT INTO t VALUES (3)",
        ];
        let copy = [
            "COPY (SELECT a FROM t) TO '/tmp/rustrino_guard_never_written.csv' STORED AS CSV",
            "COPY t TO '/tmp/rustrino_guard_never_written.csv' STORED AS CSV",
            "EXPLAIN ANALYZE COPY (SELECT a FROM t) TO '/tmp/rustrino_guard_never_written.csv' STORED AS CSV",
        ];
        let statements = [
            "SET datafusion.execution.batch_size = 7",
            "SET datafusion.runtime.memory_limit = '1K'",
            "SET timezone = 'Asia/Tokyo'",
            "RESET datafusion.execution.batch_size",
            "PREPARE p AS SELECT 1",
            // `BEGIN` itself never planned on HTTP (planner accepts only the
            // `START TRANSACTION` spelling); both are `Statement` plans.
            "START TRANSACTION",
            "COMMIT",
        ];

        for sql in read_only {
            let p = plan(&ctx, sql).await;
            assert_eq!(ro().verify_plan(&p), Ok(()), "{sql}");
            assert_eq!(dml().verify_plan(&p), Ok(()), "{sql}");
            assert_eq!(all().verify_plan(&p), Ok(()), "{sql}");
        }
        for sql in ddl.iter().chain(copy.iter()).chain(statements.iter()) {
            let p = plan(&ctx, sql).await;
            let err = ro().verify_plan(&p).expect_err(sql);
            assert!(err.contains(ENV_ALLOW_WRITE_SQL), "{sql}: {err}");
            let err = dml().verify_plan(&p).expect_err(sql);
            assert!(err.contains(ENV_ALLOW_WRITE_SQL), "{sql}: {err}");
            assert_eq!(all().verify_plan(&p), Ok(()), "{sql}");
        }
        for sql in dml_sqls {
            let p = plan(&ctx, sql).await;
            let err = ro().verify_plan(&p).expect_err(sql);
            assert!(err.contains("DML"), "{sql}: {err}");
            assert_eq!(dml().verify_plan(&p), Ok(()), "{sql}");
            assert_eq!(all().verify_plan(&p), Ok(()), "{sql}");
        }
        for sql in copy {
            let err = dml().verify_plan(&plan(&ctx, sql).await).expect_err(sql);
            assert!(err.contains("COPY"), "{sql}: {err}");
        }
        assert!(!std::path::Path::new("/tmp/rustrino_guard_never_written.csv").exists());
    }

    #[tokio::test]
    async fn guarded_sql_rejects_before_execution_and_runs_queries() {
        let ctx = ctx_with_table().await;
        let guard = ro();
        match guard
            .sql(&ctx, "CREATE VIEW guard_unit_v AS SELECT a FROM t")
            .await
        {
            Err(GuardedSqlError::Rejected(msg)) => assert!(msg.contains("CreateView"), "{msg}"),
            other => panic!("expected rejection, got {other:?}"),
        }
        assert!(
            ctx.table("guard_unit_v").await.is_err(),
            "view must not have been created"
        );
        let df = guard
            .sql(&ctx, "SELECT count(*) AS c FROM t")
            .await
            .expect("query");
        let batches = df.collect().await.expect("collect");
        assert_eq!(batches[0].num_rows(), 1);
        // parse errors stay DataFusion errors (HTTP maps them to 400 as before)
        assert!(matches!(
            guard.sql(&ctx, "NOT SQL").await,
            Err(GuardedSqlError::DataFusion(_))
        ));
        // opt-out: identical to SessionContext::sql
        all()
            .sql(&ctx, "CREATE VIEW guard_unit_v AS SELECT a FROM t")
            .await
            .expect("allowed DDL");
        assert!(ctx.table("guard_unit_v").await.is_ok());
    }

    /// Classifies the real dashboard corpus. Grafana placeholders are rendered
    /// to harmless literals first (quoted → `x`, bare → `1`, `:raw` → a
    /// scalar/derived subquery, `$__timeFilter(...)` → a function call), then
    /// each entry is parsed both ways (sqlparser-Postgres = pgwire side,
    /// DFParser = HTTP side) and must classify as `Allow`.
    ///
    /// `RUSTRINO_CORPUS_JSON=<path> cargo test -p rustrino-server --bins -- --ignored corpus`
    #[test]
    #[ignore]
    fn corpus_all_queries_pass_the_guard() {
        let path = std::env::var("RUSTRINO_CORPUS_JSON").expect("RUSTRINO_CORPUS_JSON");
        let raw = std::fs::read_to_string(&path).expect("read corpus");
        let entries: Vec<String> = serde_json::from_str(&raw).expect("corpus JSON list");
        let guard = ro();
        let (mut keyword_ok, mut rendered, mut pg_parsed, mut df_parsed, mut denied) =
            (0, 0, 0, 0, 0);
        let mut failures: Vec<String> = Vec::new();
        for sql in &entries {
            let normalized = crate::sql_normalize::normalize_grafana_sql(sql);
            let text = render_grafana_placeholders(normalized.as_ref());
            if text != normalized.as_ref() {
                rendered += 1;
            }
            let first = leading_keyword(&text);
            if first == "SELECT" || first == "WITH" {
                keyword_ok += 1;
            }
            match Parser::new(&PostgreSqlDialect {})
                .try_with_sql(&text)
                .and_then(|mut p| p.parse_statements())
            {
                Ok(stmts) => {
                    pg_parsed += 1;
                    for s in &stmts {
                        if let Verdict::Deny(msg) = guard.classify(s) {
                            denied += 1;
                            failures.push(format!(
                                "pgwire DENY: {msg}\n  {}",
                                &text[..text.len().min(200)]
                            ));
                        }
                    }
                }
                Err(e) => {
                    if failures.len() < 10 {
                        failures.push(format!(
                            "pgwire parse error: {e}\n  {}",
                            &text[..text.len().min(200)]
                        ));
                    }
                }
            }
            match datafusion::sql::parser::DFParser::parse_sql(&text) {
                Ok(stmts) => {
                    df_parsed += 1;
                    for s in stmts {
                        match s {
                            datafusion::sql::parser::Statement::Statement(s) => {
                                if let Verdict::Deny(msg) = guard.classify(&s) {
                                    denied += 1;
                                    failures.push(format!("http DENY: {msg}"));
                                }
                            }
                            other => {
                                denied += 1;
                                failures
                                    .push(format!("http: non-query DataFusion statement {other}"));
                            }
                        }
                    }
                }
                Err(e) => {
                    if failures.len() < 10 {
                        failures.push(format!(
                            "http parse error: {e}\n  {}",
                            &text[..text.len().min(200)]
                        ));
                    }
                }
            }
        }
        eprintln!(
            "corpus: {} entries, {} start with SELECT/WITH, {} had placeholders rendered, \
             {} parsed by sqlparser-Postgres, {} parsed by DFParser, {} denied",
            entries.len(),
            keyword_ok,
            rendered,
            pg_parsed,
            df_parsed,
            denied
        );
        for f in &failures {
            eprintln!("--- {f}");
        }
        assert_eq!(denied, 0, "the guard must let every corpus query through");
        assert!(
            keyword_ok + 1 >= entries.len(),
            "only the one non-statement entry may not start with SELECT/WITH"
        );
        assert!(
            pg_parsed * 10 >= entries.len() * 9,
            "at least 90% of the rendered corpus must parse ({pg_parsed}/{})",
            entries.len()
        );
    }

    fn leading_keyword(sql: &str) -> String {
        let mut rest = sql.trim_start();
        loop {
            if let Some(r) = rest.strip_prefix("--") {
                rest = r
                    .split_once('\n')
                    .map(|(_, t)| t)
                    .unwrap_or("")
                    .trim_start();
            } else if let Some(r) = rest.strip_prefix("/*") {
                rest = r
                    .split_once("*/")
                    .map(|(_, t)| t)
                    .unwrap_or("")
                    .trim_start();
            } else if let Some(r) = rest.strip_prefix('(') {
                rest = r.trim_start();
            } else {
                break;
            }
        }
        rest.chars()
            .take_while(|c| c.is_ascii_alphabetic())
            .collect::<String>()
            .to_ascii_uppercase()
    }

    /// `prefix` ends inside a subquery parenthesis (`IN (`, `JOIN (`, `FROM (`,
    /// `((`) as opposed to a function call (`to_timestamp(`).
    fn subquery_context(prefix: &str) -> bool {
        let Some(before_paren) = prefix.trim_end().strip_suffix('(') else {
            return false;
        };
        let word: String = before_paren
            .trim_end()
            .chars()
            .rev()
            .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
            .collect::<String>()
            .chars()
            .rev()
            .collect();
        matches!(
            word.to_ascii_lowercase().as_str(),
            "" | "in"
                | "join"
                | "from"
                | "exists"
                | "and"
                | "or"
                | "where"
                | "on"
                | "select"
                | "union"
                | "all"
        )
    }

    /// Test-only renderer for Grafana template syntax left in the corpus.
    fn render_grafana_placeholders(sql: &str) -> String {
        let mut out = String::with_capacity(sql.len());
        let mut in_single = false;
        let mut in_double = false;
        let mut i = 0;
        let b = sql.as_bytes();
        while i < b.len() {
            let c = b[i];
            if c == b'\'' && !in_double {
                in_single = !in_single;
            } else if c == b'"' && !in_single {
                in_double = !in_double;
            }
            if c == b'$' && i + 1 < b.len() && b[i + 1] == b'{' {
                if let Some(end) = sql[i..].find('}') {
                    let inner = &sql[i + 2..i + end];
                    let fmt = inner.split_once(':').map(|(_, f)| f).unwrap_or("");
                    if in_single || in_double {
                        out.push('x');
                    } else if fmt == "date:seconds" {
                        out.push('1');
                    } else if subquery_context(&out) {
                        // `IN (${sites:csv})`, `JOIN (${view:raw})`, `FROM (${view:csv})`
                        out.push_str("SELECT 1 AS raw_placeholder");
                    } else if fmt == "raw" {
                        // `AND ${predicate:raw}`
                        out.push_str("(SELECT 1 AS raw_placeholder)");
                    } else {
                        out.push('1');
                    }
                    i += end + 1;
                    continue;
                }
            }
            if c == b'$' && sql[i..].starts_with("$__") && !in_single && !in_double {
                let name_len = sql[i + 1..]
                    .find(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_'))
                    .unwrap_or(sql.len() - i - 1);
                let name = &sql[i + 1..i + 1 + name_len];
                let followed_by_paren = sql[i + 1 + name_len..].trim_start().starts_with('(');
                out.push_str(if followed_by_paren { "coalesce" } else { "1" });
                i += 1 + name_len;
                let _ = name;
                continue;
            }
            out.push(c as char);
            i += 1;
        }
        out
    }

    #[test]
    fn placeholder_renderer_smoke() {
        assert_eq!(
            render_grafana_placeholders("WHERE a IN (${sites:csv}) AND b = '${x:regex}'"),
            "WHERE a IN (SELECT 1 AS raw_placeholder) AND b = 'x'"
        );
        assert_eq!(
            render_grafana_placeholders("LEFT JOIN (${v:raw}) s"),
            "LEFT JOIN (SELECT 1 AS raw_placeholder) s"
        );
        assert_eq!(
            render_grafana_placeholders("FROM (\n  ${view:csv}\n) h"),
            "FROM (\n  SELECT 1 AS raw_placeholder\n) h"
        );
        assert_eq!(
            render_grafana_placeholders("AND ${pred:raw} GROUP BY 1"),
            "AND (SELECT 1 AS raw_placeholder) GROUP BY 1"
        );
        assert_eq!(
            render_grafana_placeholders("to_timestamp(${__from:date:seconds})"),
            "to_timestamp(1)"
        );
        assert_eq!(
            render_grafana_placeholders("(sum(tx) * ${unit}) AS tx, LIMIT ${top}"),
            "(sum(tx) * 1) AS tx, LIMIT 1"
        );
        assert_eq!(
            render_grafana_placeholders("WHERE $__timeFilter(ts) AND t > $__from"),
            "WHERE coalesce(ts) AND t > 1"
        );
        assert_eq!(leading_keyword("-- c\n  (SELECT 1)"), "SELECT");
    }
}

// The library's `MockClient` lives in `datafusion_postgres::testing`, which is
// compiled only with `debug_assertions`; keep `cargo test --release` building.
#[cfg(all(test, debug_assertions))]
mod hook_tests {
    use super::*;
    use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
    use datafusion::sql::sqlparser::parser::Parser;
    use datafusion_postgres::pgwire::messages::PgWireBackendMessage;
    use datafusion_postgres::testing::MockClient;

    fn one(sql: &str) -> Statement {
        Parser::new(&PostgreSqlDialect {})
            .try_with_sql(sql)
            .expect("tokenize")
            .parse_statements()
            .expect("parse")
            .remove(0)
    }

    fn hook(mode: GuardMode) -> SqlGuardHook {
        SqlGuardHook::new(Arc::new(SqlGuard::new(mode)))
    }

    fn assert_42501<T>(result: Option<PgWireResult<T>>, what: &str) {
        match result {
            Some(Err(PgWireError::UserError(info))) => {
                assert_eq!(info.code, SQLSTATE_INSUFFICIENT_PRIVILEGE, "{what}");
                assert!(
                    info.message.contains(ENV_ALLOW_WRITE_SQL),
                    "{what}: {}",
                    info.message
                );
            }
            Some(Err(other)) => panic!("{what}: expected UserError 42501, got {other:?}"),
            Some(Ok(_)) => panic!("{what}: expected rejection, got a response"),
            None => panic!("{what}: expected rejection, got pass-through"),
        }
    }

    #[tokio::test]
    async fn simple_phase() {
        let ctx = SessionContext::new();
        let mut client = MockClient::new();
        let h = hook(GuardMode::ReadOnly);
        for sql in [
            "CREATE VIEW v AS SELECT 1",
            "COPY (SELECT 1) TO '/tmp/x'",
            "SET datafusion.execution.batch_size = 7",
            "SELECT 1 INTO t",
            "DROP VIEW v",
        ] {
            assert_42501(
                h.handle_simple_query(&one(sql), &ctx, &mut client).await,
                sql,
            );
        }
        assert!(h
            .handle_simple_query(&one("SELECT 1"), &ctx, &mut client)
            .await
            .is_none());
        assert!(h
            .handle_simple_query(&one("SET statement_timeout = 5"), &ctx, &mut client)
            .await
            .is_none());
        assert!(matches!(
            h.handle_simple_query(&one("SET client_encoding = 'UTF8'"), &ctx, &mut client)
                .await,
            Some(Ok(Response::Execution(_)))
        ));
        // SET timezone → session-local TIME ZONE through the library's hook:
        // client metadata + ParameterStatus, engine config untouched.
        client.sent_messages.clear();
        assert!(matches!(
            h.handle_simple_query(&one("SET timezone = 'Asia/Tokyo'"), &ctx, &mut client)
                .await,
            Some(Ok(Response::Execution(_)))
        ));
        assert_eq!(
            client.metadata().get("timezone").map(String::as_str),
            Some("Asia/Tokyo")
        );
        assert!(client.sent_messages().iter().any(
            |m| matches!(m, PgWireBackendMessage::ParameterStatus(ps) if ps.name == "TimeZone")
        ));
        assert_eq!(ctx.state().config().options().execution.time_zone, None);
    }

    #[tokio::test]
    async fn parse_phase() {
        let ctx = SessionContext::new();
        let client = MockClient::new();
        let h = hook(GuardMode::ReadOnly);
        for sql in [
            "CREATE VIEW v AS SELECT 1",
            "SET datafusion.runtime.memory_limit = '1K'",
            "SELECT 1 INTO t",
            "EXPLAIN ANALYZE COPY (SELECT 1) TO '/tmp/x'",
        ] {
            assert_42501(
                h.handle_extended_parse_query(&one(sql), &ctx, &client)
                    .await,
                sql,
            );
        }
        assert!(h
            .handle_extended_parse_query(&one("SELECT 1"), &ctx, &client)
            .await
            .is_none());
        assert!(matches!(
            h.handle_extended_parse_query(&one("SET client_encoding = 'UTF8'"), &ctx, &client)
                .await,
            Some(Ok(LogicalPlan::EmptyRelation(_)))
        ));
        assert!(matches!(
            h.handle_extended_parse_query(&one("SET timezone = 'UTC'"), &ctx, &client)
                .await,
            Some(Ok(LogicalPlan::EmptyRelation(_)))
        ));
    }

    /// Defence in depth: even if a statement slipped through Parse as a plain
    /// `SELECT`, the execute phase re-checks the *plan* with `SQLOptions`.
    #[tokio::test]
    async fn extended_execute_phase_rechecks_the_plan() {
        let ctx = SessionContext::new();
        let mut client = MockClient::new();
        let h = hook(GuardMode::ReadOnly);
        let ddl_plan = ctx
            .state()
            .create_logical_plan("CREATE VIEW v AS SELECT 1")
            .await
            .expect("plan");
        let params = ParamValues::List(vec![]);
        assert_42501(
            h.handle_extended_query(&one("SELECT 1"), &ddl_plan, &params, &ctx, &mut client)
                .await,
            "ddl plan under a SELECT statement",
        );
        assert_42501(
            h.handle_extended_query(
                &one("CREATE VIEW v AS SELECT 1"),
                &ddl_plan,
                &params,
                &ctx,
                &mut client,
            )
            .await,
            "ddl statement",
        );
        let select_plan = ctx
            .state()
            .create_logical_plan("SELECT 1")
            .await
            .expect("plan");
        assert!(h
            .handle_extended_query(&one("SELECT 1"), &select_plan, &params, &ctx, &mut client)
            .await
            .is_none());
        assert!(matches!(
            h.handle_extended_query(
                &one("SET client_encoding = 'UTF8'"),
                &set_noop_plan(),
                &params,
                &ctx,
                &mut client
            )
            .await,
            Some(Ok(Response::Execution(_)))
        ));
        assert!(ctx.table("v").await.is_err(), "nothing executed");
    }

    #[tokio::test]
    async fn allow_write_sql_mode_passes_everything_through() {
        let ctx = SessionContext::new();
        let mut client = MockClient::new();
        let h = hook(GuardMode::AllowWriteSql);
        let stmt = one("CREATE VIEW v AS SELECT 1");
        let ddl_plan = ctx
            .state()
            .create_logical_plan("CREATE VIEW v AS SELECT 1")
            .await
            .expect("plan");
        assert!(h
            .handle_simple_query(&stmt, &ctx, &mut client)
            .await
            .is_none());
        assert!(h
            .handle_extended_parse_query(&stmt, &ctx, &client)
            .await
            .is_none());
        assert!(h
            .handle_extended_query(
                &stmt,
                &ddl_plan,
                &ParamValues::List(vec![]),
                &ctx,
                &mut client
            )
            .await
            .is_none());
        // engine SET is also passed through to the library (old behaviour)
        assert!(h
            .handle_simple_query(
                &one("SET datafusion.execution.batch_size = 7"),
                &ctx,
                &mut client
            )
            .await
            .is_none());
    }
}
