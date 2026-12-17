//! # SQL DataFusion TableProvider
//!
//! This module implements a SQL TableProvider for DataFusion.
//!
//! This is used as a fallback if the `datafusion-federation` optimizer is not enabled.

use crate::sql::db_connection_pool::{
    self,
    dbconnection::{get_schema, query_arrow},
    DbConnectionPool,
};
use async_trait::async_trait;
use datafusion::{
    catalog::Session,
    physical_plan::execution_plan::{Boundedness, EmissionType},
    sql::unparser::dialect::{DefaultDialect, Dialect},
};
use futures::TryStreamExt;
use snafu::prelude::*;
use std::{any::Any, fmt, sync::Arc};
use std::{
    fmt::{Display, Formatter},
    sync::LazyLock,
};

use datafusion::{
    arrow::datatypes::{DataType, Field, Schema, SchemaRef},
    config::ConfigOptions,
    datasource::TableProvider,
    error::{DataFusionError, Result as DataFusionResult},
    execution::TaskContext,
    logical_expr::{
        logical_plan::builder::LogicalTableSource, Expr, LogicalPlan, LogicalPlanBuilder,
        TableProviderFilterPushDown, TableType,
    },
    physical_expr::{EquivalenceProperties, PhysicalSortExpr},
    physical_plan::{
        filter_pushdown::{
            ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation, PushedDown,
        },
        sort_pushdown::SortOrderPushdownResult,
        stream::RecordBatchStreamAdapter,
        DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
        SendableRecordBatchStream,
    },
    sql::{unparser::Unparser, TableReference},
};

mod expr;
#[cfg(feature = "federation")]
pub mod federation;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Unable to get a DB connection from the pool: {source}"))]
    UnableToGetConnectionFromPool { source: db_connection_pool::Error },

    #[snafu(display("Unable to get schema: {source}"))]
    UnableToGetSchema {
        source: db_connection_pool::dbconnection::Error,
    },

    #[snafu(display("Unable to generate SQL: {source}"))]
    UnableToGenerateSQL { source: DataFusionError },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Clone)]
pub struct SqlTable<T: 'static, P: 'static> {
    name: String,
    pool: Arc<dyn DbConnectionPool<T, P> + Send + Sync>,
    schema: SchemaRef,
    pub table_reference: TableReference,
    dialect: Option<Arc<dyn Dialect + Send + Sync>>,
}

impl<T, P> fmt::Debug for SqlTable<T, P> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("SqlTable")
            .field("name", &self.name)
            .field("schema", &self.schema)
            .field("table_reference", &self.table_reference)
            .finish()
    }
}

impl<T, P> SqlTable<T, P> {
    pub async fn new(
        name: &str,
        pool: &Arc<dyn DbConnectionPool<T, P> + Send + Sync>,
        table_reference: impl Into<TableReference>,
    ) -> Result<Self> {
        let table_reference = table_reference.into();
        let conn = pool
            .connect()
            .await
            .context(UnableToGetConnectionFromPoolSnafu)?;

        let schema = get_schema(conn, &table_reference)
            .await
            .context(UnableToGetSchemaSnafu)?;

        Ok(Self::new_with_schema(name, pool, schema, table_reference))
    }

    pub fn new_with_schema(
        name: &str,
        pool: &Arc<dyn DbConnectionPool<T, P> + Send + Sync>,
        schema: impl Into<SchemaRef>,
        table_reference: impl Into<TableReference>,
    ) -> Self {
        Self {
            name: name.to_owned(),
            pool: Arc::clone(pool),
            schema: schema.into(),
            table_reference: table_reference.into(),
            dialect: None,
        }
    }

    pub fn scan_to_sql(
        &self,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<String> {
        let logical_plan = self.create_logical_plan(projection, filters, limit)?;
        let sql = Unparser::new(self.dialect())
            .plan_to_sql(&logical_plan)?
            .to_string();

        Ok(sql)
    }

    fn create_logical_plan(
        &self,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<LogicalPlan> {
        let table_source = LogicalTableSource::new(self.schema());
        LogicalPlanBuilder::scan_with_filters(
            self.table_reference.clone(),
            Arc::new(table_source),
            projection.cloned(),
            filters.to_vec(),
        )?
        .limit(0, limit)?
        .build()
    }

    fn create_physical_plan(
        &self,
        projection: Option<&Vec<usize>>,
        sql: String,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(SqlExec::new(
            projection,
            &self.schema(),
            Arc::clone(&self.pool),
            sql,
            self.dialect_arc(),
        )?))
    }

    #[must_use]
    pub fn with_dialect(self, dialect: Arc<dyn Dialect + Send + Sync>) -> Self {
        Self {
            dialect: Some(dialect),
            ..self
        }
    }

    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    #[must_use]
    pub fn clone_pool(&self) -> Arc<dyn DbConnectionPool<T, P> + Send + Sync> {
        Arc::clone(&self.pool)
    }

    fn dialect(&self) -> &(dyn Dialect + Send + Sync) {
        match &self.dialect {
            Some(dialect) => dialect.as_ref(),
            None => &DefaultDialect {},
        }
    }

    /// Returns a cloneable Arc of the dialect for passing to SqlExec.
    pub fn dialect_arc(&self) -> Arc<dyn Dialect + Send + Sync> {
        match &self.dialect {
            Some(dialect) => Arc::clone(dialect),
            None => Arc::new(DefaultDialect {}),
        }
    }
}

#[async_trait]
impl<T, P> TableProvider for SqlTable<T, P> {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
        let filter_push_down = default_filter_pushdown(filters, self.dialect());
        Ok(filter_push_down)
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let sql = self.scan_to_sql(projection, filters, limit)?;
        return self.create_physical_plan(projection, sql);
    }
}

pub fn default_filter_pushdown(
    filters: &[&Expr],
    dialect: &dyn Dialect,
) -> Vec<TableProviderFilterPushDown> {
    filters
        .iter()
        .map(|f| match Unparser::new(dialect).expr_to_sql(f) {
            // The DataFusion unparser currently does not correctly handle unparsing subquery expressions on TableScan filters.
            Ok(_) => match expr::expr_contains_subquery(f) {
                Ok(true) => TableProviderFilterPushDown::Unsupported,
                // Rustrino patch: also refuse to push down predicates that
                // reference regex functions — the Unparser emits the regex
                // pattern verbatim, then PG's parser chokes on the `[` in
                // character classes (SQLSTATE 42601). See expr::
                // expr_contains_regex_function for full rationale.
                Ok(false) => match expr::expr_contains_regex_function(f) {
                    Ok(true) => TableProviderFilterPushDown::Unsupported,
                    Ok(false) => TableProviderFilterPushDown::Exact,
                    Err(_) => TableProviderFilterPushDown::Unsupported,
                },
                Err(_) => TableProviderFilterPushDown::Unsupported,
            },
            Err(_) => TableProviderFilterPushDown::Unsupported,
        })
        .collect()
}

impl<T, P> Display for SqlTable<T, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SqlTable {}", self.name)
    }
}

static ONE_COLUMN_SCHEMA: LazyLock<SchemaRef> =
    LazyLock::new(|| Arc::new(Schema::new(vec![Field::new("1", DataType::Int64, true)])));

pub fn project_schema_safe(
    schema: &SchemaRef,
    projection: Option<&Vec<usize>>,
) -> DataFusionResult<SchemaRef> {
    let schema = match projection {
        Some(columns) => {
            if columns.is_empty() {
                // If the projection is Some([]) then it gets unparsed as `SELECT 1`, so return a schema with a single Int64 column.
                //
                // See: <https://github.com/apache/datafusion/blob/83ce79c39412a4f150167d00e40ea05948c4870f/datafusion/sql/src/unparser/plan.rs#L998>
                Arc::clone(&ONE_COLUMN_SCHEMA)
            } else {
                Arc::new(schema.project(columns)?)
            }
        }
        None => Arc::clone(schema),
    };
    Ok(schema)
}

pub struct SqlExec<T, P> {
    projected_schema: SchemaRef,
    pool: Arc<dyn DbConnectionPool<T, P> + Send + Sync>,
    sql: String,
    properties: Arc<PlanProperties>,
    dialect: Arc<dyn Dialect + Send + Sync>,
}

impl<T, P> Clone for SqlExec<T, P> {
    fn clone(&self) -> Self {
        Self {
            projected_schema: Arc::clone(&self.projected_schema),
            pool: Arc::clone(&self.pool),
            sql: self.sql.clone(),
            properties: self.properties.clone(),
            dialect: Arc::clone(&self.dialect),
        }
    }
}

impl<T, P> SqlExec<T, P> {
    pub fn new(
        projection: Option<&Vec<usize>>,
        schema: &SchemaRef,
        pool: Arc<dyn DbConnectionPool<T, P> + Send + Sync>,
        sql: String,
        dialect: Arc<dyn Dialect + Send + Sync>,
    ) -> DataFusionResult<Self> {
        let projected_schema = project_schema_safe(schema, projection)?;

        Ok(Self {
            projected_schema: Arc::clone(&projected_schema),
            pool,
            sql,
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(projected_schema),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
            dialect,
        })
    }

    #[must_use]
    pub fn clone_pool(&self) -> Arc<dyn DbConnectionPool<T, P> + Send + Sync> {
        Arc::clone(&self.pool)
    }

    pub fn sql(&self) -> Result<String> {
        Ok(self.sql.clone())
    }

    fn dialect(&self) -> &(dyn Dialect + Send + Sync) {
        self.dialect.as_ref()
    }
}

impl<T, P> std::fmt::Debug for SqlExec<T, P> {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let sql = self.sql().unwrap_or_default();
        write!(f, "SqlExec sql={sql}")
    }
}

impl<T, P> DisplayAs for SqlExec<T, P> {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> std::fmt::Result {
        let sql = self.sql().unwrap_or_default();
        write!(f, "SqlExec sql={sql}")
    }
}

/// Convert a `PhysicalExpr` to a logical `Expr` for use with the Unparser.
/// Returns `None` if the expression cannot be safely converted.
fn physical_expr_to_logical_expr(
    expr: &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
) -> Option<Expr> {
    use datafusion::physical_expr::expressions::{
        BinaryExpr, CastExpr, Column, InListExpr, IsNotNullExpr, IsNullExpr, Literal, NegativeExpr,
        NotExpr,
    };

    if let Some(col) = expr.as_any().downcast_ref::<Column>() {
        return Some(Expr::Column(datafusion::common::Column::new_unqualified(
            col.name(),
        )));
    }

    if let Some(lit) = expr.as_any().downcast_ref::<Literal>() {
        return Some(Expr::Literal(lit.value().clone(), None));
    }

    if let Some(bin) = expr.as_any().downcast_ref::<BinaryExpr>() {
        let left = physical_expr_to_logical_expr(bin.left())?;
        let right = physical_expr_to_logical_expr(bin.right())?;
        return Some(Expr::BinaryExpr(datafusion::logical_expr::BinaryExpr::new(
            Box::new(left),
            *bin.op(),
            Box::new(right),
        )));
    }

    if let Some(not) = expr.as_any().downcast_ref::<NotExpr>() {
        let inner = physical_expr_to_logical_expr(not.arg())?;
        return Some(Expr::Not(Box::new(inner)));
    }

    if let Some(is_null) = expr.as_any().downcast_ref::<IsNullExpr>() {
        let inner = physical_expr_to_logical_expr(is_null.arg())?;
        return Some(Expr::IsNull(Box::new(inner)));
    }

    if let Some(is_not_null) = expr.as_any().downcast_ref::<IsNotNullExpr>() {
        let inner = physical_expr_to_logical_expr(is_not_null.arg())?;
        return Some(Expr::IsNotNull(Box::new(inner)));
    }

    if let Some(neg) = expr.as_any().downcast_ref::<NegativeExpr>() {
        let inner = physical_expr_to_logical_expr(neg.arg())?;
        return Some(Expr::Negative(Box::new(inner)));
    }

    if let Some(cast) = expr.as_any().downcast_ref::<CastExpr>() {
        let inner = physical_expr_to_logical_expr(cast.expr())?;
        return Some(Expr::Cast(datafusion::logical_expr::Cast::new(
            Box::new(inner),
            cast.cast_type().clone(),
        )));
    }

    if let Some(in_list) = expr.as_any().downcast_ref::<InListExpr>() {
        let value = physical_expr_to_logical_expr(in_list.expr())?;
        let list: Option<Vec<Expr>> = in_list
            .list()
            .iter()
            .map(physical_expr_to_logical_expr)
            .collect();
        let list = list?;
        return Some(Expr::InList(datafusion::logical_expr::expr::InList::new(
            Box::new(value),
            list,
            in_list.negated(),
        )));
    }

    // LIKE / ILIKE / NOT LIKE / NOT ILIKE — R10b predicate pushdown.
    // physical LikeExpr → logical Expr::Like so the Unparser can emit
    // correct SQL (e.g. `name LIKE 'ali%'`, `lower(col) LIKE '%x%'`).
    //
    // Feature-gated (`pushdown-ext`, on by default) for the JSS-paper ablation
    // (TBD-37 Karar 3, 2026-09-02): with the feature off, this arm and the
    // ScalarFunctionExpr arm below are compiled out, so a LikeExpr/
    // ScalarFunctionExpr never converts and falls through to `None` — the
    // predicate stays unconverted and DataFusion evaluates it in-process
    // after a full fetch, reproducing upstream (un-patched) behavior exactly.
    #[cfg(feature = "pushdown-ext")]
    if let Some(like_expr) =
        expr.as_any().downcast_ref::<datafusion::physical_expr::expressions::LikeExpr>()
    {
        let inner = physical_expr_to_logical_expr(like_expr.expr())?;
        let pattern = physical_expr_to_logical_expr(like_expr.pattern())?;
        return Some(Expr::Like(datafusion::logical_expr::Like::new(
            like_expr.negated(),
            Box::new(inner),
            Box::new(pattern),
            None,
            like_expr.case_insensitive(),
        )));
    }

    // Scalar function calls (e.g. `lower(col) = ?`) — R10b.
    // Recursively convert args; clone the ScalarUDF into a new Arc so
    // the logical tree owns it independently of the physical plan.
    // Feature-gated alongside the LikeExpr arm above — see that comment.
    #[cfg(feature = "pushdown-ext")]
    if let Some(sf) = expr
        .as_any()
        .downcast_ref::<datafusion::physical_expr::ScalarFunctionExpr>()
    {
        let args: Option<Vec<Expr>> = sf
            .args()
            .iter()
            .map(physical_expr_to_logical_expr)
            .collect();
        let args = args?;
        return Some(Expr::ScalarFunction(
            datafusion::logical_expr::expr::ScalarFunction::new_udf(
                Arc::new(sf.fun().clone()),
                args,
            ),
        ));
    }

    None
}

/// Convert a `PhysicalExpr` to a SQL string fragment for filter pushdown,
/// using the Unparser with the given dialect for correct identifier quoting
/// and operator support.
/// Returns `None` if the expression cannot be safely converted.
fn physical_expr_to_sql(
    expr: &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
    dialect: &dyn Dialect,
) -> Option<String> {
    let logical_expr = physical_expr_to_logical_expr(expr)?;
    let unparser = Unparser::new(dialect);
    unparser
        .expr_to_sql(&logical_expr)
        .ok()
        .map(|e| e.to_string())
}

// ── Clause keyword locator (Rustrino patch, RUSTRINO_PATCH.md Patch 9) ──────
//
// `insert_where_clause`, `SqlExec::fetch`, `with_fetch` and `try_pushdown_sort`
// splice text into the generated SQL. They used to find ` LIMIT ` etc. in
// `sql.to_uppercase()` and cut the ORIGINAL string at that offset. That broke
// two ways: `to_uppercase` changes byte lengths (`ı` -> `I`, `ß` -> `SS`, ...),
// so the cut could fall inside a multi-byte character (a panic, i.e. a process
// abort under `panic = "abort"`, e.g. `WHERE name = 'xı LIMIT y' ORDER BY id`);
// and a keyword inside a string literal or quoted identifier was taken for the
// clause, so `ORDER BY ...` got spliced INTO the literal (silently wrong filter).

/// A clause keyword found at the top level of a SQL string. `start` is the
/// ASCII whitespace byte before the keyword (where the old `" LIMIT "` match
/// began), `end` the byte just past the ASCII whitespace that follows it.
/// Both index the searched string and are always char boundaries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ClauseKeyword {
    start: usize,
    end: usize,
}

/// Every occurrence of `keyword` (ASCII words, e.g. `["ORDER", "BY"]`) that
/// is a clause of the statement itself: matched ASCII-case-insensitively on
/// the original bytes, with ASCII whitespace before, between the words and
/// after; outside single-quoted literals (`''` escape), double-quoted
/// identifiers (`""` escape), `--` and (nested) `/* */` comments; and at
/// parenthesis depth 0 (not in a sub-query or function call).
///
/// PostgreSQL `E'...'` and dollar-quoted strings are not recognised: the
/// DataFusion unparser that produces this SQL never emits them.
fn find_clause_keywords(sql: &str, keyword: &[&str]) -> Vec<ClauseKeyword> {
    let bytes = sql.as_bytes();
    let mut found = Vec::new();
    let mut depth: usize = 0;
    let mut i = 0;
    while let Some(&byte) = bytes.get(i) {
        match byte {
            b'\'' | b'"' => i = skip_quoted(bytes, i, byte),
            b'-' if bytes.get(i + 1) == Some(&b'-') => i = skip_line_comment(bytes, i),
            b'/' if bytes.get(i + 1) == Some(&b'*') => i = skip_block_comment(bytes, i),
            b'(' => {
                depth += 1;
                i += 1;
            }
            b')' => {
                depth = depth.saturating_sub(1);
                i += 1;
            }
            _ => {
                if depth == 0 && byte.is_ascii_whitespace() {
                    if let Some(end) = keyword_end(bytes, i + 1, keyword) {
                        found.push(ClauseKeyword { start: i, end });
                    }
                }
                i += 1;
            }
        }
    }
    found
}

/// If `keyword` starts at `pos` and is followed by an ASCII whitespace byte,
/// the offset just past that whitespace byte.
fn keyword_end(bytes: &[u8], mut pos: usize, keyword: &[&str]) -> Option<usize> {
    for (n, word) in keyword.iter().enumerate() {
        if n > 0 {
            let gap = pos;
            while bytes.get(pos).is_some_and(u8::is_ascii_whitespace) {
                pos += 1;
            }
            if pos == gap {
                return None;
            }
        }
        let word = word.as_bytes();
        let candidate = bytes.get(pos..pos.checked_add(word.len())?)?;
        if !candidate.eq_ignore_ascii_case(word) {
            return None;
        }
        pos += word.len();
    }
    bytes
        .get(pos)
        .filter(|b| b.is_ascii_whitespace())
        .map(|_| pos + 1)
}

/// Offset just past the next `quote` after the one at `open`; the end of
/// input if it is never closed. An escaped (doubled) quote needs no special
/// case here: it closes the quoted text and the caller immediately reopens
/// it, which leaves exactly the same bytes outside quotes.
fn skip_quoted(bytes: &[u8], open: usize, quote: u8) -> usize {
    bytes
        .get(open + 1..)
        .and_then(|rest| rest.iter().position(|&b| b == quote))
        .map_or(bytes.len(), |p| open + 1 + p + 1)
}

/// Offset of the newline that ends the `--` comment at `open` (the newline
/// itself is whitespace that may precede a keyword), or the end of input.
fn skip_line_comment(bytes: &[u8], open: usize) -> usize {
    bytes
        .get(open..)
        .and_then(|rest| rest.iter().position(|&b| b == b'\n'))
        .map_or(bytes.len(), |p| open + p)
}

/// Offset just past the `*/` that closes the (possibly nested) block
/// comment at `open`, or the end of input.
fn skip_block_comment(bytes: &[u8], open: usize) -> usize {
    let mut depth = 0_usize;
    let mut i = open;
    while i < bytes.len() {
        match (bytes.get(i), bytes.get(i + 1)) {
            (Some(b'/'), Some(b'*')) => {
                depth += 1;
                i += 2;
            }
            (Some(b'*'), Some(b'/')) => {
                depth = depth.saturating_sub(1);
                i += 2;
                if depth == 0 {
                    return i;
                }
            }
            _ => i += 1,
        }
    }
    bytes.len()
}

/// The first top-level `keyword` that starts at or after byte `from`.
fn first_clause_keyword(sql: &str, keyword: &[&str], from: usize) -> Option<ClauseKeyword> {
    find_clause_keywords(sql, keyword)
        .into_iter()
        .find(|k| k.start >= from)
}

/// The last top-level `keyword`.
fn last_clause_keyword(sql: &str, keyword: &[&str]) -> Option<ClauseKeyword> {
    find_clause_keywords(sql, keyword).pop()
}

/// Clauses that can follow `WHERE` in the SQL that `SqlTable` generates.
const CLAUSES_AFTER_WHERE: [&[&str]; 4] = [&["ORDER", "BY"], &["LIMIT"], &["GROUP", "BY"], &["HAVING"]];

/// Insert additional WHERE conditions into a SQL string.
/// Handles the case where a WHERE clause already exists (appends with AND)
/// and where it doesn't (inserts WHERE before ORDER BY / LIMIT / end).
/// `None` if there is no safe insertion point (then nothing is pushed down).
fn insert_where_clause(sql: &str, conditions: &str) -> Option<String> {
    // The first clause that ends the WHERE condition, at or after `from`.
    let next_clause = |from: usize| {
        CLAUSES_AFTER_WHERE
            .iter()
            .filter_map(|kw| first_clause_keyword(sql, kw, from))
            .map(|k| k.start)
            .min()
            .unwrap_or(sql.len())
    };

    if let Some(where_kw) = first_clause_keyword(sql, &["WHERE"], 0) {
        let (head, tail) = sql.split_at_checked(next_clause(where_kw.end))?;
        Some(format!("{head} AND ({conditions}){tail}"))
    } else {
        // No WHERE clause — insert before ORDER BY / LIMIT or at end
        let (head, tail) = sql.split_at_checked(next_clause(0))?;
        Some(format!("{head} WHERE {conditions}{tail}"))
    }
}

impl<T: 'static, P: 'static> ExecutionPlan for SqlExec<T, P> {
    fn name(&self) -> &'static str {
        "SqlExec"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.projected_schema)
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn supports_limit_pushdown(&self) -> bool {
        true
    }

    fn fetch(&self) -> Option<usize> {
        let limit = last_clause_keyword(&self.sql, &["LIMIT"])?;
        self.sql.get(limit.end..)?.trim().parse::<usize>().ok()
    }

    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
    ) -> DataFusionResult<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
        use datafusion::logical_expr::expr::Sort;
        use datafusion::physical_expr::expressions::Column;

        if order.is_empty() {
            return Ok(SortOrderPushdownResult::Unsupported);
        }

        let unparser = Unparser::new(self.dialect());

        // Build ORDER BY clause from physical sort expressions using the Unparser
        let mut order_by_parts = Vec::with_capacity(order.len());
        for sort_expr in order {
            let Some(col) = sort_expr.expr.as_any().downcast_ref::<Column>() else {
                return Ok(SortOrderPushdownResult::Unsupported);
            };
            let logical_sort = Sort::new(
                Expr::Column(datafusion::common::Column::new_unqualified(col.name())),
                !sort_expr.options.descending,
                sort_expr.options.nulls_first,
            );
            let order_by_expr = unparser.sort_to_sql(&logical_sort).map_err(|e| {
                DataFusionError::Internal(format!("Failed to unparse sort expression: {e}"))
            })?;
            order_by_parts.push(order_by_expr.to_string());
        }

        let order_by_clause = format!("ORDER BY {}", order_by_parts.join(", "));

        // Insert ORDER BY before LIMIT (if present) or at the end
        let sql = &self.sql;
        let new_sql = match last_clause_keyword(sql, &["LIMIT"]) {
            Some(limit) => {
                let Some((head, tail)) = sql.split_at_checked(limit.start) else {
                    return Ok(SortOrderPushdownResult::Unsupported);
                };
                format!("{head} {order_by_clause}{tail}")
            }
            None => format!("{sql} {order_by_clause}"),
        };

        let mut new_exec = Self {
            projected_schema: Arc::clone(&self.projected_schema),
            pool: Arc::clone(&self.pool),
            sql: new_sql,
            properties: self.properties.clone(),
            dialect: Arc::clone(&self.dialect),
        };

        // Update equivalence properties to reflect the output ordering
        let eq_properties = EquivalenceProperties::new_with_orderings(
            Arc::clone(&self.projected_schema),
            vec![order.to_vec()],
        );
        new_exec.properties =
            Arc::new(PlanProperties::clone(&new_exec.properties).with_eq_properties(eq_properties));

        // Return Inexact rather than Exact so DataFusion keeps the SortExec wrapper
        // above us. Exact would replace the SortExec with `inner`, which loses the
        // SortExec's embedded fetch (`ORDER BY ... LIMIT N` is represented as a
        // single SortExec with fetch=N in DF 52). Keeping the SortExec preserves the
        // fetch as a TopK applied to our already-sorted SQL output.
        // We can use Exact once we use DF version which includes PR https://github.com/apache/datafusion/pull/21182
        Ok(SortOrderPushdownResult::Inexact {
            inner: Arc::new(new_exec),
        })
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        let limit = limit?;

        let sql = &self.sql;

        // Replace existing LIMIT or append one
        let new_sql = match last_clause_keyword(sql, &["LIMIT"]) {
            Some(existing) => format!("{} LIMIT {limit}", sql.get(..existing.start)?),
            None => format!("{sql} LIMIT {limit}"),
        };

        Some(Arc::new(Self {
            projected_schema: Arc::clone(&self.projected_schema),
            pool: Arc::clone(&self.pool),
            sql: new_sql,
            properties: self.properties.clone(),
            dialect: Arc::clone(&self.dialect),
        }))
    }

    fn handle_child_pushdown_result(
        &self,
        _phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &ConfigOptions,
    ) -> DataFusionResult<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let mut accepted_filters = Vec::new();
        let mut filter_results = Vec::with_capacity(child_pushdown_result.parent_filters.len());
        let mut any_accepted = false;

        for parent_filter in &child_pushdown_result.parent_filters {
            match physical_expr_to_sql(&parent_filter.filter, self.dialect()) {
                Some(sql_fragment) => {
                    accepted_filters.push(sql_fragment);
                    filter_results.push(PushedDown::Yes);
                    any_accepted = true;
                }
                None => {
                    filter_results.push(PushedDown::No);
                }
            }
        }

        if !any_accepted {
            return Ok(FilterPushdownPropagation::with_parent_pushdown_result(
                filter_results,
            ));
        }

        let where_clause = accepted_filters.join(" AND ");

        // Insert WHERE conditions into the SQL; without a safe insertion
        // point nothing is pushed down (DataFusion keeps every filter).
        let Some(new_sql) = insert_where_clause(&self.sql, &where_clause) else {
            return Ok(FilterPushdownPropagation::with_parent_pushdown_result(
                vec![PushedDown::No; filter_results.len()],
            ));
        };

        let new_exec = Self {
            projected_schema: Arc::clone(&self.projected_schema),
            pool: Arc::clone(&self.pool),
            sql: new_sql,
            properties: self.properties.clone(),
            dialect: Arc::clone(&self.dialect),
        };

        Ok(
            FilterPushdownPropagation::with_parent_pushdown_result(filter_results)
                .with_updated_node(Arc::new(new_exec) as Arc<dyn ExecutionPlan>),
        )
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let sql = self.sql().map_err(to_execution_error)?;
        tracing::debug!("SqlExec sql: {sql}");

        let schema = self.schema();

        let fut = get_stream(Arc::clone(&self.pool), sql, Arc::clone(&schema));

        let stream = futures::stream::once(fut).try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

pub async fn get_stream<T: 'static, P: 'static>(
    pool: Arc<dyn DbConnectionPool<T, P> + Send + Sync>,
    sql: String,
    projected_schema: SchemaRef,
) -> DataFusionResult<SendableRecordBatchStream> {
    let conn = pool.connect().await.map_err(to_execution_error)?;

    query_arrow(conn, sql, Some(projected_schema))
        .await
        .map_err(to_execution_error)
}

#[allow(clippy::needless_pass_by_value)]
pub fn to_execution_error(
    e: impl Into<Box<dyn std::error::Error + Send + Sync>>,
) -> DataFusionError {
    DataFusionError::Execution(format!("{}", e.into()).to_string())
}

#[cfg(test)]
mod tests {
    use std::{error::Error, sync::Arc};

    use datafusion::execution::context::SessionContext;
    use datafusion::sql::TableReference;
    use tracing::{level_filters::LevelFilter, subscriber::DefaultGuard, Dispatch};

    use crate::sql::sql_provider_datafusion::SqlTable;

    fn setup_tracing() -> DefaultGuard {
        let subscriber: tracing_subscriber::FmtSubscriber = tracing_subscriber::fmt()
            .with_max_level(LevelFilter::DEBUG)
            .finish();

        let dispatch = Dispatch::new(subscriber);
        tracing::dispatcher::set_default(&dispatch)
    }

    mod sql_table_plan_to_sql_tests {
        use std::any::Any;

        use async_trait::async_trait;
        use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
        use datafusion::sql::unparser::dialect::{Dialect, SqliteDialect};
        use datafusion::{
            logical_expr::{col, lit},
            sql::TableReference,
        };

        use crate::sql::db_connection_pool::{
            dbconnection::DbConnection, DbConnectionPool, JoinPushDown,
        };

        use super::*;

        struct MockConn {}

        impl DbConnection<(), &'static dyn ToString> for MockConn {
            fn as_any(&self) -> &dyn Any {
                self
            }

            fn as_any_mut(&mut self) -> &mut dyn Any {
                self
            }
        }

        struct MockDBPool {}

        #[async_trait]
        impl DbConnectionPool<(), &'static dyn ToString> for MockDBPool {
            async fn connect(
                &self,
            ) -> Result<
                Box<dyn DbConnection<(), &'static dyn ToString>>,
                Box<dyn Error + Send + Sync>,
            > {
                Ok(Box::new(MockConn {}))
            }

            fn join_push_down(&self) -> JoinPushDown {
                JoinPushDown::Disallow
            }
        }

        fn new_sql_table(
            table_reference: &'static str,
            dialect: Option<Arc<dyn Dialect + Send + Sync>>,
        ) -> Result<SqlTable<(), &'static dyn ToString>, Box<dyn Error + Send + Sync>> {
            let fields = vec![
                Field::new("name", DataType::Utf8, false),
                Field::new("age", DataType::Int16, false),
                Field::new(
                    "createdDate",
                    DataType::Timestamp(TimeUnit::Millisecond, None),
                    false,
                ),
                Field::new("userId", DataType::LargeUtf8, false),
                Field::new("active", DataType::Boolean, false),
                Field::new("5e48", DataType::LargeUtf8, false),
            ];
            let schema = Arc::new(Schema::new(fields));
            let pool = Arc::new(MockDBPool {})
                as Arc<dyn DbConnectionPool<(), &'static dyn ToString> + Send + Sync>;
            let table_ref = TableReference::parse_str(table_reference);

            let sql_table = SqlTable::new_with_schema(table_reference, &pool, schema, table_ref);
            if let Some(dialect) = dialect {
                Ok(sql_table.with_dialect(dialect))
            } else {
                Ok(sql_table)
            }
        }

        #[tokio::test]
        async fn test_sql_to_string() -> Result<(), Box<dyn Error + Send + Sync>> {
            let sql_table = new_sql_table("users", Some(Arc::new(SqliteDialect {})))?;
            let result = sql_table.scan_to_sql(Some(&vec![0]), &[], None)?;
            assert_eq!(result, "SELECT `users`.`name` FROM `users`");
            Ok(())
        }

        #[tokio::test]
        async fn test_sql_to_string_with_filters_and_limit(
        ) -> Result<(), Box<dyn Error + Send + Sync>> {
            let filters = vec![col("age").gt_eq(lit(30)).and(col("name").eq(lit("x")))];
            let sql_table = new_sql_table("users", Some(Arc::new(SqliteDialect {})))?;
            let result = sql_table.scan_to_sql(Some(&vec![0, 1]), &filters, Some(3))?;
            assert_eq!(
                result,
                "SELECT `users`.`name`, `users`.`age` FROM `users` WHERE ((`users`.`age` >= 30) AND (`users`.`name` = 'x')) LIMIT 3"
            );
            Ok(())
        }
    }

    mod sort_pushdown_tests {
        use crate::sql::sql_provider_datafusion::SqlExec;
        use arrow::compute::SortOptions;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::physical_expr::expressions::Column;
        use datafusion::physical_expr::PhysicalSortExpr;
        use datafusion::physical_plan::sort_pushdown::SortOrderPushdownResult;
        use datafusion::physical_plan::ExecutionPlan;
        use datafusion::sql::unparser::dialect::DefaultDialect;
        use std::sync::Arc;

        use crate::sql::db_connection_pool::{
            dbconnection::DbConnection, DbConnectionPool, JoinPushDown,
        };

        struct MockConn {}

        impl DbConnection<(), &'static dyn ToString> for MockConn {
            fn as_any(&self) -> &dyn std::any::Any {
                self
            }

            fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
                self
            }
        }

        struct MockDBPool {}

        #[async_trait::async_trait]
        impl DbConnectionPool<(), &'static dyn ToString> for MockDBPool {
            async fn connect(
                &self,
            ) -> Result<
                Box<dyn DbConnection<(), &'static dyn ToString>>,
                Box<dyn std::error::Error + Send + Sync>,
            > {
                Ok(Box::new(MockConn {}))
            }

            fn join_push_down(&self) -> JoinPushDown {
                JoinPushDown::Disallow
            }
        }

        fn make_exec(sql: &str) -> SqlExec<(), &'static dyn ToString> {
            let schema = Arc::new(Schema::new(vec![
                Field::new("name", DataType::Utf8, false),
                Field::new("age", DataType::Int16, false),
            ]));
            let pool = Arc::new(MockDBPool {})
                as Arc<dyn DbConnectionPool<(), &'static dyn ToString> + Send + Sync>;
            SqlExec::new(
                None,
                &schema,
                pool,
                sql.to_string(),
                Arc::new(DefaultDialect {}),
            )
            .unwrap()
        }

        #[test]
        fn test_sort_pushdown_single_column_asc() {
            let exec = make_exec("SELECT \"name\", \"age\" FROM \"users\"");
            let order = vec![PhysicalSortExpr {
                expr: Arc::new(Column::new("name", 0)),
                options: SortOptions {
                    descending: false,
                    nulls_first: true,
                },
            }];

            match exec.try_pushdown_sort(&order).unwrap() {
                SortOrderPushdownResult::Inexact { inner } => {
                    let sql_exec = inner
                        .as_any()
                        .downcast_ref::<SqlExec<(), &'static dyn ToString>>()
                        .unwrap();
                    assert_eq!(
                        sql_exec.sql().unwrap(),
                        "SELECT \"name\", \"age\" FROM \"users\" ORDER BY \"name\" ASC NULLS FIRST"
                    );
                }
                other => panic!("Expected Inexact, got {:?}", sort_result_name(&other)),
            }
        }

        #[test]
        fn test_sort_pushdown_desc_nulls_last() {
            let exec = make_exec("SELECT \"name\", \"age\" FROM \"users\"");
            let order = vec![PhysicalSortExpr {
                expr: Arc::new(Column::new("age", 1)),
                options: SortOptions {
                    descending: true,
                    nulls_first: false,
                },
            }];

            match exec.try_pushdown_sort(&order).unwrap() {
                SortOrderPushdownResult::Inexact { inner } => {
                    let sql_exec = inner
                        .as_any()
                        .downcast_ref::<SqlExec<(), &'static dyn ToString>>()
                        .unwrap();
                    assert_eq!(
                        sql_exec.sql().unwrap(),
                        "SELECT \"name\", \"age\" FROM \"users\" ORDER BY age DESC NULLS LAST"
                    );
                }
                other => panic!("Expected Inexact, got {:?}", sort_result_name(&other)),
            }
        }

        #[test]
        fn test_sort_pushdown_multiple_columns() {
            let exec = make_exec("SELECT \"name\", \"age\" FROM \"users\"");
            let order = vec![
                PhysicalSortExpr {
                    expr: Arc::new(Column::new("age", 1)),
                    options: SortOptions {
                        descending: true,
                        nulls_first: true,
                    },
                },
                PhysicalSortExpr {
                    expr: Arc::new(Column::new("name", 0)),
                    options: SortOptions {
                        descending: false,
                        nulls_first: false,
                    },
                },
            ];

            match exec.try_pushdown_sort(&order).unwrap() {
                SortOrderPushdownResult::Inexact { inner } => {
                    let sql_exec = inner
                        .as_any()
                        .downcast_ref::<SqlExec<(), &'static dyn ToString>>()
                        .unwrap();
                    assert_eq!(
                        sql_exec.sql().unwrap(),
                        "SELECT \"name\", \"age\" FROM \"users\" ORDER BY age DESC NULLS FIRST, \"name\" ASC NULLS LAST"
                    );
                }
                other => panic!("Expected Inexact, got {:?}", sort_result_name(&other)),
            }
        }

        #[test]
        fn test_sort_pushdown_with_limit() {
            let exec =
                make_exec("SELECT \"name\", \"age\" FROM \"users\" WHERE \"age\" > 30 LIMIT 10");
            let order = vec![PhysicalSortExpr {
                expr: Arc::new(Column::new("name", 0)),
                options: SortOptions {
                    descending: false,
                    nulls_first: true,
                },
            }];

            match exec.try_pushdown_sort(&order).unwrap() {
                SortOrderPushdownResult::Inexact { inner } => {
                    let sql_exec = inner
                        .as_any()
                        .downcast_ref::<SqlExec<(), &'static dyn ToString>>()
                        .unwrap();
                    assert_eq!(
                        sql_exec.sql().unwrap(),
                        "SELECT \"name\", \"age\" FROM \"users\" WHERE \"age\" > 30 ORDER BY \"name\" ASC NULLS FIRST LIMIT 10"
                    );
                }
                other => panic!("Expected Inexact, got {:?}", sort_result_name(&other)),
            }
        }

        #[test]
        fn test_sort_pushdown_empty_order_returns_unsupported() {
            let exec = make_exec("SELECT \"name\" FROM \"users\"");
            match exec.try_pushdown_sort(&[]).unwrap() {
                SortOrderPushdownResult::Unsupported => {}
                other => panic!("Expected Unsupported, got {:?}", sort_result_name(&other)),
            }
        }

        #[test]
        fn test_sort_pushdown_updates_output_ordering() {
            let exec = make_exec("SELECT \"name\", \"age\" FROM \"users\"");
            let order = vec![PhysicalSortExpr {
                expr: Arc::new(Column::new("name", 0)),
                options: SortOptions {
                    descending: false,
                    nulls_first: true,
                },
            }];

            match exec.try_pushdown_sort(&order).unwrap() {
                SortOrderPushdownResult::Inexact { inner } => {
                    let orderings = inner.properties().output_ordering();
                    assert!(orderings.is_some(), "Output ordering should be set");
                    let output_order = orderings.unwrap();
                    assert_eq!(output_order.len(), 1);
                }
                other => panic!("Expected Inexact, got {:?}", sort_result_name(&other)),
            }
        }

        fn sort_result_name(
            result: &SortOrderPushdownResult<Arc<dyn ExecutionPlan>>,
        ) -> &'static str {
            match result {
                SortOrderPushdownResult::Exact { .. } => "Exact",
                SortOrderPushdownResult::Inexact { .. } => "Inexact",
                SortOrderPushdownResult::Unsupported => "Unsupported",
            }
        }
    }

    mod with_fetch_tests {
        use crate::sql::sql_provider_datafusion::SqlExec;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::physical_plan::ExecutionPlan;
        use datafusion::sql::unparser::dialect::DefaultDialect;
        use std::sync::Arc;

        use crate::sql::db_connection_pool::{
            dbconnection::DbConnection, DbConnectionPool, JoinPushDown,
        };

        struct MockConn {}

        impl DbConnection<(), &'static dyn ToString> for MockConn {
            fn as_any(&self) -> &dyn std::any::Any {
                self
            }

            fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
                self
            }
        }

        struct MockDBPool {}

        #[async_trait::async_trait]
        impl DbConnectionPool<(), &'static dyn ToString> for MockDBPool {
            async fn connect(
                &self,
            ) -> Result<
                Box<dyn DbConnection<(), &'static dyn ToString>>,
                Box<dyn std::error::Error + Send + Sync>,
            > {
                Ok(Box::new(MockConn {}))
            }

            fn join_push_down(&self) -> JoinPushDown {
                JoinPushDown::Disallow
            }
        }

        fn make_exec(sql: &str) -> SqlExec<(), &'static dyn ToString> {
            let schema = Arc::new(Schema::new(vec![
                Field::new("name", DataType::Utf8, false),
                Field::new("age", DataType::Int16, false),
            ]));
            let pool = Arc::new(MockDBPool {})
                as Arc<dyn DbConnectionPool<(), &'static dyn ToString> + Send + Sync>;
            SqlExec::new(
                None,
                &schema,
                pool,
                sql.to_string(),
                Arc::new(DefaultDialect {}),
            )
            .unwrap()
        }

        #[test]
        fn test_with_fetch_appends_limit() {
            let exec = make_exec("SELECT \"name\", \"age\" FROM \"users\"");
            let result = exec.with_fetch(Some(10)).unwrap();
            let sql_exec = result
                .as_any()
                .downcast_ref::<SqlExec<(), &'static dyn ToString>>()
                .unwrap();
            assert_eq!(
                sql_exec.sql().unwrap(),
                "SELECT \"name\", \"age\" FROM \"users\" LIMIT 10"
            );
        }

        #[test]
        fn test_with_fetch_replaces_existing_limit() {
            let exec = make_exec("SELECT \"name\", \"age\" FROM \"users\" LIMIT 100");
            let result = exec.with_fetch(Some(5)).unwrap();
            let sql_exec = result
                .as_any()
                .downcast_ref::<SqlExec<(), &'static dyn ToString>>()
                .unwrap();
            assert_eq!(
                sql_exec.sql().unwrap(),
                "SELECT \"name\", \"age\" FROM \"users\" LIMIT 5"
            );
        }

        #[test]
        fn test_with_fetch_none_returns_none() {
            let exec = make_exec("SELECT \"name\" FROM \"users\"");
            assert!(exec.with_fetch(None).is_none());
        }

        #[test]
        fn test_with_fetch_preserves_order_by() {
            let exec = make_exec(
                "SELECT \"name\", \"age\" FROM \"users\" ORDER BY \"name\" ASC NULLS FIRST LIMIT 50",
            );
            let result = exec.with_fetch(Some(10)).unwrap();
            let sql_exec = result
                .as_any()
                .downcast_ref::<SqlExec<(), &'static dyn ToString>>()
                .unwrap();
            assert_eq!(
                sql_exec.sql().unwrap(),
                "SELECT \"name\", \"age\" FROM \"users\" ORDER BY \"name\" ASC NULLS FIRST LIMIT 10"
            );
        }
    }

    #[test]
    fn test_references() {
        let table_ref = TableReference::bare("test");
        assert_eq!(format!("{table_ref}"), "test");
    }

    // XXX move this to duckdb mod??
    #[cfg(feature = "duckdb")]
    mod duckdb_tests {
        use super::*;
        use crate::sql::db_connection_pool::dbconnection::duckdbconn::{
            DuckDBSyncParameter, DuckDbConnection,
        };
        use crate::sql::db_connection_pool::{duckdbpool::DuckDbConnectionPool, DbConnectionPool};
        use duckdb::DuckdbConnectionManager;

        #[tokio::test]
        async fn test_duckdb_table() -> Result<(), Box<dyn Error + Send + Sync>> {
            let t = setup_tracing();
            let ctx = SessionContext::new();
            let pool: Arc<
                dyn DbConnectionPool<
                        r2d2::PooledConnection<DuckdbConnectionManager>,
                        Box<dyn DuckDBSyncParameter>,
                    > + Send
                    + Sync,
            > = Arc::new(DuckDbConnectionPool::new_memory()?)
                as Arc<
                    dyn DbConnectionPool<
                            r2d2::PooledConnection<DuckdbConnectionManager>,
                            Box<dyn DuckDBSyncParameter>,
                        > + Send
                        + Sync,
                >;
            let conn = pool.connect().await?;
            let db_conn = conn
                .as_any()
                .downcast_ref::<DuckDbConnection>()
                .expect("Unable to downcast to DuckDbConnection");
            db_conn.conn.execute_batch(
                "CREATE TABLE test (a INTEGER, b VARCHAR); INSERT INTO test VALUES (3, 'bar');",
            )?;
            let duckdb_table = SqlTable::new("duckdb", &pool, "test").await?;
            ctx.register_table("test_datafusion", Arc::new(duckdb_table))?;
            let sql = "SELECT * FROM test_datafusion limit 1";
            let df = ctx.sql(sql).await?;
            df.show().await?;
            drop(t);
            Ok(())
        }

        #[tokio::test]
        async fn test_duckdb_table_filter() -> Result<(), Box<dyn Error + Send + Sync>> {
            let t = setup_tracing();
            let ctx = SessionContext::new();
            let pool: Arc<
                dyn DbConnectionPool<
                        r2d2::PooledConnection<DuckdbConnectionManager>,
                        Box<dyn DuckDBSyncParameter>,
                    > + Send
                    + Sync,
            > = Arc::new(DuckDbConnectionPool::new_memory()?)
                as Arc<
                    dyn DbConnectionPool<
                            r2d2::PooledConnection<DuckdbConnectionManager>,
                            Box<dyn DuckDBSyncParameter>,
                        > + Send
                        + Sync,
                >;
            let conn = pool.connect().await?;
            let db_conn = conn
                .as_any()
                .downcast_ref::<DuckDbConnection>()
                .expect("Unable to downcast to DuckDbConnection");
            db_conn.conn.execute_batch(
                "CREATE TABLE test (a INTEGER, b VARCHAR); INSERT INTO test VALUES (3, 'bar');",
            )?;
            let duckdb_table = SqlTable::new("duckdb", &pool, "test").await?;
            ctx.register_table("test_datafusion", Arc::new(duckdb_table))?;
            let sql = "SELECT * FROM test_datafusion where a > 1 and b = 'bar' limit 1";
            let df = ctx.sql(sql).await?;
            df.show().await?;
            drop(t);
            Ok(())
        }
    }

    mod fetch_tests {
        use crate::sql::sql_provider_datafusion::SqlExec;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::physical_plan::ExecutionPlan;
        use datafusion::sql::unparser::dialect::DefaultDialect;
        use std::sync::Arc;

        use crate::sql::db_connection_pool::{
            dbconnection::DbConnection, DbConnectionPool, JoinPushDown,
        };

        struct MockConn {}
        impl DbConnection<(), &'static dyn ToString> for MockConn {
            fn as_any(&self) -> &dyn std::any::Any {
                self
            }
            fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
                self
            }
        }
        struct MockDBPool {}
        #[async_trait::async_trait]
        impl DbConnectionPool<(), &'static dyn ToString> for MockDBPool {
            async fn connect(
                &self,
            ) -> Result<
                Box<dyn DbConnection<(), &'static dyn ToString>>,
                Box<dyn std::error::Error + Send + Sync>,
            > {
                Ok(Box::new(MockConn {}))
            }
            fn join_push_down(&self) -> JoinPushDown {
                JoinPushDown::Disallow
            }
        }

        fn make_exec(sql: &str) -> SqlExec<(), &'static dyn ToString> {
            let schema = Arc::new(Schema::new(vec![
                Field::new("a", DataType::Int32, false),
                Field::new("b", DataType::Utf8, false),
            ]));
            let pool = Arc::new(MockDBPool {})
                as Arc<dyn DbConnectionPool<(), &'static dyn ToString> + Send + Sync>;
            SqlExec::new(
                None,
                &schema,
                pool,
                sql.to_string(),
                Arc::new(DefaultDialect {}),
            )
            .unwrap()
        }

        #[test]
        fn test_fetch_returns_none_when_no_limit() {
            let exec = make_exec("SELECT * FROM t");
            assert_eq!(exec.fetch(), None);
        }

        #[test]
        fn test_fetch_returns_limit_value() {
            let exec = make_exec("SELECT * FROM t LIMIT 42");
            assert_eq!(exec.fetch(), Some(42));
        }

        #[test]
        fn test_fetch_with_order_by_and_limit() {
            let exec = make_exec("SELECT * FROM t ORDER BY a LIMIT 10");
            assert_eq!(exec.fetch(), Some(10));
        }

        #[test]
        fn test_supports_limit_pushdown() {
            let exec = make_exec("SELECT * FROM t");
            assert!(exec.supports_limit_pushdown());
        }
    }

    mod physical_expr_to_sql_tests {
        use super::super::*;
        use datafusion::logical_expr::Operator;
        use datafusion::physical_expr::expressions::{
            BinaryExpr, Column, IsNotNullExpr, IsNullExpr, Literal, NotExpr,
        };
        use datafusion::scalar::ScalarValue;
        use datafusion::sql::unparser::dialect::DefaultDialect;

        fn col(name: &str) -> Arc<dyn datafusion::physical_plan::PhysicalExpr> {
            Arc::new(Column::new(name, 0))
        }

        fn lit_i32(v: i32) -> Arc<dyn datafusion::physical_plan::PhysicalExpr> {
            Arc::new(Literal::new(ScalarValue::Int32(Some(v))))
        }

        fn lit_str(s: &str) -> Arc<dyn datafusion::physical_plan::PhysicalExpr> {
            Arc::new(Literal::new(ScalarValue::Utf8(Some(s.to_string()))))
        }

        fn default_dialect() -> &'static dyn Dialect {
            &DefaultDialect {}
        }

        #[test]
        fn test_column() {
            let result = physical_expr_to_sql(&col("name"), default_dialect());
            assert_eq!(result, Some("\"name\"".to_string()));
        }

        #[test]
        fn test_literal_int() {
            let result = physical_expr_to_sql(&lit_i32(42), default_dialect());
            assert_eq!(result, Some("42".to_string()));
        }

        #[test]
        fn test_literal_string() {
            let result = physical_expr_to_sql(&lit_str("hello"), default_dialect());
            assert_eq!(result, Some("'hello'".to_string()));
        }

        #[test]
        fn test_literal_string_with_quote() {
            let result = physical_expr_to_sql(&lit_str("it's"), default_dialect());
            assert_eq!(result, Some("'it''s'".to_string()));
        }

        #[test]
        fn test_literal_null() {
            let expr: Arc<dyn datafusion::physical_plan::PhysicalExpr> =
                Arc::new(Literal::new(ScalarValue::Null));
            let result = physical_expr_to_sql(&expr, default_dialect());
            assert_eq!(result, Some("NULL".to_string()));
        }

        #[test]
        fn test_binary_eq() {
            let expr: Arc<dyn datafusion::physical_plan::PhysicalExpr> =
                Arc::new(BinaryExpr::new(col("age"), Operator::Gt, lit_i32(30)));
            let result = physical_expr_to_sql(&expr, default_dialect());
            assert_eq!(result, Some("(age > 30)".to_string()));
        }

        #[test]
        fn test_and_expression() {
            let left: Arc<dyn datafusion::physical_plan::PhysicalExpr> =
                Arc::new(BinaryExpr::new(col("a"), Operator::Gt, lit_i32(1)));
            let right: Arc<dyn datafusion::physical_plan::PhysicalExpr> =
                Arc::new(BinaryExpr::new(col("b"), Operator::Eq, lit_str("x")));
            let expr: Arc<dyn datafusion::physical_plan::PhysicalExpr> =
                Arc::new(BinaryExpr::new(left, Operator::And, right));
            let result = physical_expr_to_sql(&expr, default_dialect());
            assert_eq!(result, Some("((a > 1) AND (b = 'x'))".to_string()));
        }

        #[test]
        fn test_is_null() {
            let expr: Arc<dyn datafusion::physical_plan::PhysicalExpr> =
                Arc::new(IsNullExpr::new(col("x")));
            let result = physical_expr_to_sql(&expr, default_dialect());
            assert_eq!(result, Some("x IS NULL".to_string()));
        }

        #[test]
        fn test_is_not_null() {
            let expr: Arc<dyn datafusion::physical_plan::PhysicalExpr> =
                Arc::new(IsNotNullExpr::new(col("x")));
            let result = physical_expr_to_sql(&expr, default_dialect());
            assert_eq!(result, Some("x IS NOT NULL".to_string()));
        }

        #[test]
        fn test_not() {
            let inner: Arc<dyn datafusion::physical_plan::PhysicalExpr> =
                Arc::new(BinaryExpr::new(col("active"), Operator::Eq, lit_i32(1)));
            let expr: Arc<dyn datafusion::physical_plan::PhysicalExpr> =
                Arc::new(NotExpr::new(inner));
            let result = physical_expr_to_sql(&expr, default_dialect());
            assert_eq!(result, Some("NOT (active = 1)".to_string()));
        }

        #[test]
        fn test_literal_bool() {
            let expr: Arc<dyn datafusion::physical_plan::PhysicalExpr> =
                Arc::new(Literal::new(ScalarValue::Boolean(Some(true))));
            let result = physical_expr_to_sql(&expr, default_dialect());
            assert_eq!(result, Some("true".to_string()));
        }
    }

    mod insert_where_clause_tests {
        use super::super::insert_where_clause;

        #[test]
        fn test_no_existing_where() {
            let sql = "SELECT * FROM t";
            let result = insert_where_clause(sql, "\"a\" > 1");
            assert_eq!(result.as_deref(), Some("SELECT * FROM t WHERE \"a\" > 1"));
        }

        #[test]
        fn test_existing_where() {
            let sql = "SELECT * FROM t WHERE \"b\" = 2";
            let result = insert_where_clause(sql, "\"a\" > 1");
            assert_eq!(
                result.as_deref(),
                Some("SELECT * FROM t WHERE \"b\" = 2 AND (\"a\" > 1)")
            );
        }

        #[test]
        fn test_no_where_with_order_by() {
            let sql = "SELECT * FROM t ORDER BY a";
            let result = insert_where_clause(sql, "\"x\" = 1");
            assert_eq!(
                result.as_deref(),
                Some("SELECT * FROM t WHERE \"x\" = 1 ORDER BY a")
            );
        }

        #[test]
        fn test_no_where_with_limit() {
            let sql = "SELECT * FROM t LIMIT 10";
            let result = insert_where_clause(sql, "\"x\" = 1");
            assert_eq!(
                result.as_deref(),
                Some("SELECT * FROM t WHERE \"x\" = 1 LIMIT 10")
            );
        }

        #[test]
        fn test_existing_where_with_order_by_and_limit() {
            let sql = "SELECT * FROM t WHERE \"a\" = 1 ORDER BY b LIMIT 5";
            let result = insert_where_clause(sql, "\"c\" > 3");
            assert_eq!(
                result.as_deref(),
                Some("SELECT * FROM t WHERE \"a\" = 1 AND (\"c\" > 3) ORDER BY b LIMIT 5")
            );
        }

        #[test]
        fn test_no_where_with_order_by_and_limit() {
            let sql = "SELECT * FROM t ORDER BY b LIMIT 5";
            let result = insert_where_clause(sql, "\"c\" > 3");
            assert_eq!(
                result.as_deref(),
                Some("SELECT * FROM t WHERE \"c\" > 3 ORDER BY b LIMIT 5")
            );
        }
    }

    /// Clause splicing on the SQL text (`insert_where_clause`, `SqlExec::fetch`,
    /// `with_fetch`, `try_pushdown_sort`): characterisation of the shapes
    /// that already worked, plus the two defects of the old text search —
    /// keywords inside quotes/comments/sub-queries treated as clauses (P11),
    /// and byte offsets taken from `to_uppercase()` applied to the original
    /// string (NEW-2: char-boundary panic under `panic = "abort"`).
    mod clause_locator_tests {
        use super::super::insert_where_clause;
        use crate::sql::db_connection_pool::{
            dbconnection::DbConnection, DbConnectionPool, JoinPushDown,
        };
        use crate::sql::sql_provider_datafusion::SqlExec;
        use arrow::compute::SortOptions;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::physical_expr::expressions::Column;
        use datafusion::physical_expr::PhysicalSortExpr;
        use datafusion::physical_plan::sort_pushdown::SortOrderPushdownResult;
        use datafusion::physical_plan::ExecutionPlan;
        use datafusion::sql::unparser::dialect::DefaultDialect;
        use std::sync::Arc;

        struct MockConn {}
        impl DbConnection<(), &'static dyn ToString> for MockConn {
            fn as_any(&self) -> &dyn std::any::Any {
                self
            }
            fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
                self
            }
        }
        struct MockDBPool {}
        #[async_trait::async_trait]
        impl DbConnectionPool<(), &'static dyn ToString> for MockDBPool {
            async fn connect(
                &self,
            ) -> Result<
                Box<dyn DbConnection<(), &'static dyn ToString>>,
                Box<dyn std::error::Error + Send + Sync>,
            > {
                Ok(Box::new(MockConn {}))
            }
            fn join_push_down(&self) -> JoinPushDown {
                JoinPushDown::Disallow
            }
        }

        fn make_exec(sql: &str) -> SqlExec<(), &'static dyn ToString> {
            let schema = Arc::new(Schema::new(vec![
                Field::new("name", DataType::Utf8, false),
                Field::new("age", DataType::Int16, false),
            ]));
            let pool = Arc::new(MockDBPool {})
                as Arc<dyn DbConnectionPool<(), &'static dyn ToString> + Send + Sync>;
            SqlExec::new(
                None,
                &schema,
                pool,
                sql.to_string(),
                Arc::new(DefaultDialect {}),
            )
            .expect("exec")
        }

        fn sql_of(plan: &Arc<dyn ExecutionPlan>) -> String {
            plan.as_any()
                .downcast_ref::<SqlExec<(), &'static dyn ToString>>()
                .expect("SqlExec")
                .sql()
                .expect("sql")
        }

        // ── adapters: the code under test ──────────────────────────────────
        // (BEFORE the fix `insert_where_clause` returned `String`; this
        // adapter was `Some(insert_where_clause(sql, conditions))`.)
        fn iwc(sql: &str, conditions: &str) -> Option<String> {
            insert_where_clause(sql, conditions)
        }

        /// `try_pushdown_sort` by `"name" ASC NULLS FIRST`.
        fn sorted(sql: &str) -> Option<String> {
            let order = vec![PhysicalSortExpr {
                expr: Arc::new(Column::new("name", 0)),
                options: SortOptions {
                    descending: false,
                    nulls_first: true,
                },
            }];
            match make_exec(sql).try_pushdown_sort(&order).expect("sort pushdown") {
                SortOrderPushdownResult::Inexact { inner }
                | SortOrderPushdownResult::Exact { inner } => Some(sql_of(&inner)),
                SortOrderPushdownResult::Unsupported => None,
            }
        }

        fn fetched(sql: &str, limit: usize) -> Option<String> {
            make_exec(sql).with_fetch(Some(limit)).map(|plan| sql_of(&plan))
        }

        fn fetch_of(sql: &str) -> Option<usize> {
            make_exec(sql).fetch()
        }

        thread_local! {
            static QUIET: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
        }

        /// `catch_unwind` that silences the panic message of THIS thread only.
        fn catch_quietly<R>(f: impl FnOnce() -> R + std::panic::UnwindSafe) -> Result<R, String> {
            static INSTALL: std::sync::Once = std::sync::Once::new();
            INSTALL.call_once(|| {
                let previous = std::panic::take_hook();
                std::panic::set_hook(Box::new(move |info| {
                    if !QUIET.with(std::cell::Cell::get) {
                        previous(info);
                    }
                }));
            });
            QUIET.with(|q| q.set(true));
            let outcome = std::panic::catch_unwind(f);
            QUIET.with(|q| q.set(false));
            outcome.map_err(|panic| {
                panic
                    .downcast_ref::<String>()
                    .cloned()
                    .or_else(|| panic.downcast_ref::<&str>().map(|s| (*s).to_string()))
                    .unwrap_or_else(|| "<non-string panic>".to_string())
            })
        }

        /// Independent PostgreSQL-lexer view of the single-quoted literals of
        /// `sql` (`''` escape), skipping `"identifiers"` (`""` escape), `--`
        /// line comments and nested `/* */` comments. `None` when a quote or
        /// block comment is left open (malformed input).
        fn literals(sql: &str) -> Option<Vec<String>> {
            let chars: Vec<char> = sql.chars().collect();
            let mut out = Vec::new();
            let mut k = 0;
            while k < chars.len() {
                match chars[k] {
                    '\'' | '"' => {
                        let quote = chars[k];
                        let mut text = String::new();
                        k += 1;
                        loop {
                            match chars.get(k) {
                                None => return None,
                                Some(&c) if c == quote => {
                                    if chars.get(k + 1) == Some(&quote) {
                                        text.push(quote);
                                        k += 2;
                                    } else {
                                        k += 1;
                                        break;
                                    }
                                }
                                Some(&c) => {
                                    text.push(c);
                                    k += 1;
                                }
                            }
                        }
                        if quote == '\'' {
                            out.push(text);
                        }
                    }
                    '-' if chars.get(k + 1) == Some(&'-') => {
                        while k < chars.len() && chars[k] != '\n' {
                            k += 1;
                        }
                    }
                    '/' if chars.get(k + 1) == Some(&'*') => {
                        let mut depth = 0_usize;
                        loop {
                            match (chars.get(k), chars.get(k + 1)) {
                                (Some('/'), Some('*')) => {
                                    depth += 1;
                                    k += 2;
                                }
                                (Some('*'), Some('/')) => {
                                    depth -= 1;
                                    k += 2;
                                    if depth == 0 {
                                        break;
                                    }
                                }
                                (Some(_), _) => k += 1,
                                (None, _) => return None,
                            }
                        }
                    }
                    _ => k += 1,
                }
            }
            Some(out)
        }

        // ── characterisation: ASCII shapes that work today must not change ──

        #[test]
        fn characterisation_insert_where_clause() {
            #[rustfmt::skip]
            let cases: &[(&str, &str, &str)] = &[
                ("SELECT a, count(*) FROM t GROUP BY a", "\"x\" = 1",
                 "SELECT a, count(*) FROM t WHERE \"x\" = 1 GROUP BY a"),
                ("SELECT a FROM t WHERE b = 1 GROUP BY a HAVING count(*) > 1", "c > 3",
                 "SELECT a FROM t WHERE b = 1 AND (c > 3) GROUP BY a HAVING count(*) > 1"),
                ("select a from t where b = 1 order by a limit 5", "c > 3",
                 "select a from t where b = 1 AND (c > 3) order by a limit 5"),
                ("SELECT a FROM t HAVING a > 1", "x = 1",
                 "SELECT a FROM t WHERE x = 1 HAVING a > 1"),
                ("SELECT \"t\".\"id\" FROM \"t\" WHERE (\"t\".\"name\" = 'abc') LIMIT 10", "(\"t\".\"id\" > 5)",
                 "SELECT \"t\".\"id\" FROM \"t\" WHERE (\"t\".\"name\" = 'abc') AND ((\"t\".\"id\" > 5)) LIMIT 10"),
                ("SELECT a FROM t WHERE lower(b) = 'x' ORDER BY a", "c IS NULL",
                 "SELECT a FROM t WHERE lower(b) = 'x' AND (c IS NULL) ORDER BY a"),
            ];
            for (sql, conditions, expected) in cases {
                assert_eq!(iwc(sql, conditions).as_deref(), Some(*expected), "{sql}");
            }
        }

        #[test]
        fn characterisation_fetch() {
            #[rustfmt::skip]
            let cases: &[(&str, Option<usize>)] = &[
                ("SELECT * FROM t limit 7", Some(7)),
                ("SELECT * FROM t LIMIT abc", None),
                ("SELECT * FROM t LIMIT 3 ", Some(3)),
                ("SELECT \"t\".\"id\" FROM \"t\" WHERE (\"t\".\"name\" = 'abc') LIMIT 10", Some(10)),
                ("SELECT a  FROM t  LIMIT 5", Some(5)),
            ];
            for (sql, expected) in cases {
                assert_eq!(fetch_of(sql), *expected, "{sql}");
            }
        }

        #[test]
        fn characterisation_with_fetch() {
            #[rustfmt::skip]
            let cases: &[(&str, usize, &str)] = &[
                ("SELECT a FROM t limit 100", 5, "SELECT a FROM t LIMIT 5"),
                ("SELECT \"t\".\"id\" FROM \"t\" WHERE (\"t\".\"name\" = 'abc') LIMIT 10", 3,
                 "SELECT \"t\".\"id\" FROM \"t\" WHERE (\"t\".\"name\" = 'abc') LIMIT 3"),
                ("SELECT \"t\".\"id\" FROM \"t\" WHERE (\"t\".\"name\" = 'abc')", 3,
                 "SELECT \"t\".\"id\" FROM \"t\" WHERE (\"t\".\"name\" = 'abc') LIMIT 3"),
            ];
            for (sql, limit, expected) in cases {
                assert_eq!(fetched(sql, *limit).as_deref(), Some(*expected), "{sql}");
            }
        }

        #[test]
        fn characterisation_try_pushdown_sort() {
            #[rustfmt::skip]
            let cases: &[(&str, &str)] = &[
                ("SELECT \"name\" FROM \"users\" limit 5",
                 "SELECT \"name\" FROM \"users\" ORDER BY \"name\" ASC NULLS FIRST limit 5"),
                ("SELECT \"name\" FROM \"users\" WHERE (\"name\" = 'abc') LIMIT 10",
                 "SELECT \"name\" FROM \"users\" WHERE (\"name\" = 'abc') ORDER BY \"name\" ASC NULLS FIRST LIMIT 10"),
                ("SELECT \"name\" FROM \"users\" WHERE (\"name\" = 'abc')",
                 "SELECT \"name\" FROM \"users\" WHERE (\"name\" = 'abc') ORDER BY \"name\" ASC NULLS FIRST"),
            ];
            for (sql, expected) in cases {
                assert_eq!(sorted(sql).as_deref(), Some(*expected), "{sql}");
            }
        }

        // ── P11: keywords that are not clause boundaries ────────────────────

        #[test]
        fn keyword_inside_a_string_literal_is_not_a_clause_boundary() {
            // The exact shape verified at runtime: ORDER BY was spliced INTO the literal.
            assert_eq!(
                sorted("SELECT \"name\" FROM \"users\" WHERE (\"name\" = 'x LIMIT y')").as_deref(),
                Some("SELECT \"name\" FROM \"users\" WHERE (\"name\" = 'x LIMIT y') ORDER BY \"name\" ASC NULLS FIRST")
            );
            assert_eq!(
                fetched("SELECT a FROM t WHERE (b = 'x LIMIT y')", 5).as_deref(),
                Some("SELECT a FROM t WHERE (b = 'x LIMIT y') LIMIT 5")
            );
            assert_eq!(
                iwc("SELECT a FROM t WHERE (b = 'x ORDER BY y') LIMIT 5", "c > 1").as_deref(),
                Some("SELECT a FROM t WHERE (b = 'x ORDER BY y') AND (c > 1) LIMIT 5")
            );
            assert_eq!(
                iwc("SELECT a FROM t WHERE (b = 'it''s LIMIT 3') LIMIT 9", "c > 1").as_deref(),
                Some("SELECT a FROM t WHERE (b = 'it''s LIMIT 3') AND (c > 1) LIMIT 9")
            );
            assert_eq!(fetch_of("SELECT a FROM t WHERE (b = 'it''s LIMIT 3') LIMIT 9"), Some(9));
        }

        #[test]
        fn keyword_inside_a_quoted_identifier_is_not_a_clause_boundary() {
            assert_eq!(
                iwc("SELECT \"a WHERE b\" FROM t LIMIT 5", "x = 1").as_deref(),
                Some("SELECT \"a WHERE b\" FROM t WHERE x = 1 LIMIT 5")
            );
            assert_eq!(
                iwc("SELECT \"x \"\" ORDER BY y\" FROM t", "a = 1").as_deref(),
                Some("SELECT \"x \"\" ORDER BY y\" FROM t WHERE a = 1")
            );
            assert_eq!(
                fetched("SELECT \"col LIMIT 3\" FROM t", 7).as_deref(),
                Some("SELECT \"col LIMIT 3\" FROM t LIMIT 7")
            );
        }

        #[test]
        fn keyword_inside_a_comment_is_not_a_clause_boundary() {
            // `fetch` reads the whole tail after the last LIMIT as the number
            // (as before): with a trailing comment the fetch is unknown (None)
            // — the old code reported the commented-out 9.
            assert_eq!(fetch_of("SELECT a FROM t LIMIT 5 -- LIMIT 9"), None);
            assert_eq!(fetch_of("SELECT a FROM t /* LIMIT 9 */ LIMIT 5"), Some(5));
            assert_eq!(
                iwc("SELECT a FROM t /* WHERE x LIMIT 1 */ LIMIT 5", "c > 1").as_deref(),
                Some("SELECT a FROM t /* WHERE x LIMIT 1 */ WHERE c > 1 LIMIT 5")
            );
            assert_eq!(
                fetched("SELECT a FROM t /* a /* LIMIT 2 */ LIMIT 3 */", 4).as_deref(),
                Some("SELECT a FROM t /* a /* LIMIT 2 */ LIMIT 3 */ LIMIT 4")
            );
            assert_eq!(
                sorted("SELECT \"name\" FROM t -- LIMIT 2\n LIMIT 3").as_deref(),
                Some("SELECT \"name\" FROM t -- LIMIT 2\n ORDER BY \"name\" ASC NULLS FIRST LIMIT 3")
            );
        }

        #[test]
        fn keywords_in_a_subquery_are_ignored() {
            assert_eq!(
                fetched("SELECT a FROM t WHERE b IN (SELECT c FROM u LIMIT 1)", 5).as_deref(),
                Some("SELECT a FROM t WHERE b IN (SELECT c FROM u LIMIT 1) LIMIT 5")
            );
            assert_eq!(
                sorted("SELECT \"name\" FROM t WHERE age IN (SELECT x FROM u ORDER BY x LIMIT 1)")
                    .as_deref(),
                Some("SELECT \"name\" FROM t WHERE age IN (SELECT x FROM u ORDER BY x LIMIT 1) ORDER BY \"name\" ASC NULLS FIRST")
            );
            assert_eq!(fetch_of("SELECT a FROM t WHERE b IN (SELECT c FROM u LIMIT 1)"), None);
            assert_eq!(
                iwc("SELECT a FROM (SELECT b FROM t WHERE c = 1 LIMIT 2) s", "d = 1").as_deref(),
                Some("SELECT a FROM (SELECT b FROM t WHERE c = 1 LIMIT 2) s WHERE d = 1")
            );
            assert_eq!(
                fetched("SELECT a FROM t WHERE b IN (SELECT c FROM u LIMIT 1) LIMIT 2", 5).as_deref(),
                Some("SELECT a FROM t WHERE b IN (SELECT c FROM u LIMIT 1) LIMIT 5")
            );
        }

        // ── NEW-2: byte offsets must come from the original string ──────────

        /// `str::to_uppercase` changes the byte length of these: ı → I (−1),
        /// ß → SS (+1), ǰ → J̌ (+1), ﬁ → FI (−1); 日 and 😀 have no case
        /// mapping (controls).
        #[test]
        fn length_changing_case_folds_in_literals_do_not_move_the_splice() {
            for lit in ["Iğdır ılık", "ı", "ß", "ǰ", "ﬁ", "日本", "😀", "ıııı", "ßßßß", "ﬁﬁ ǰǰ"] {
                let base = format!("SELECT \"name\" FROM \"users\" WHERE (\"name\" = '{lit}') LIMIT 5");
                assert_eq!(
                    sorted(&base),
                    Some(format!("SELECT \"name\" FROM \"users\" WHERE (\"name\" = '{lit}') ORDER BY \"name\" ASC NULLS FIRST LIMIT 5")),
                    "{lit}"
                );
                assert_eq!(
                    fetched(&base, 3),
                    Some(format!("SELECT \"name\" FROM \"users\" WHERE (\"name\" = '{lit}') LIMIT 3")),
                    "{lit}"
                );
                assert_eq!(fetch_of(&base), Some(5), "{lit}");
                let ordered = format!("SELECT \"name\" FROM \"users\" WHERE (\"name\" = '{lit}') ORDER BY \"name\" LIMIT 5");
                assert_eq!(
                    iwc(&ordered, "(\"age\" > 1)"),
                    Some(format!("SELECT \"name\" FROM \"users\" WHERE (\"name\" = '{lit}') AND ((\"age\" > 1)) ORDER BY \"name\" LIMIT 5")),
                    "{lit}"
                );
                // literal directly after a keyword, and keyword text inside it
                let after = format!("SELECT \"name\" FROM \"users\" WHERE \"name\" = '{lit} LIMIT {lit}' LIMIT 5");
                assert_eq!(
                    fetched(&after, 2),
                    Some(format!("SELECT \"name\" FROM \"users\" WHERE \"name\" = '{lit} LIMIT {lit}' LIMIT 2")),
                    "{lit}"
                );
            }
        }

        /// Non-ASCII text right before a keyword OUTSIDE quotes (PostgreSQL
        /// accepts non-ASCII letters in unquoted identifiers): the old code
        /// sliced inside the character, a panic that aborts the process.
        #[test]
        fn multibyte_text_directly_before_a_keyword_never_panics() {
            let mut failures = Vec::new();
            for word in ["ı", "ß", "ǰ", "ﬁ", "日", "😀", "ıı", "ﬁﬁ"] {
                let sql = format!("SELECT a FROM {word} LIMIT 5");
                let checks = [
                    ("with_fetch", catch_quietly(|| fetched(&sql, 3)).map(|v| format!("{v:?}")),
                     format!("{:?}", Some(format!("SELECT a FROM {word} LIMIT 3")))),
                    ("try_pushdown_sort", catch_quietly(|| sorted(&sql)).map(|v| format!("{v:?}")),
                     format!("{:?}", Some(format!("SELECT a FROM {word} ORDER BY \"name\" ASC NULLS FIRST LIMIT 5")))),
                    ("insert_where_clause", catch_quietly(|| iwc(&sql, "x = 1")).map(|v| format!("{v:?}")),
                     format!("{:?}", Some(format!("SELECT a FROM {word} WHERE x = 1 LIMIT 5")))),
                    ("fetch", catch_quietly(|| fetch_of(&sql)).map(|v| format!("{v:?}")),
                     format!("{:?}", Some(5))),
                ];
                for (helper, got, want) in checks {
                    if got.as_ref() != Ok(&want) {
                        failures.push(format!("{helper} on {sql:?}: want {want}, got {got:?}"));
                    }
                }
            }
            assert!(failures.is_empty(), "{failures:#?}");
        }

        #[test]
        fn locator_matching_rules() {
            use super::super::{find_clause_keywords, ClauseKeyword};
            let at = |sql: &str, kw: &[&str]| -> Vec<(usize, usize)> {
                find_clause_keywords(sql, kw)
                    .into_iter()
                    .map(|ClauseKeyword { start, end }| (start, end))
                    .collect()
            };
            let none: Vec<(usize, usize)> = Vec::new();
            // ASCII case-insensitive, whitespace on both sides, any ASCII whitespace.
            assert_eq!(at("a limit 1", &["LIMIT"]), vec![(1, 8)]);
            assert_eq!(at("a\tLiMiT\n1", &["LIMIT"]), vec![(1, 8)]);
            assert_eq!(at("a LIMITS 1", &["LIMIT"]), none);
            assert_eq!(at("LIMIT 1", &["LIMIT"]), none);
            assert_eq!(at("a LIMIT", &["LIMIT"]), none);
            assert_eq!(at("a ORDER  BY b", &["ORDER", "BY"]), vec![(1, 12)]);
            assert_eq!(at("a ORDERBY b", &["ORDER", "BY"]), none);
            // only non-ASCII case folds do not match (ı upper-cases to I)
            assert_eq!(at("a lımıt 1", &["LIMIT"]), none);
            // quotes, comments and parentheses hide keywords; unterminated ones hide the rest
            assert_eq!(at("a 'x LIMIT y' LIMIT 1", &["LIMIT"]), vec![(13, 20)]);
            assert_eq!(at("a \"x LIMIT y\" LIMIT 1", &["LIMIT"]), vec![(13, 20)]);
            assert_eq!(at("a 'it''s LIMIT 2' LIMIT 1", &["LIMIT"]), vec![(17, 24)]);
            assert_eq!(at("a (b LIMIT 2) LIMIT 1", &["LIMIT"]), vec![(13, 20)]);
            assert_eq!(at("a /* /* LIMIT 3 */ LIMIT 2 */ LIMIT 1", &["LIMIT"]), vec![(29, 36)]);
            assert_eq!(at("a -- LIMIT 2\n LIMIT 1", &["LIMIT"]), vec![(13, 20)]);
            assert_eq!(at("a 'open LIMIT 1", &["LIMIT"]), none);
            assert_eq!(at("a /* open LIMIT 1", &["LIMIT"]), none);
            assert_eq!(at("a ) LIMIT 1", &["LIMIT"]), vec![(3, 10)]);
        }

        /// Mutation sweep: insert multi-byte characters and keyword text at
        /// every char boundary of ~10 seeds, and delete every span of up to
        /// 12 chars (malformed variants). No helper may panic, and on
        /// well-formed input no helper may change a single-quoted literal.
        #[test]
        fn mutation_sweep_never_panics_and_never_rewrites_a_literal() {
            let seeds = [
                "SELECT \"t\".\"name\" FROM \"t\" WHERE (\"t\".\"name\" = 'abc') LIMIT 10",
                "SELECT \"t\".\"id\" FROM \"t\" WHERE (\"t\".\"name\" = 'x LIMIT y') ORDER BY \"t\".\"id\" ASC NULLS LAST LIMIT 5",
                "SELECT a FROM t WHERE (b = 'Iğdır') AND (c = 'ı') LIMIT 3",
                "SELECT a FROM t ORDER BY a LIMIT 7",
                "SELECT a FROM t WHERE x IN (SELECT y FROM u LIMIT 1) LIMIT 2",
                "SELECT \"a LIMIT b\" FROM t WHERE c = 'd ORDER BY e' GROUP BY 1 HAVING count(*) > 1 LIMIT 4",
                "SELECT a FROM t -- LIMIT 5\n WHERE b = 'q' LIMIT 6",
                "SELECT a FROM t /* ORDER BY x */ WHERE b = 'ß' LIMIT 8",
                "SELECT a FROM t WHERE b = 'it''s LIMIT 3' LIMIT 9",
                "SELECT \"ǰ\"\"ﬁ\" FROM t WHERE b = '日😀' ORDER BY a LIMIT 10",
                "SELECT a FROM t WHERE b = 'x'",
            ];
            let inserts = ["ı", "ß", "ǰ", "ﬁ", "日", "😀", " LIMIT ", " ORDER BY ", " WHERE "];
            let mut variants: Vec<String> = Vec::new();
            for seed in seeds {
                variants.push(seed.to_string());
                let bounds: Vec<usize> =
                    seed.char_indices().map(|(i, _)| i).chain([seed.len()]).collect();
                for &b in &bounds {
                    for ins in inserts {
                        variants.push(format!("{}{ins}{}", &seed[..b], &seed[b..]));
                    }
                }
                for (k, &b) in bounds.iter().enumerate() {
                    for len in 1..=12 {
                        if let Some(&e) = bounds.get(k + len) {
                            variants.push(format!("{}{}", &seed[..b], &seed[e..]));
                        }
                    }
                }
            }

            let mut panics = Vec::new();
            let mut rewrites = Vec::new();
            let mut checked = 0_usize;
            for sql in &variants {
                let outcome = catch_quietly(|| {
                    (iwc(sql, "\"x\" = 1"), sorted(sql), fetched(sql, 7), fetch_of(sql))
                });
                let (w, s, f, _) = match outcome {
                    Ok(results) => results,
                    Err(msg) => {
                        panics.push(format!("{sql:?}: {msg}"));
                        continue;
                    }
                };
                let Some(before) = literals(sql) else {
                    continue;
                };
                checked += 1;
                for (helper, output, may_drop_tail) in [
                    ("insert_where_clause", w, false),
                    ("try_pushdown_sort", s, false),
                    ("with_fetch", f, true),
                ] {
                    let Some(output) = output else { continue };
                    let ok = match literals(&output) {
                        Some(after) if may_drop_tail => before.starts_with(&after),
                        Some(after) => after == before,
                        None => false,
                    };
                    if !ok {
                        rewrites.push(format!("{helper}: {sql:?} -> {output:?}"));
                    }
                }
            }
            // The locator itself: every offset it returns is an ASCII
            // whitespace byte (a char boundary) of the searched string.
            let mut bad_offsets = Vec::new();
            for sql in &variants {
                for kw in [&["LIMIT"][..], &["ORDER", "BY"], &["WHERE"], &["GROUP", "BY"], &["HAVING"]] {
                    for k in super::super::find_clause_keywords(sql, kw) {
                        let ok = sql.as_bytes().get(k.start).is_some_and(u8::is_ascii_whitespace)
                            && sql.as_bytes().get(k.end - 1).is_some_and(u8::is_ascii_whitespace)
                            && sql.is_char_boundary(k.start)
                            && sql.is_char_boundary(k.end);
                        if !ok {
                            bad_offsets.push(format!("{sql:?} {kw:?} {k:?}"));
                        }
                    }
                }
            }
            assert!(bad_offsets.is_empty(), "{:#?}", &bad_offsets[..bad_offsets.len().min(8)]);
            assert!(checked > 10_000, "sweep looks vacuous: {checked} well-formed variants");
            assert!(
                panics.is_empty() && rewrites.is_empty(),
                "{} variants: {} panics, {} literal rewrites.\nfirst panics: {:#?}\nfirst rewrites: {:#?}",
                variants.len(),
                panics.len(),
                rewrites.len(),
                &panics[..panics.len().min(8)],
                &rewrites[..rewrites.len().min(8)]
            );
        }
    }
}
