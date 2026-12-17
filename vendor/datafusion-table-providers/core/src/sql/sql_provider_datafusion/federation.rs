use crate::sql::db_connection_pool::{dbconnection::get_schema, JoinPushDown};
use async_trait::async_trait;
use datafusion::physical_expr::PhysicalExpr;
use datafusion_federation::sql::{
    RemoteTableRef, SQLExecutor, SQLFederationProvider, SQLTableSource,
};
use datafusion_federation::{FederatedTableProviderAdaptor, FederatedTableSource};
use futures::TryStreamExt;
use snafu::prelude::*;
use std::sync::Arc;

use crate::sql::sql_provider_datafusion::{
    get_stream, to_execution_error, SqlTable, UnableToGetSchemaSnafu,
};
use datafusion::{
    arrow::datatypes::SchemaRef,
    error::{DataFusionError, Result as DataFusionResult},
    physical_plan::{stream::RecordBatchStreamAdapter, SendableRecordBatchStream},
    sql::{
        unparser::dialect::{DefaultDialect, Dialect},
        TableReference,
    },
};

impl<T, P> SqlTable<T, P> {
    // Return the current memory location of the object as a unique identifier
    fn unique_id(&self) -> usize {
        std::ptr::from_ref(self) as usize
    }

    fn arc_dialect(&self) -> Arc<dyn Dialect + Send + Sync> {
        match &self.dialect {
            Some(dialect) => Arc::clone(dialect),
            None => Arc::new(DefaultDialect {}),
        }
    }

    fn create_federated_table_source(
        self: Arc<Self>,
    ) -> DataFusionResult<Arc<dyn FederatedTableSource>> {
        let table_reference = self.table_reference.clone();
        let schema = Arc::clone(&self.schema);
        let fed_provider = Arc::new(SQLFederationProvider::new(self));
        Ok(Arc::new(SQLTableSource::new_with_schema(
            fed_provider,
            RemoteTableRef::from(table_reference),
            schema,
        )))
    }

    pub fn create_federated_table_provider(
        self: Arc<Self>,
    ) -> DataFusionResult<FederatedTableProviderAdaptor> {
        let table_source = Self::create_federated_table_source(Arc::clone(&self))?;
        Ok(FederatedTableProviderAdaptor::new_with_provider(
            table_source,
            self,
        ))
    }
}

#[async_trait]
impl<T, P> SQLExecutor for SqlTable<T, P> {
    fn name(&self) -> &str {
        &self.name
    }

    fn compute_context(&self) -> Option<String> {
        match self.pool.join_push_down() {
            JoinPushDown::AllowedFor(context) => Some(context),
            // Don't return None here - it will cause incorrect federation with other providers of the same name that also have a compute_context of None.
            // Instead return a random string that will never match any other provider's context.
            JoinPushDown::Disallow => Some(format!("{}", self.unique_id())),
        }
    }

    fn dialect(&self) -> Arc<dyn Dialect> {
        self.arc_dialect()
    }

    fn execute(
        &self,
        query: &str,
        schema: SchemaRef,
        _filters: &[Arc<dyn PhysicalExpr>],
    ) -> DataFusionResult<SendableRecordBatchStream> {
        // Rustrino patch: DataFusion Unparser emits `regexp_match(...)[n]` for
        // `list_element(regexp_match(...), n)`, but PostgreSQL requires `(regexp_match(...))[n]`.
        let query = fix_pg_function_subscripts(query);
        let fut = get_stream(Arc::clone(&self.pool), query, Arc::clone(&schema));

        let stream = futures::stream::once(fut).try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }

    async fn table_names(&self) -> DataFusionResult<Vec<String>> {
        Err(DataFusionError::NotImplemented(
            "table inference not implemented".to_string(),
        ))
    }

    async fn get_table_schema(&self, table_name: &str) -> DataFusionResult<SchemaRef> {
        let conn = self.pool.connect().await.map_err(to_execution_error)?;
        get_schema(conn, &TableReference::from(table_name))
            .await
            .context(UnableToGetSchemaSnafu)
            .map_err(to_execution_error)
    }
}

// Rustrino patch 4: fix PostgreSQL array-subscript syntax on function calls.
//
// DataFusion Unparser converts `list_element(fn(args), n)` to `fn(args)[n]`,
// but PostgreSQL requires `(fn(args))[n]` — the subscript base must be parenthesized
// when it is a function call.  Without this, PG returns SQLSTATE 42601 mid-stream
// (the error arrives after the 200+chunked header, causing a silent truncation on the
// client side instead of a clean error message).
//
// Strategy: scan the SQL byte-by-byte, track paren depth and SQL string literals, and
// whenever we find a function-call pattern `word(...)[digits]` where `[digits]` is an
// array subscript immediately following the closing `)`, wrap the call: `(word(...))[n]`.
fn fix_pg_function_subscripts(sql: &str) -> String {
    // Fast-exit: `)[` only appears when a function-call result is subscripted.
    if !sql.contains(")[") {
        return sql.to_string();
    }

    let bytes = sql.as_bytes();
    let n = bytes.len();

    // Pass 1: build an open→close paren map, skipping SQL string literals.
    let mut open_to_close: std::collections::HashMap<usize, usize> =
        std::collections::HashMap::new();
    let mut paren_stack: Vec<usize> = Vec::new();
    let mut i = 0;
    while i < n {
        match bytes[i] {
            b'\'' => {
                i += 1;
                while i < n {
                    if bytes[i] == b'\'' {
                        if i + 1 < n && bytes[i + 1] == b'\'' {
                            i += 2; // escaped ''
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            b'(' => {
                paren_stack.push(i);
                i += 1;
            }
            b')' => {
                if let Some(open) = paren_stack.pop() {
                    open_to_close.insert(open, i);
                }
                i += 1;
            }
            _ => {
                i += 1;
            }
        }
    }

    // Pass 2: find function-call-then-subscript patterns to wrap.
    // A match: bytes[i] == '(' AND bytes[i-1] is an identifier char AND
    // the matching ')' is followed by '[digits]'.
    let mut wraps: Vec<(usize, usize)> = Vec::new(); // (fn_name_start, close_paren_pos)

    i = 0;
    while i < n {
        // Skip string literals (same as pass 1 to keep position consistent).
        if bytes[i] == b'\'' {
            i += 1;
            while i < n {
                if bytes[i] == b'\'' {
                    if i + 1 < n && bytes[i + 1] == b'\'' {
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            continue;
        }

        if bytes[i] == b'(' && i > 0 {
            let prev = bytes[i - 1];
            if prev.is_ascii_alphanumeric() || prev == b'_' {
                if let Some(&cp) = open_to_close.get(&i) {
                    let j = cp + 1;
                    if j < n && bytes[j] == b'[' {
                        let mut m = j + 1;
                        let mut all_digits = true;
                        while m < n && bytes[m] != b']' {
                            if !bytes[m].is_ascii_digit() {
                                all_digits = false;
                            }
                            m += 1;
                        }
                        if m < n && all_digits && m > j + 1 {
                            // Find start of function name (identifier before '(')
                            let mut fn_start = i - 1;
                            while fn_start > 0 {
                                let b = bytes[fn_start - 1];
                                if b.is_ascii_alphanumeric() || b == b'_' {
                                    fn_start -= 1;
                                } else {
                                    break;
                                }
                            }
                            wraps.push((fn_start, cp));
                        }
                    }
                }
            }
        }
        i += 1;
    }

    if wraps.is_empty() {
        return sql.to_string();
    }

    // Sort by fn_name_start ascending so we process left-to-right.
    // Nested wraps (outer contains inner) are handled by emitting the inner-wrapped
    // region as part of the outer slice — which uses the ORIGINAL bytes. This means
    // nested cases would miss the inner wrapping. In practice the patterns here
    // (`list_element(regexp_match(...), n)` → `regexp_match(...)[n]`) never nest,
    // so ascending order is correct and safe.
    wraps.sort_by_key(|&(start, _)| start);

    let mut result = String::with_capacity(sql.len() + wraps.len() * 2);
    let mut prev_end = 0;

    for (fn_start, close_pos) in &wraps {
        result.push_str(&sql[prev_end..*fn_start]);
        result.push('(');
        result.push_str(&sql[*fn_start..=*close_pos]);
        result.push(')');
        prev_end = close_pos + 1;
    }
    result.push_str(&sql[prev_end..]);
    result
}

#[cfg(test)]
mod fix_subscript_tests {
    use super::fix_pg_function_subscripts;

    #[test]
    fn test_no_subscript() {
        let sql = "SELECT regexp_match(labels, 'foo') FROM t";
        assert_eq!(fix_pg_function_subscripts(sql), sql);
    }

    #[test]
    fn test_subscript_on_function() {
        let sql = "SELECT regexp_match(labels, '\"host\",\"([^\"]+)\"')[1] AS host FROM t";
        let fixed = fix_pg_function_subscripts(sql);
        assert!(
            fixed.contains("(regexp_match("),
            "missing outer paren: {fixed}"
        );
        assert!(fixed.contains("))[1]"), "missing ))[1]: {fixed}");
    }

    #[test]
    fn test_multiple_subscripts() {
        let sql = "SELECT regexp_match(a, 'x')[1], regexp_match(b, 'y')[2] FROM t";
        let fixed = fix_pg_function_subscripts(sql);
        assert_eq!(
            fixed,
            "SELECT (regexp_match(a, 'x'))[1], (regexp_match(b, 'y'))[2] FROM t"
        );
    }

    #[test]
    fn test_string_with_brackets_not_affected() {
        let sql = "SELECT foo FROM t WHERE bar = 'x[1]y'";
        assert_eq!(fix_pg_function_subscripts(sql), sql);
    }

    #[test]
    fn test_no_change_when_no_bracket() {
        let sql = "SELECT fn(a, b) FROM t";
        assert_eq!(fix_pg_function_subscripts(sql), sql);
    }
}
