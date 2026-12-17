use std::sync::Arc;

use datafusion::catalog::{TableFunctionImpl, TableProvider};
use datafusion::common::ScalarValue;
use datafusion::datasource::MemTable;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::Expr;
use tracing::debug;

use rustrino_core::json_to_record_batch;

use crate::client::GraphQlClient;

/// `json_pointer` verilmezse response'un `data` alanı (GraphQL standardı).
const DEFAULT_POINTER: &str = "/data";

/// `gql_query(query VARCHAR, json_pointer VARCHAR?)` TVF.
///
/// Catalog "gql" ise → `gql_query`. Aksi halde `<catalog>_query`.
///
/// `query` ham GraphQL sorgu metni; `json_pointer` (RFC 6901, default `/data`)
/// response içinde flatten edilecek alt-ağacı seçer (örn `/data/users` ya da
/// `/data/repository/issues/nodes`). Seçilen alt-ağaç
/// [`rustrino_core::json_to_record_batch`] ile Arrow'a indirgenir (array →
/// satırlar; tek-array-field'lı object otomatik açılır).
#[derive(Debug)]
pub struct GqlQueryTvf {
    client: Arc<GraphQlClient>,
}

impl GqlQueryTvf {
    pub fn new(client: Arc<GraphQlClient>) -> Self {
        Self { client }
    }
}

fn extract_string(e: &Expr, name: &str) -> DfResult<String> {
    match e {
        Expr::Literal(ScalarValue::Utf8(Some(s)), _)
        | Expr::Literal(ScalarValue::LargeUtf8(Some(s)), _) => Ok(s.clone()),
        other => Err(DataFusionError::Plan(format!(
            "{name}: VARCHAR bekleniyor, got {other:?}"
        ))),
    }
}

/// SQL `NULL` / `LargeUtf8(None)` → `None`; string literal → `Some(s)`.
fn extract_optional_string(e: &Expr, name: &str) -> DfResult<Option<String>> {
    match e {
        Expr::Literal(ScalarValue::Utf8(None), _)
        | Expr::Literal(ScalarValue::LargeUtf8(None), _)
        | Expr::Literal(ScalarValue::Null, _) => Ok(None),
        other => extract_string(other, name).map(Some),
    }
}

impl TableFunctionImpl for GqlQueryTvf {
    fn call(&self, args: &[Expr]) -> DfResult<Arc<dyn TableProvider>> {
        let mut iter = args.iter();
        let query = match iter.next() {
            Some(e) => extract_string(e, "gql_query: 1. argüman query")?,
            None => return Err(DataFusionError::Plan("gql_query: query zorunlu".into())),
        };
        let pointer = match iter.next() {
            Some(e) => extract_optional_string(e, "gql_query: 2. argüman json_pointer")?,
            None => None,
        };
        let pointer = pointer.unwrap_or_else(|| DEFAULT_POINTER.to_string());

        debug!(%pointer, "gql_query call");
        let client = self.client.clone();
        let q = query.clone();
        let resp = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current()
                .block_on(async move { client.execute(&q, None).await })
        })
        .map_err(|e| DataFusionError::External(e.into()))?;

        let target = resp.pointer(&pointer).ok_or_else(|| {
            DataFusionError::Plan(format!(
                "gql_query: json_pointer '{pointer}' response'ta bulunamadı"
            ))
        })?;

        let batch =
            json_to_record_batch(target).map_err(|e| DataFusionError::External(e.into()))?;
        let provider = MemTable::try_new(batch.schema(), vec![vec![batch]])?;
        Ok(Arc::new(provider))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lit(s: &str) -> Expr {
        Expr::Literal(ScalarValue::Utf8(Some(s.to_string())), None)
    }

    #[test]
    fn extract_string_ok_and_err() {
        assert_eq!(extract_string(&lit("q"), "x").unwrap(), "q");
        let null = Expr::Literal(ScalarValue::Null, None);
        assert!(extract_string(&null, "x").is_err());
    }

    #[test]
    fn extract_optional_handles_null_and_value() {
        let null = Expr::Literal(ScalarValue::Utf8(None), None);
        assert_eq!(extract_optional_string(&null, "x").unwrap(), None);
        assert_eq!(
            extract_optional_string(&lit("/data/users"), "x").unwrap(),
            Some("/data/users".to_string())
        );
    }
}
