use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::catalog::{TableFunctionImpl, TableProvider};
use datafusion::common::ScalarValue;
use datafusion::datasource::MemTable;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::Expr;
use tracing::debug;

use rustrino_core::align_batch_to_schema;

use crate::client::OpenApiClient;
use crate::flatten::json_to_record_batch_multi;
use crate::pagination::{fetch_all_pages, PaginationConfig};

/// `oa_get(path VARCHAR, query VARCHAR?, compat BOOL?)` TVF.
///
/// Catalog "oa" ise → `oa_get`. Aksi halde `<catalog>_get`.
///
/// `compat=true` (Java connector paritesi) iken response flatten
/// sonrası tüm kolonlar `Utf8`'a coerce edilir — qw_raw'la aynı
/// davranış. Default `false` → typed inference (Bool/Int64/Float64/
/// Utf8). V2 register_table yolunda `compat` config alanı (connector
/// seviyesi) zaten var; bu V1 TVF'inde de aynı opsiyonu açıyor.
///
/// `pagination` (R08f) tanımlıysa tüm sayfalar getirilip tek batch'e
/// birleştirilir; yoksa tek istek.
#[derive(Debug)]
pub struct OaGetTvf {
    client: Arc<OpenApiClient>,
    pagination: Option<PaginationConfig>,
}

impl OaGetTvf {
    pub fn new(client: Arc<OpenApiClient>, pagination: Option<PaginationConfig>) -> Self {
        Self { client, pagination }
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

/// SQL `NULL` literal → `None`; boş string ya da string literal → `Some(s)`.
/// Pozisyonel TVF arg'ları için query atlama yolu (`oa_get('/p', NULL,
/// true)` gibi).
fn extract_optional_string(e: &Expr, name: &str) -> DfResult<Option<String>> {
    match e {
        Expr::Literal(ScalarValue::Utf8(None), _)
        | Expr::Literal(ScalarValue::LargeUtf8(None), _)
        | Expr::Literal(ScalarValue::Null, _) => Ok(None),
        other => extract_string(other, name).map(Some),
    }
}

impl TableFunctionImpl for OaGetTvf {
    fn call(&self, args: &[Expr]) -> DfResult<Arc<dyn TableProvider>> {
        let mut iter = args.iter();
        let path = match iter.next() {
            Some(e) => extract_string(e, "oa_get: 1. argüman path")?,
            None => return Err(DataFusionError::Plan("oa_get: path zorunlu".into())),
        };
        let query: Option<String> = match iter.next() {
            Some(e) => extract_optional_string(e, "oa_get: 2. argüman query")?,
            None => None,
        };
        let compat = match iter.next() {
            Some(Expr::Literal(ScalarValue::Boolean(Some(b)), _)) => *b,
            Some(Expr::Literal(ScalarValue::Utf8(Some(s)), _))
            | Some(Expr::Literal(ScalarValue::LargeUtf8(Some(s)), _)) => {
                s.eq_ignore_ascii_case("true")
            }
            None => false,
            Some(other) => {
                return Err(DataFusionError::Plan(format!(
                    "oa_get: 3. argüman compat boolean/VARCHAR olmalı, got {other:?}"
                )));
            }
        };

        debug!(?path, ?query, compat, "oa_get call");
        let client = self.client.clone();
        let pagination = self.pagination.clone();
        let p = path.clone();
        let q = query.clone();
        // `block_in_place` panics on a current-thread runtime, and a panic
        // reachable from SQL is a remote kill (TBD-39): refuse with an error.
        match tokio::runtime::Handle::try_current() {
            Ok(h) if h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {}
            _ => {
                return Err(DataFusionError::Execution(
                    "oa_get: requires a multi-thread tokio runtime".into(),
                ));
            }
        }
        let pages = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async move {
                fetch_all_pages(&client, &p, q.as_deref(), pagination.as_ref()).await
            })
        })
        .map_err(|e| DataFusionError::External(e.into()))?;

        let batch =
            json_to_record_batch_multi(&pages).map_err(|e| DataFusionError::External(e.into()))?;

        let final_batch = if compat {
            // Aynı kolon adlarıyla Utf8 schema, align cast (safe).
            let utf8_fields: Vec<Field> = batch
                .schema()
                .fields()
                .iter()
                .map(|f| Field::new(f.name(), DataType::Utf8, true))
                .collect();
            let utf8_schema = Arc::new(Schema::new(utf8_fields));
            align_batch_to_schema(&batch, utf8_schema, false)
                .map_err(|e| DataFusionError::External(e.into()))?
        } else {
            batch
        };

        let provider = MemTable::try_new(final_batch.schema(), vec![vec![final_batch]])?;
        Ok(Arc::new(provider))
    }
}

#[cfg(test)]
mod runtime_guard_tests {
    use super::*;
    use std::time::Duration;

    fn tvf() -> OaGetTvf {
        let c = OpenApiClient::new(
            "http://127.0.0.1:1",
            Duration::from_millis(50),
            Duration::from_millis(50),
            None,
            vec![],
        )
        .unwrap();
        OaGetTvf::new(Arc::new(c), None)
    }

    fn lit(s: &str) -> Expr {
        Expr::Literal(ScalarValue::Utf8(Some(s.into())), None)
    }

    #[tokio::test(flavor = "current_thread")]
    async fn current_thread_runtime_returns_error_not_panic() {
        let r = tvf().call(&[lit("/x")]);
        let msg = r.err().expect("must be an error").to_string();
        assert!(msg.contains("multi-thread"), "{msg}");
    }
}
