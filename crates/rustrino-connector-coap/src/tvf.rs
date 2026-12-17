//! `coap_get(path VARCHAR)` TVF.
//!
//! Catalog "coap" → `coap_get`; aksi halde `<catalog>_get`.
//! Belirtilen CoAP path'i GET ile alır, CBOR/JSON decode → Arrow.
//! Query string dahil edilebilir: `coap_get('/sensors?room=kitchen')`.

use std::sync::Arc;

use datafusion::catalog::{TableFunctionImpl, TableProvider};
use datafusion::common::ScalarValue;
use datafusion::datasource::MemTable;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::Expr;

use rustrino_core::json_to_record_batch;

use crate::client::CoapClient;

#[derive(Debug)]
pub struct CoapGetTvf {
    client: Arc<CoapClient>,
}

impl CoapGetTvf {
    pub fn new(client: Arc<CoapClient>) -> Self {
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

impl TableFunctionImpl for CoapGetTvf {
    fn call(&self, args: &[Expr]) -> DfResult<Arc<dyn TableProvider>> {
        let path = match args.first() {
            Some(e) => extract_string(e, "coap_get: 1. arg path")?,
            None => return Err(DataFusionError::Plan("coap_get: path zorunlu".into())),
        };

        let client = self.client.clone();
        let resp = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async move {
                // Sorgu parametrelerini path'ten ayır
                let (p, q) = match path.split_once('?') {
                    Some((p, q)) => (p.to_string(), Some(q.to_string())),
                    None => (path.clone(), None),
                };
                client.get(&p, q.as_deref()).await
            })
        })
        .map_err(|e| DataFusionError::External(e.into()))?;

        let batch = json_to_record_batch(&resp).map_err(|e| DataFusionError::External(e.into()))?;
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
    fn extract_string_ok() {
        assert_eq!(extract_string(&lit("/sensors"), "x").unwrap(), "/sensors");
    }

    #[test]
    fn extract_string_null_err() {
        let null = Expr::Literal(ScalarValue::Null, None);
        assert!(extract_string(&null, "x").is_err());
    }

    #[test]
    fn no_args_plan_error() {
        let client = Arc::new(CoapClient::new("coap://localhost:5683", 1000));
        let tvf = CoapGetTvf::new(client);
        assert!(tvf.call(&[]).is_err());
    }
}
