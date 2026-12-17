//! `QwAggProvider` — lazy `TableProvider` for `qw_agg` TVF.
//!
//! Schema DSL'den build-time'da (`QwAggTvf::call()`) hesaplanır → HTTP yok.
//! Asıl Quickwit `/search` isteği `scan()`'de async olarak atılır →
//! `RUSTRINO_QUERY_TIMEOUT_SECS` qw_agg üzerinde fire eder (O02e).

use std::any::Any;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::datasource::{MemTable, TableType};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use serde_json::Value;
use tracing::debug;

use rustrino_core::align_batch_to_schema;

use crate::agg::{doc_count_fix_ids, flatten_aggregations};
use crate::aggs_dsl::expected_columns_from_dsl;
use crate::client::QuickwitClient;
use crate::schema::{
    apply_scan_limit, build_empty_record_batch, hits_to_record_batch,
    hits_to_record_batch_for_schema,
};

#[derive(Debug)]
pub struct QwAggProvider {
    pub(crate) client: Arc<QuickwitClient>,
    pub(crate) qwindex: String,
    pub(crate) body: Value,
    pub(crate) schema: SchemaRef,
    /// Original DSL — empty-schema fallback için saklanır.
    pub(crate) dsl: String,
    pub(crate) strip_suffixes: bool,
    pub(crate) compat: bool,
    pub(crate) use_cache: bool,
}

impl QwAggProvider {
    /// DSL'den schema + request body hesapla. HTTP yapılmaz.
    pub fn new(
        client: Arc<QuickwitClient>,
        qwindex: String,
        body: Value,
        dsl: String,
        strip_suffixes: bool,
        compat: bool,
        use_cache: bool,
    ) -> anyhow::Result<Self> {
        let cols = expected_columns_from_dsl(&dsl, strip_suffixes, compat)?;
        let schema = if cols.is_empty() {
            // Bilinmeyen DSL (eski format) — scan() gerçek şemayı kullanır.
            Arc::new(Schema::empty())
        } else {
            let fields: Vec<Field> = cols
                .into_iter()
                .map(|(name, dt)| Field::new(name, dt, true))
                .collect();
            Arc::new(Schema::new(fields))
        };
        Ok(Self {
            client,
            qwindex,
            body,
            schema,
            dsl,
            strip_suffixes,
            compat,
            use_cache,
        })
    }
}

#[async_trait]
impl TableProvider for QwAggProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DfResult<Vec<TableProviderFilterPushDown>> {
        Ok(vec![
            TableProviderFilterPushDown::Unsupported;
            filters.len()
        ])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        debug!(index = %self.qwindex, "qw_agg lazy scan");

        let columns_hint = "[]"; // Agg provider doesn't use columns_hint
        let resp = self
            .client
            .search(
                &self.qwindex,
                &self.body,
                self.use_cache,
                self.compat,
                columns_hint,
                &[],
                None,
            )
            .await
            .map_err(|e| DataFusionError::External(e.into()))?;
        crate::client::note_terms_truncation(&self.qwindex, resp.aggregations.as_ref(), &self.dsl);

        let empty_map = serde_json::Map::new();
        let agg_map = resp
            .aggregations
            .as_ref()
            .and_then(Value::as_object)
            .unwrap_or(&empty_map);
        let fix_ids = self
            .body
            .get("aggs")
            .map(doc_count_fix_ids)
            .unwrap_or_default();
        let rows = flatten_aggregations(agg_map, self.strip_suffixes, &fix_ids);

        let batch = if rows.is_empty() {
            let cols = expected_columns_from_dsl(&self.dsl, self.strip_suffixes, self.compat)
                .map_err(|e| DataFusionError::External(e.into()))?;
            if cols.is_empty() {
                hits_to_record_batch(&rows, self.compat)
                    .map_err(|e| DataFusionError::External(e.into()))?
            } else {
                build_empty_record_batch(&cols).map_err(|e| DataFusionError::External(e.into()))?
            }
        } else if self.schema.fields().is_empty() {
            hits_to_record_batch(&rows, self.compat)
                .map_err(|e| DataFusionError::External(e.into()))?
        } else {
            // N2: only the DSL-declared columns (align drops the rest anyway).
            hits_to_record_batch_for_schema(&rows, self.compat, &self.schema)
                .map_err(|e| DataFusionError::External(e.into()))?
        };

        // Declared schema ile align (eksik kolon → null, fazla → drop).
        let declared = self.schema.clone();
        let final_batch = if declared.fields().is_empty() {
            // Bilinmeyen DSL → şemayı veri batch'inden al.
            batch
        } else {
            align_batch_to_schema(&batch, declared, false)
                .map_err(|e| DataFusionError::External(e.into()))?
        };
        // N1: see `apply_scan_limit`.
        let final_batch = apply_scan_limit(final_batch, limit);

        let mem = MemTable::try_new(final_batch.schema(), vec![vec![final_batch]])?;
        mem.scan(state, projection, filters, limit).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::CacheBackendKind;
    use datafusion::prelude::SessionContext;
    use serde_json::json;

    fn client(url: &str) -> Arc<QuickwitClient> {
        Arc::new(
            QuickwitClient::new(
                url,
                std::time::Duration::from_secs(5),
                std::time::Duration::from_secs(10),
                None,
                0,
                CacheBackendKind::Moka,
            )
            .unwrap(),
        )
    }

    /// `qw_agg(index, '[terms(field=host, size=2, id=1), terms(field=proto, size=1, id=2)]')`.
    fn terms_provider(client: Arc<QuickwitClient>, index: &str) -> QwAggProvider {
        let dsl = "[terms(field=host, size=2, id=1), terms(field=proto, size=1, id=2)]".to_string();
        let aggs: Value =
            serde_json::from_str(&crate::aggs_dsl::normalize_aggs(&dsl).unwrap()).unwrap();
        let body = json!({"query": "*", "max_hits": 0, "aggs": aggs});
        QwAggProvider::new(client, index.to_string(), body, dsl, true, false, false).unwrap()
    }

    /// Two outer buckets, each with a nested `proto` terms result.
    fn terms_response(outer_other: u64, inner_other: u64) -> String {
        let inner = |k: &str| json!({"buckets": [{"key": k, "doc_count": 3}], "sum_other_doc_count": inner_other});
        json!({
            "num_hits": 100, "elapsed_time_micros": 1, "hits": [],
            "aggregations": {"1": {
                "buckets": [
                    {"key": "h1", "doc_count": 5, "2": inner("tcp")},
                    {"key": "h2", "doc_count": 4, "2": inner("udp")}
                ],
                "sum_other_doc_count": outer_other,
                "doc_count_error_upper_bound": 0
            }}
        })
        .to_string()
    }

    /// Q02: Quickwit dropped buckets beyond `size` (`sum_other_doc_count > 0`
    /// at two levels and in two parent buckets): ONE WARN for the scan, naming
    /// the truncated agg ids, and the counter moves.
    #[tokio::test]
    async fn q02_sum_other_doc_count_warns_once_per_scan_and_counts() {
        let mut server = mockito::Server::new_async().await;
        let _search = server
            .mock("POST", "/api/v1/agg_idx/search")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(terms_response(12_345, 7))
            .create_async()
            .await;
        let provider = terms_provider(client(&server.url()), "agg_idx");
        let ctx = SessionContext::new();
        let before = crate::client::quality_counters().terms_sum_other_scans;

        let capture = crate::test_support::WarnCapture::start();
        provider.scan(&ctx.state(), None, &[], None).await.unwrap();
        let warns = capture.matching("sum_other_doc_count");
        drop(capture);

        assert_eq!(warns.len(), 1, "{warns:?}");
        for needle in [
            "index=\"agg_idx\"",
            "truncated_aggs=\"1,2\"",
            "sum_other_doc_count=12359",
            "terms(field=host",
        ] {
            assert!(
                warns[0].contains(needle),
                "missing `{needle}` in {}",
                warns[0]
            );
        }
        let after = crate::client::quality_counters().terms_sum_other_scans;
        assert!(after > before, "counter: before={before} after={after}");
    }

    /// `levels` nested bucket aggregations (3 JSON levels each), built as a
    /// string so the test itself never recurses.
    fn nested_aggregations_body(levels: usize) -> String {
        let mut s =
            String::from(r#"{"num_hits":1,"elapsed_time_micros":1,"hits":[],"aggregations":{"#);
        for lv in 0..levels {
            s.push_str(&format!(
                r#""a{lv}":{{"buckets":[{{"key":"k{lv}","doc_count":1,"#
            ));
        }
        s.push_str(r#""leaf":{"value":1.0}"#);
        for _ in 0..levels {
            s.push_str("}]}");
        }
        s.push_str("}}");
        s
    }

    /// Nesting limit (pinned): a response nested ~450 JSON levels deep is a
    /// decode error (`serde_json`'s 128-level limit), so the recursive
    /// flatteners never see it. 30 levels (~92) still flatten to one row.
    #[tokio::test]
    async fn nesting_deep_aggregation_response_is_an_error_not_a_panic() {
        let mut server = mockito::Server::new_async().await;
        let _deep = server
            .mock("POST", "/api/v1/deep/search")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(nested_aggregations_body(150))
            .create_async()
            .await;
        let _ok = server
            .mock("POST", "/api/v1/shallow/search")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(nested_aggregations_body(30))
            .create_async()
            .await;
        let ctx = SessionContext::new();
        let err = terms_provider(client(&server.url()), "deep")
            .scan(&ctx.state(), None, &[], None)
            .await
            .expect_err("150 nested aggregations");
        assert!(format!("{err}").contains("decode search response"), "{err}");

        let plan = terms_provider(client(&server.url()), "shallow")
            .scan(&ctx.state(), None, &[], None)
            .await
            .unwrap();
        let rows: usize = datafusion::physical_plan::collect(plan, ctx.task_ctx())
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum();
        assert_eq!(rows, 1);
    }

    #[tokio::test]
    async fn q02_no_warn_when_no_bucket_was_dropped() {
        let mut server = mockito::Server::new_async().await;
        let _search = server
            .mock("POST", "/api/v1/agg_full/search")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(terms_response(0, 0))
            .create_async()
            .await;
        let provider = terms_provider(client(&server.url()), "agg_full");
        let ctx = SessionContext::new();

        let capture = crate::test_support::WarnCapture::start();
        provider.scan(&ctx.state(), None, &[], None).await.unwrap();
        assert!(capture.matching("sum_other_doc_count").is_empty());
    }
}
