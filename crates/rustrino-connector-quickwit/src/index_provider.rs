use std::any::Any;
use std::collections::HashSet;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::DataFusionError;
use datafusion::datasource::{MemTable, TableType};
use datafusion::error::Result as DfResult;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use rustrino_core::align_batch_to_schema;
use serde_json::json;

use crate::client::{QuickwitClient, ScanPath};
use crate::doc_mapping::{empty_batch, IndexMeta};
use crate::raw_provider::augment_query_with_filters;
use crate::schema::{apply_scan_limit, hits_to_record_batch_for_schema};

/// Catalog-style `TableProvider` for a single Quickwit index.
///
/// Registered as `<catalog>.default."<index>"` when 3c-vi catalog
/// notation is enabled.  Unlike `QwRawProvider` (TVF path), no time-range
/// parameters are baked in — the search body omits `start_timestamp` /
/// `end_timestamp` entirely so Quickwit returns all records within its
/// retention window.  WHERE-clause pushdown via Tantivy still works.
#[derive(Debug)]
pub struct QwIndexProvider {
    client: Arc<QuickwitClient>,
    qwindex: String,
    schema: SchemaRef,
    max_hits: u64,
    cache: bool,
    /// R07: timestamp alanı — date_histogram + count(*) value_count hedefi.
    timestamp_field: Option<String>,
    /// Q17: `schema`'s `timestamp` column is the synthetic alias of
    /// `timestamp_field` (not a stored field) — see [`IndexMeta::timestamp_is_alias`].
    timestamp_is_alias: bool,
    /// R07: fast (aggregatable) alanlar — pushdown güvenlik kapısı.
    fast_fields: Arc<HashSet<String>>,
}

impl QwIndexProvider {
    /// Metadata'sız (timestamp/fast bilinmez) constructor — pushdown bu provider
    /// üstünde aggregate'leri reject eder. Test/back-compat için korunur.
    pub fn new(client: Arc<QuickwitClient>, qwindex: String, schema: SchemaRef) -> Self {
        Self {
            client,
            qwindex,
            schema,
            max_hits: 10_000,
            cache: true,
            timestamp_field: None,
            timestamp_is_alias: false,
            fast_fields: Arc::new(HashSet::new()),
        }
    }

    /// [`IndexMeta`]'dan inşa et — schema + fast-fields + timestamp_field taşır,
    /// böylece R07 pushdown kuralı plan-time'da güvenli kararlar verebilir.
    pub fn new_with_meta(
        client: Arc<QuickwitClient>,
        qwindex: String,
        meta: Arc<IndexMeta>,
    ) -> Self {
        Self {
            client,
            qwindex,
            schema: meta.schema.clone(),
            max_hits: 10_000,
            cache: true,
            timestamp_field: meta.timestamp_field.clone(),
            timestamp_is_alias: meta.timestamp_is_alias,
            fast_fields: Arc::new(meta.fast_fields.clone()),
        }
    }

    /// Pushdown kuralı için accessor'lar (`&QwIndexProvider` downcast sonrası).
    pub fn client(&self) -> Arc<QuickwitClient> {
        self.client.clone()
    }
    pub fn qwindex(&self) -> &str {
        &self.qwindex
    }
    pub fn output_schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    pub fn timestamp_field(&self) -> Option<&str> {
        self.timestamp_field.as_deref()
    }
    pub fn fast_fields(&self) -> &HashSet<String> {
        &self.fast_fields
    }
    pub fn cache_enabled(&self) -> bool {
        self.cache
    }
}

#[async_trait]
impl TableProvider for QwIndexProvider {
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
        Ok(filters
            .iter()
            .map(|_| TableProviderFilterPushDown::Inexact)
            .collect())
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        // TBD-31 #6 (catalog path): synthetic `timestamp` -> real ts field;
        // LIKE only on known-text fields.
        // Q17: only the synthetic alias; a REAL stored `timestamp` field keeps
        // its own name (and is not filled from the timestamp field below).
        let alias_ts = self
            .timestamp_field
            .as_deref()
            .filter(|_| self.timestamp_is_alias);
        let mut paths = std::collections::HashMap::new();
        if let Some(ts) = alias_ts {
            paths.insert("timestamp".to_string(), ts.to_string());
        }
        let pushable: Vec<Expr> = filters
            .iter()
            .filter_map(|f| {
                crate::raw_provider::rewrite_filter_for_quickwit(f, &paths, &self.schema)
            })
            .collect();
        let augmented = augment_query_with_filters("*", &pushable);
        // N1: never ask for more hits than DataFusion will use.
        let max_hits = limit.map_or(self.max_hits, |l| {
            u64::try_from(l).unwrap_or(u64::MAX).min(self.max_hits)
        });
        let body = json!({
            "query": augmented,
            "max_hits": max_hits,
        });
        // TBD-31 #5: materialize projected `parent.child` columns from the
        // nested hit JSON, and the synthetic `timestamp` alias. The flatten spec is
        // part of the search-cache key (responses are cached post-flatten).
        let flatten = crate::raw_provider::dotted_flatten_spec(&self.schema, projection, &[]);
        let hint = serde_json::to_string(&flatten).unwrap_or_default();
        let resp = self
            .client
            .search(
                &self.qwindex,
                &body,
                self.cache,
                false,
                &hint,
                &flatten,
                alias_ts,
            )
            .await
            .map_err(|e| DataFusionError::External(e.into()))?;
        crate::client::note_truncation(ScanPath::Catalog, &self.qwindex, &resp, max_hits, limit);

        let batch = if resp.hits.is_empty() {
            empty_batch(self.schema.clone()).map_err(|e| DataFusionError::External(e.into()))?
        } else {
            let inferred = hits_to_record_batch_for_schema(&resp.hits, false, &self.schema)
                .map_err(|e| DataFusionError::External(e.into()))?;
            align_batch_to_schema(&inferred, self.schema.clone(), false)
                .map_err(|e| DataFusionError::External(e.into()))?
        };
        let batch = apply_scan_limit(batch, limit);

        let mem = MemTable::try_new(self.schema.clone(), vec![vec![batch]])?;
        mem.scan(state, projection, filters, limit).await
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use datafusion::prelude::SessionContext;
    use mockito::Server;
    use std::time::Duration;

    use crate::client::{CacheBackendKind, QuickwitClient};

    fn make_client(base_url: &str) -> Arc<QuickwitClient> {
        Arc::new(
            QuickwitClient::new(
                base_url,
                Duration::from_secs(5),
                Duration::from_secs(10),
                Some(Duration::from_secs(60)),
                64,
                CacheBackendKind::Moka,
            )
            .unwrap(),
        )
    }

    #[tokio::test]
    async fn index_provider_scan_returns_hits() {
        let mut server = Server::new_async().await;
        let meta_mock = server
            .mock("GET", "/api/v1/indexes/test_idx")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                serde_json::json!({
                    "index_config": {
                        "doc_mapping": {
                            "mode": "strict",
                            "field_mappings": [
                                {"name": "host", "type": "text"},
                                {"name": "count", "type": "u64"}
                            ]
                        }
                    }
                })
                .to_string(),
            )
            .create_async()
            .await;
        let search_mock = server
            .mock("POST", "/api/v1/test_idx/search")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                serde_json::json!({
                    "num_hits": 2,
                    "elapsed_time_micros": 100,
                    "hits": [
                        {"host": "a.example.com", "count": 10},
                        {"host": "b.example.com", "count": 20},
                    ]
                })
                .to_string(),
            )
            .create_async()
            .await;

        let client = make_client(&server.url());
        let schema = client.schema_for("test_idx", false).await.unwrap();
        let provider = Arc::new(QwIndexProvider::new(client, "test_idx".into(), schema));

        let ctx = SessionContext::new();
        let df = ctx.read_table(provider).unwrap();
        let batches = df.collect().await.unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();

        meta_mock.assert_async().await;
        search_mock.assert_async().await;
        assert_eq!(total_rows, 2);
    }

    #[tokio::test]
    async fn index_provider_empty_index_returns_zero_rows() {
        let mut server = Server::new_async().await;
        let _meta_mock = server
            .mock("GET", "/api/v1/indexes/empty_idx")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                serde_json::json!({
                    "index_config": {
                        "doc_mapping": {
                            "mode": "strict",
                            "field_mappings": [{"name": "msg", "type": "text"}]
                        }
                    }
                })
                .to_string(),
            )
            .create_async()
            .await;
        let _search_mock = server
            .mock("POST", "/api/v1/empty_idx/search")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(serde_json::json!({"num_hits": 0, "hits": []}).to_string())
            .create_async()
            .await;

        let client = make_client(&server.url());
        let schema = client.schema_for("empty_idx", false).await.unwrap();
        let provider = Arc::new(QwIndexProvider::new(client, "empty_idx".into(), schema));

        let ctx = SessionContext::new();
        let df = ctx.read_table(provider).unwrap();
        let batches = df.collect().await.unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 0);
    }

    // ── TBD-31 #5 / #6 regression tests: catalog path (`qw.default."<index>"`) ──
    //
    // The table is built the way `QuickwitConnector::register_catalog` builds a
    // real one (`index_meta_for` -> `new_with_meta`) over a `flows_idx`-shaped
    // index: lenient mode, a `json`-typed `span_attributes` whose sub-fields
    // are discovered by sampling (so the catalog schema declares
    // `span_attributes.i`, `.v`, `.t`), and a `timestamp_field` (so it also
    // declares the synthetic `timestamp` column). The search mock answers every
    // request (schema-discovery sampling included) with the same two nested
    // hits and records each request body. It does not evaluate queries: row
    // assertions check the columns the scan materializes and DataFusion's
    // re-applied `Inexact` filters over them; body assertions check what is
    // actually sent to Quickwit.

    /// Two hits shaped like live `flows_idx` documents: hit A at
    /// 2026-09-30T10:07:17Z (epoch 1790762837), hit B at 10:09:17Z (1790762957).
    fn flows_idx_nested_hits() -> String {
        serde_json::json!({
            "num_hits": 2,
            "elapsed_time_micros": 1,
            "hits": [
                {"span_start_timestamp_nanos": "2026-09-30T10:07:17.246790Z",
                 "span_attributes": {"i": "10.0.100.62", "v": "00000000-0000-4000-8000-000000000001", "t": 443}},
                {"span_start_timestamp_nanos": "2026-09-30T10:09:17.691485Z",
                 "span_attributes": {"i": "10.1.1.1", "v": "00000000-0000-4000-8000-000000000002", "t": 53}}
            ]
        })
        .to_string()
    }

    /// Mocks a `flows_idx`-shaped index, registers it as table `flows_idx` built the
    /// way `register_catalog` builds catalog tables, and returns the log of
    /// search request bodies sent from then on (schema discovery excluded).
    async fn flows_idx_catalog_ctx(
        server: &mut mockito::ServerGuard,
    ) -> (
        SessionContext,
        Arc<std::sync::Mutex<Vec<serde_json::Value>>>,
    ) {
        server
            .mock("GET", "/api/v1/indexes/flows_idx")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                serde_json::json!({
                    "index_config": {
                        "doc_mapping": {
                            "mode": "lenient",
                            "timestamp_field": "span_start_timestamp_nanos",
                            "field_mappings": [
                                {"name": "span_start_timestamp_nanos", "type": "datetime", "fast": true},
                                {"name": "span_attributes", "type": "json", "fast": true}
                            ]
                        }
                    }
                })
                .to_string(),
            )
            .create_async()
            .await;
        let bodies = Arc::new(std::sync::Mutex::new(Vec::new()));
        let log = bodies.clone();
        server
            .mock("POST", "/api/v1/flows_idx/search")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body_from_request(move |req| {
                let body = serde_json::from_slice(req.body().expect("request body"))
                    .expect("search request body is JSON");
                log.lock().unwrap().push(body);
                flows_idx_nested_hits().into_bytes()
            })
            .create_async()
            .await;

        let client = make_client(&server.url());
        let meta = client.index_meta_for("flows_idx", false).await.unwrap();
        let ctx = SessionContext::new();
        ctx.register_table(
            "flows_idx",
            Arc::new(QwIndexProvider::new_with_meta(
                client,
                "flows_idx".into(),
                meta,
            )),
        )
        .unwrap();
        bodies.lock().unwrap().clear();
        (ctx, bodies)
    }

    /// The `query` string of every search request recorded so far.
    fn sent_queries(bodies: &std::sync::Mutex<Vec<serde_json::Value>>) -> Vec<String> {
        bodies
            .lock()
            .unwrap()
            .iter()
            .map(|b| b["query"].as_str().unwrap_or("<no query>").to_string())
            .collect()
    }

    /// TBD-31 #5: before the fix, every declared `parent.child` column and the
    /// synthetic `timestamp` column came back 100% NULL (confirmed live on
    /// `flows_idx`), because `scan` never flattened the nested hit JSON into them
    /// and `align_batch_to_schema` null-fills declared columns the batch lacks.
    #[tokio::test]
    async fn tbd31_5_catalog_scan_materializes_nested_and_timestamp_columns() {
        let mut server = Server::new_async().await;
        let (ctx, _bodies) = flows_idx_catalog_ctx(&mut server).await;

        let batches = ctx
            .sql(
                r#"SELECT "span_attributes.i" AS i, "span_attributes.v" AS v,
                          "span_attributes.t" AS t, timestamp
                   FROM flows_idx ORDER BY i"#,
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        datafusion::assert_batches_eq!(
            [
                "+-------------+--------------------------------------+-----+-----------------------------+",
                "| i           | v                                    | t   | timestamp                   |",
                "+-------------+--------------------------------------+-----+-----------------------------+",
                "| 10.0.100.62 | 00000000-0000-4000-8000-000000000001 | 443 | 2026-09-30T10:07:17.246790Z |",
                "| 10.1.1.1    | 00000000-0000-4000-8000-000000000002 | 53  | 2026-09-30T10:09:17.691485Z |",
                "+-------------+--------------------------------------+-----+-----------------------------+",
            ],
            &batches
        );
        // The sampled JSON number keeps its declared numeric type (the
        // flattened value is stringified, then cast back on schema align).
        assert_eq!(
            batches[0]
                .schema()
                .field_with_name("t")
                .unwrap()
                .data_type(),
            &datafusion::arrow::datatypes::DataType::Int64
        );
    }

    /// TBD-31 #5, the exact `a flow dashboard` symptom: a guard on a nested column
    /// was pushed to Quickwit correctly, but DataFusion re-applies `Inexact`
    /// filters, and against an all-NULL column that silently dropped every row.
    #[tokio::test]
    async fn tbd31_5_catalog_like_guard_on_nested_column_keeps_matching_rows() {
        let mut server = Server::new_async().await;
        let (ctx, bodies) = flows_idx_catalog_ctx(&mut server).await;

        let batches = ctx
            .sql(r#"SELECT "span_attributes.i" AS i FROM flows_idx WHERE "span_attributes.i" LIKE '10.1%'"#)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        datafusion::assert_batches_eq!(
            [
                "+----------+",
                "| i        |",
                "+----------+",
                "| 10.1.1.1 |",
                "+----------+"
            ],
            &batches
        );
        // Still pushed down, against the real field path.
        assert_eq!(
            sent_queries(&bodies),
            vec!["span_attributes.i:10.1*".to_string()]
        );
    }

    /// TBD-31 #5: responses are cached after flattening, so the flatten spec
    /// must be part of the search-cache key. Both queries send the identical
    /// search body; if the key ignored the projection-dependent flatten spec,
    /// the second query would be answered from the first one's cache entry
    /// (flattened for `span_attributes.i` only) and `span_attributes.v` would
    /// come back NULL again. `make_client` enables the search cache.
    #[tokio::test]
    async fn tbd31_5_catalog_flatten_spec_is_part_of_search_cache_key() {
        let mut server = Server::new_async().await;
        let (ctx, _bodies) = flows_idx_catalog_ctx(&mut server).await;

        let first = ctx
            .sql(r#"SELECT "span_attributes.i" AS i FROM flows_idx ORDER BY i"#)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        datafusion::assert_batches_eq!(
            [
                "+-------------+",
                "| i           |",
                "+-------------+",
                "| 10.0.100.62 |",
                "| 10.1.1.1    |",
                "+-------------+"
            ],
            &first
        );

        let second = ctx
            .sql(r#"SELECT "span_attributes.v" AS v FROM flows_idx ORDER BY v"#)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        datafusion::assert_batches_eq!(
            [
                "+--------------------------------------+",
                "| v                                    |",
                "+--------------------------------------+",
                "| 00000000-0000-4000-8000-000000000001 |",
                "| 00000000-0000-4000-8000-000000000002 |",
                "+--------------------------------------+",
            ],
            &second
        );
    }

    /// TBD-31 #6 (catalog path): `timestamp` is a synthetic column, not a
    /// Quickwit field. Before the fix a filter on it was pushed verbatim and
    /// Quickwit rejected the whole query (`field does not exist: timestamp`,
    /// confirmed live); it must be pushed against the real timestamp field.
    /// The row assertion also needs the #5 fix (the column itself is populated).
    #[tokio::test]
    async fn tbd31_6_catalog_timestamp_filter_targets_real_timestamp_field() {
        let mut server = Server::new_async().await;
        let (ctx, bodies) = flows_idx_catalog_ctx(&mut server).await;

        // 1790762880 = 2026-09-30T10:08:00Z, between hit A and hit B.
        let batches = ctx
            .sql(
                r#"SELECT "span_attributes.i" AS i FROM flows_idx
                   WHERE timestamp >= to_timestamp(1790762880)"#,
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        assert_eq!(
            sent_queries(&bodies),
            vec!["span_start_timestamp_nanos:[1790762880 TO *}".to_string()]
        );
        datafusion::assert_batches_eq!(
            [
                "+----------+",
                "| i        |",
                "+----------+",
                "| 10.1.1.1 |",
                "+----------+"
            ],
            &batches
        );
    }

    // ── TBD-38 #1/#18, Q01: truncation signal on the catalog path ──

    /// `n_hits` hits of a `(ts, host)` index; `num_hits` is what Quickwit claims matched.
    fn hits_body(num_hits: u64, n_hits: usize) -> String {
        let hits: Vec<serde_json::Value> = (0..n_hits)
            .map(|i| serde_json::json!({"ts": format!("2026-09-30T10:00:{:02}Z", i % 60), "host": format!("h{i}")}))
            .collect();
        serde_json::json!({"num_hits": num_hits, "elapsed_time_micros": 1, "hits": hits})
            .to_string()
    }

    fn ts_host_schema() -> SchemaRef {
        use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
        Arc::new(Schema::new(vec![
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("UTC"))),
                true,
            ),
            Field::new("host", DataType::Utf8, true),
        ]))
    }

    /// The cap is hit (Quickwit matched 50000, returned 3): one WARN per scan
    /// with index / num_hits / returned / max_hits, and the catalog counter
    /// moves. The second scan is a search-cache hit (the mock is called once)
    /// and is signalled too, because the check sits after `search()` returns.
    #[tokio::test]
    async fn q01_catalog_truncation_warns_and_counts_including_cache_hits() {
        let mut server = Server::new_async().await;
        let search = server
            .mock("POST", "/api/v1/trunc_idx/search")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(hits_body(50_000, 3))
            .expect(1)
            .create_async()
            .await;
        let provider = QwIndexProvider::new(
            make_client(&server.url()),
            "trunc_idx".into(),
            ts_host_schema(),
        );
        let ctx = SessionContext::new();
        let before = crate::client::quality_counters().truncated_catalog_scans;

        let capture = crate::test_support::WarnCapture::start();
        for _ in 0..2 {
            provider.scan(&ctx.state(), None, &[], None).await.unwrap();
        }
        let warns = capture.matching("truncated");
        drop(capture);

        search.assert_async().await; // second scan answered from the search cache
        assert_eq!(
            warns.len(),
            2,
            "one WARN per scan (cache hit included): {warns:?}"
        );
        for w in &warns {
            for needle in [
                "index=\"trunc_idx\"",
                "path=\"catalog\"",
                "num_hits=50000",
                "returned=3",
                "max_hits=10000",
            ] {
                assert!(w.contains(needle), "missing `{needle}` in {w}");
            }
        }
        let after = crate::client::quality_counters().truncated_catalog_scans;
        assert!(
            after >= before + 2,
            "counter: before={before} after={after}"
        );
    }

    /// Every match was returned: no truncation, no WARN.
    #[tokio::test]
    async fn q01_catalog_no_warn_when_every_hit_is_returned() {
        let mut server = Server::new_async().await;
        let _search = server
            .mock("POST", "/api/v1/full_idx/search")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(hits_body(3, 3))
            .create_async()
            .await;
        let provider = QwIndexProvider::new(
            make_client(&server.url()),
            "full_idx".into(),
            ts_host_schema(),
        );
        let ctx = SessionContext::new();

        let capture = crate::test_support::WarnCapture::start();
        provider.scan(&ctx.state(), None, &[], None).await.unwrap();
        assert!(capture.matching("truncated").is_empty());
    }

    /// DataFusion only needs `limit` rows and got at least that many: the
    /// shortfall against `num_hits` is explained, so no WARN.
    #[tokio::test]
    async fn q01_catalog_no_warn_when_limit_is_already_satisfied() {
        let mut server = Server::new_async().await;
        let _search = server
            .mock("POST", "/api/v1/lim_idx/search")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(hits_body(50_000, 3))
            .create_async()
            .await;
        let provider = QwIndexProvider::new(
            make_client(&server.url()),
            "lim_idx".into(),
            ts_host_schema(),
        );
        let ctx = SessionContext::new();

        let capture = crate::test_support::WarnCapture::start();
        provider
            .scan(&ctx.state(), None, &[], Some(2))
            .await
            .unwrap();
        assert!(capture.matching("truncated").is_empty());
    }

    // ── Q17: a REAL `timestamp` field is not the timestamp-field alias ──

    /// Index `tsidx`: `timestamp_field` is `event_ts`, and the index also
    /// stores a real datetime field named `timestamp` (2 h later). Hit h1
    /// lacks the real `timestamp`. Same mapping as `$WAVE/qw/fake_qw2.py`.
    pub(crate) fn tsidx_mapping() -> String {
        serde_json::json!({"index_config": {"doc_mapping": {
            "mode": "strict",
            "timestamp_field": "event_ts",
            "field_mappings": [
                {"name": "event_ts", "type": "datetime", "fast": true},
                {"name": "timestamp", "type": "datetime", "fast": true},
                {"name": "host", "type": "text", "fast": true}
            ]
        }}})
        .to_string()
    }

    pub(crate) fn tsidx_hits() -> Vec<u8> {
        serde_json::json!({"num_hits": 2, "elapsed_time_micros": 1, "hits": [
            {"event_ts": "2026-09-30T10:00:00Z", "timestamp": "2026-09-30T12:00:00Z", "host": "h0"},
            {"event_ts": "2026-09-30T10:05:00Z", "host": "h1"}
        ]})
        .to_string()
        .into_bytes()
    }

    /// Before: `WHERE timestamp >= 11:00` was sent as `event_ts:[.. TO *}`
    /// (a real Quickwit then matches on the wrong field), and h1's missing
    /// `timestamp` was filled with its `event_ts`.
    #[tokio::test]
    async fn q17_catalog_real_timestamp_field_is_not_redirected() {
        let mut server = Server::new_async().await;
        server
            .mock("GET", "/api/v1/indexes/tsidx")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(tsidx_mapping())
            .create_async()
            .await;
        let bodies = Arc::new(std::sync::Mutex::new(Vec::new()));
        let log = bodies.clone();
        server
            .mock("POST", "/api/v1/tsidx/search")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body_from_request(move |req| {
                log.lock()
                    .unwrap()
                    .push(serde_json::from_slice(req.body().unwrap()).unwrap());
                tsidx_hits()
            })
            .create_async()
            .await;
        let client = make_client(&server.url());
        let meta = client.index_meta_for("tsidx", false).await.unwrap();
        assert!(
            !meta.timestamp_is_alias,
            "`timestamp` is a stored field here"
        );
        let ctx = SessionContext::new();
        ctx.register_table(
            "tsidx",
            Arc::new(QwIndexProvider::new_with_meta(client, "tsidx".into(), meta)),
        )
        .unwrap();

        // 1790766000 = 2026-09-30T11:00:00Z
        ctx.sql("SELECT host FROM tsidx WHERE timestamp >= to_timestamp(1790766000)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            sent_queries(&bodies),
            vec!["timestamp:[1790766000 TO *}".to_string()]
        );

        let batches = ctx
            .sql("SELECT host, timestamp FROM tsidx ORDER BY host")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        datafusion::assert_batches_eq!(
            [
                "+------+----------------------+",
                "| host | timestamp            |",
                "+------+----------------------+",
                "| h0   | 2026-09-30T12:00:00Z |",
                "| h1   |                      |",
                "+------+----------------------+",
            ],
            &batches
        );
    }
}
