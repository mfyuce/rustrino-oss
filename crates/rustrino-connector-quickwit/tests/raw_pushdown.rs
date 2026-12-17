//! `qw_raw` predicate pushdown e2e — mockito ile Quickwit'e gönderilen
//! POST body'sinin `query` alanının enriched olduğunu doğrular.
//!
//! Senaryo:
//! 1. mockito server: `/api/v1/indexes/<index>` doc-mapping + `/search`
//!    response (boş hits, count(*) yetiyor).
//! 2. `Matcher::Regex` ile body içinde Tantivy fragment kontrolü.
//! 3. Filter pushdown gerçek Quickwit query'sine girdi mi → CI guard.

use std::sync::Arc;
use std::time::Duration;

use datafusion::prelude::SessionContext;
use mockito::Matcher;
use rustrino_connector_quickwit::{QuickwitClient, QwRawTvf};

async fn build_ctx_and_server() -> (SessionContext, mockito::ServerGuard) {
    let mut server = mockito::Server::new_async().await;
    let _doc = server
        .mock("GET", "/api/v1/indexes/foo")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(
            r#"{
                "index_config": {
                    "doc_mapping": {
                        "field_mappings": [
                            {"name": "proto",  "type": "text"},
                            {"name": "dport",  "type": "u64"}
                        ]
                    }
                }
            }"#,
        )
        .expect_at_least(1)
        .create_async()
        .await;

    let qw_client = QuickwitClient::new(
        server.url(),
        Duration::from_secs(2),
        Duration::from_secs(5),
        None,
        0,
        rustrino_connector_quickwit::client::CacheBackendKind::Moka,
    )
    .expect("qw client");

    let ctx = SessionContext::new();
    ctx.register_udtf(
        "qw_raw",
        Arc::new(QwRawTvf::new(Arc::new(qw_client), None, false, None, None)),
    );
    (ctx, server)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pushdown_string_eq_filter_emits_phrase_query() {
    let (ctx, mut server) = build_ctx_and_server().await;
    // Body matcher: query alanında proto:"tcp" geçmeli. Zaman alanları
    // dinamik — yalnızca query string substring kontrolü.
    let _search = server
        .mock("POST", "/api/v1/foo/search")
        .match_body(Matcher::Regex(
            r#""query"\s*:\s*"proto:\\"tcp\\"""#.to_string(),
        ))
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"{"num_hits":0,"elapsed_time_micros":1,"hits":[]}"#)
        .expect_at_least(1)
        .create_async()
        .await;

    let df = ctx
        .sql("SELECT count(*) AS c FROM qw_raw('foo') WHERE proto = 'tcp'")
        .await
        .expect("plan");
    let _ = df.collect().await.expect("collect");
    // Mock expect_at_least(1) — düşmediyse mockito drop'ta panic eder.
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pushdown_int_eq_filter_emits_bare_number() {
    let (ctx, mut server) = build_ctx_and_server().await;
    // dport:443 — int literal, no quotes.
    let _search = server
        .mock("POST", "/api/v1/foo/search")
        .match_body(Matcher::Regex(r#""query"\s*:\s*"dport:443""#.to_string()))
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"{"num_hits":0,"elapsed_time_micros":1,"hits":[]}"#)
        .expect_at_least(1)
        .create_async()
        .await;

    let df = ctx
        .sql("SELECT count(*) FROM qw_raw('foo') WHERE dport = 443")
        .await
        .expect("plan");
    let _ = df.collect().await.expect("collect");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pushdown_combines_multiple_filters_with_and() {
    let (ctx, mut server) = build_ctx_and_server().await;
    // İki filter birden — AND ile birleşmeli. `*` default base → sadece
    // filter zinciri (parantez yok). DataFusion filter sırası
    // deterministic değil → hem `proto:"tcp" AND dport:443` hem
    // `dport:443 AND proto:"tcp"` kabul edilir.
    let _search = server
        .mock("POST", "/api/v1/foo/search")
        .match_body(Matcher::Regex(
            r#""query"\s*:\s*"(proto:\\"tcp\\" AND dport:443|dport:443 AND proto:\\"tcp\\")""#
                .to_string(),
        ))
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"{"num_hits":0,"elapsed_time_micros":1,"hits":[]}"#)
        .expect_at_least(1)
        .create_async()
        .await;

    let df = ctx
        .sql("SELECT count(*) FROM qw_raw('foo') WHERE proto = 'tcp' AND dport = 443")
        .await
        .expect("plan");
    let _ = df.collect().await.expect("collect");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pushdown_in_list_emits_or_group() {
    // SQL `WHERE proto IN ('tcp', 'udp')` — DataFusion 53 küçük IN
    // listelerini OR zincirine rewrite ediyor (3'ün altında); ya da
    // direkt InList tutuyor (3+). Test: 3 değerli liste → InList path
    // veya OR chain — her iki çıktı da `(proto:"tcp" OR ...)` formatı.
    let (ctx, mut server) = build_ctx_and_server().await;
    let _search = server
        .mock("POST", "/api/v1/foo/search")
        .match_body(Matcher::Regex(
            r#""query"\s*:\s*"\(proto:\\"tcp\\" OR proto:\\"udp\\" OR proto:\\"icmp\\"\)""#
                .to_string(),
        ))
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"{"num_hits":0,"elapsed_time_micros":1,"hits":[]}"#)
        .expect_at_least(1)
        .create_async()
        .await;

    let df = ctx
        .sql("SELECT count(*) FROM qw_raw('foo') WHERE proto IN ('tcp', 'udp', 'icmp')")
        .await
        .expect("plan");
    let _ = df.collect().await.expect("collect");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pushdown_preserves_user_query_with_parentheses() {
    let (ctx, mut server) = build_ctx_and_server().await;
    // Kullanıcı `query` arg'ı verdiyse → ({base}) AND filter.
    let _search = server
        .mock("POST", "/api/v1/foo/search")
        .match_body(Matcher::Regex(
            r#""query"\s*:\s*"\(dst:1.2.3.4\) AND proto:\\"tcp\\"""#.to_string(),
        ))
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"{"num_hits":0,"elapsed_time_micros":1,"hits":[]}"#)
        .expect_at_least(1)
        .create_async()
        .await;

    let df = ctx
        .sql("SELECT count(*) FROM qw_raw('foo', 'dst:1.2.3.4') WHERE proto = 'tcp'")
        .await
        .expect("plan");
    let _ = df.collect().await.expect("collect");
}

// ── TBD-31 #5 / #6 regression tests: `qw_raw(...)` over a nested-JSON index ──
//
// `flows_idx`-shaped index: lenient mode, a `json`-typed `span_attributes` whose
// sub-fields are discovered by sampling (so the base schema declares
// `span_attributes.i`/`.v`/`.t`, typed from the sampled values), and a
// `timestamp_field` (so the base schema also declares the synthetic
// `timestamp` column). The search mock answers every request, schema-discovery
// sampling included, with the same two nested hits and records each request
// body. It does not evaluate queries: row assertions check what DataFusion
// returns (including its re-applied `Inexact` filter), `data_queries` checks
// what was actually sent to Quickwit.
// Hit A: 2026-09-30T10:07:17Z (epoch 1790762837); hit B: 10:09:17Z (1790762957).

type BodyLog = std::sync::Arc<std::sync::Mutex<Vec<serde_json::Value>>>;

/// `qw_raw` time-window arguments covering both hits.
const FLOWS3_WINDOW: &str = "1790762800, 1790763000";

async fn build_flows_idx_ctx_and_server() -> (SessionContext, mockito::ServerGuard, BodyLog) {
    let mut server = mockito::Server::new_async().await;
    let _doc = server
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
    let bodies: BodyLog = Default::default();
    let log = bodies.clone();
    let _search = server
        .mock("POST", "/api/v1/flows_idx/search")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body_from_request(move |req| {
            let body = serde_json::from_slice(req.body().expect("request body"))
                .expect("search request body is JSON");
            log.lock().unwrap().push(body);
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
            .into_bytes()
        })
        .create_async()
        .await;

    let qw_client = QuickwitClient::new(
        server.url(),
        Duration::from_secs(2),
        Duration::from_secs(5),
        None,
        0,
        rustrino_connector_quickwit::client::CacheBackendKind::Moka,
    )
    .expect("qw client");
    let ctx = SessionContext::new();
    ctx.register_udtf(
        "qw_raw",
        Arc::new(QwRawTvf::new(Arc::new(qw_client), None, false, None, None)),
    );
    (ctx, server, bodies)
}

/// The `query` of every data request (`qw_raw` data requests carry
/// `start_timestamp`; schema-discovery sampling requests do not).
fn data_queries(bodies: &BodyLog) -> Vec<String> {
    bodies
        .lock()
        .unwrap()
        .iter()
        .filter(|b| b.get("start_timestamp").is_some())
        .map(|b| b["query"].as_str().unwrap_or("<no query>").to_string())
        .collect()
}

async fn collect_sql(
    ctx: &SessionContext,
    sql: &str,
) -> Vec<datafusion::arrow::record_batch::RecordBatch> {
    ctx.sql(sql)
        .await
        .expect("plan")
        .collect()
        .await
        .expect("collect")
}

/// TBD-31 #6: a `columns` hint names its column after the leaf (`i` for
/// `span_attributes.i`). Before the fix a filter on it was pushed as `i:...`,
/// and real Quickwit rejected the whole query (`field does not exist: i`,
/// confirmed live).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tbd31_6_hint_alias_eq_is_pushed_as_real_field_path() {
    let (ctx, _server, bodies) = build_flows_idx_ctx_and_server().await;
    let batches = collect_sql(
        &ctx,
        &format!(
            "SELECT i, v FROM qw_raw('flows_idx', '*', 100, {FLOWS3_WINDOW}, false, true, \
             'span_attributes.i,span_attributes.v') WHERE i = '10.1.1.1'"
        ),
    )
    .await;

    assert_eq!(
        data_queries(&bodies),
        vec![r#"span_attributes.i:"10.1.1.1""#.to_string()]
    );
    datafusion::assert_batches_eq!(
        [
            "+----------+--------------------------------------+",
            "| i        | v                                    |",
            "+----------+--------------------------------------+",
            "| 10.1.1.1 | 00000000-0000-4000-8000-000000000002 |",
            "+----------+--------------------------------------+",
        ],
        &batches
    );
}

/// TBD-31 #6, the shape `a flow dashboard` needed: the hint column renamed inside
/// a CTE and filtered with `LIKE`. DataFusion pushes the filter down to the
/// scan in terms of the scan's own column (`i`), so SQL-level renames never
/// mattered; the provider has to map `i` back to `span_attributes.i`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tbd31_6_renamed_cte_like_on_hint_alias_is_pushed_as_real_field_path() {
    let (ctx, _server, bodies) = build_flows_idx_ctx_and_server().await;
    let batches = collect_sql(
        &ctx,
        &format!(
            "WITH f AS (SELECT i AS src_ip, v AS flow_id \
                        FROM qw_raw('flows_idx', '*', 100, {FLOWS3_WINDOW}, false, true, \
                                    'span_attributes.i,span_attributes.v')) \
             SELECT src_ip, flow_id FROM f WHERE src_ip LIKE '10.1%'"
        ),
    )
    .await;

    assert_eq!(
        data_queries(&bodies),
        vec!["span_attributes.i:10.1*".to_string()]
    );
    datafusion::assert_batches_eq!(
        [
            "+----------+--------------------------------------+",
            "| src_ip   | flow_id                              |",
            "+----------+--------------------------------------+",
            "| 10.1.1.1 | 00000000-0000-4000-8000-000000000002 |",
            "+----------+--------------------------------------+",
        ],
        &batches
    );
}

/// TBD-31 #6: hint columns are always Utf8 in SQL, but `span_attributes.t` is
/// numeric in the index. A Quickwit prefix query on a numeric JSON value
/// matches nothing (confirmed live: `span_attributes.t:26*` -> 0 hits while
/// `span_attributes.t:265` -> 112), so pushing this `LIKE` would silently lose
/// rows. It must not be pushed; DataFusion's re-applied filter still does the
/// filtering.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tbd31_6_like_on_non_text_field_is_not_pushed() {
    let (ctx, _server, bodies) = build_flows_idx_ctx_and_server().await;
    let batches = collect_sql(
        &ctx,
        &format!(
            "SELECT i, t FROM qw_raw('flows_idx', '*', 100, {FLOWS3_WINDOW}, false, true, \
             'span_attributes.i,span_attributes.t') WHERE t LIKE '44%'"
        ),
    )
    .await;

    assert_eq!(data_queries(&bodies), vec!["*".to_string()]);
    datafusion::assert_batches_eq!(
        [
            "+-------------+-----+",
            "| i           | t   |",
            "+-------------+-----+",
            "| 10.0.100.62 | 443 |",
            "+-------------+-----+",
        ],
        &batches
    );
}

/// TBD-31 #6: `timestamp` is a synthetic column, not a Quickwit field. Before
/// the fix a filter on it was pushed verbatim and real Quickwit rejected the
/// query (`field does not exist: timestamp`, confirmed live).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tbd31_6_timestamp_filter_targets_real_timestamp_field() {
    let (ctx, _server, bodies) = build_flows_idx_ctx_and_server().await;
    // 1790762880 = 2026-09-30T10:08:00Z, between hit A and hit B.
    let batches = collect_sql(
        &ctx,
        &format!(
            "SELECT i FROM qw_raw('flows_idx', '*', 100, {FLOWS3_WINDOW}, false, true, 'span_attributes.i') \
             WHERE timestamp >= to_timestamp(1790762880)"
        ),
    )
    .await;

    assert_eq!(
        data_queries(&bodies),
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

/// TBD-31 #5 in the `qw_raw` path: the base schema declares the sampled
/// `span_attributes.X` columns, but before the fix only `columns`-hint columns
/// were flattened, so the dotted ones were always NULL (confirmed live on
/// `flows_idx`: `"span_attributes.i"` NULL while hint column `i` had values).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tbd31_5_dotted_base_schema_columns_are_materialized() {
    let (ctx, _server, _bodies) = build_flows_idx_ctx_and_server().await;

    // No `columns` hint at all.
    let batches = collect_sql(
        &ctx,
        &format!(
            r#"SELECT "span_attributes.i" AS i, "span_attributes.t" AS t
               FROM qw_raw('flows_idx', '*', 100, {FLOWS3_WINDOW}) ORDER BY i"#
        ),
    )
    .await;
    datafusion::assert_batches_eq!(
        [
            "+-------------+-----+",
            "| i           | t   |",
            "+-------------+-----+",
            "| 10.0.100.62 | 443 |",
            "| 10.1.1.1    | 53  |",
            "+-------------+-----+",
        ],
        &batches
    );
    // Sampled JSON number keeps its declared numeric type.
    assert_eq!(
        batches[0]
            .schema()
            .field_with_name("t")
            .unwrap()
            .data_type(),
        &datafusion::arrow::datatypes::DataType::Int64
    );

    // Hint column and the dotted column for the same field, side by side.
    let batches = collect_sql(
        &ctx,
        &format!(
            r#"SELECT i AS hint_i, "span_attributes.i" AS dotted_i
               FROM qw_raw('flows_idx', '*', 100, {FLOWS3_WINDOW}, false, true, 'span_attributes.i')
               ORDER BY hint_i"#
        ),
    )
    .await;
    datafusion::assert_batches_eq!(
        [
            "+-------------+-------------+",
            "| hint_i      | dotted_i    |",
            "+-------------+-------------+",
            "| 10.0.100.62 | 10.0.100.62 |",
            "| 10.1.1.1    | 10.1.1.1    |",
            "+-------------+-------------+",
        ],
        &batches
    );
}

/// TBD-39: a malformed Jinja-style tag in the query-string argument used to
/// panic inside `evaluate_jinja_conditionals` (`tag[9..tag.len() - 2]` on
/// `{%elseif%}` is the inverted range `9..8`). The release profile is
/// `panic = "abort"`, so one `qw_raw(...)` call from any client killed the whole
/// server. The first branch is deliberately false: branches are only parsed
/// until the first true one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn malformed_jinja_tag_in_query_string_does_not_panic() {
    let (ctx, mut server) = build_ctx_and_server().await;
    let search = server
        .mock("POST", "/api/v1/foo/search")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"{"num_hits":0,"elapsed_time_micros":1,"hits":[]}"#)
        .expect_at_least(1)
        .create_async()
        .await;

    let df = ctx
        .sql("SELECT count(*) AS c FROM qw_raw('foo', '{% if a != a %}x{%elseif%}y{% endif %}')")
        .await
        .expect("plan");
    let _ = df.collect().await.expect("collect");
    search.assert_async().await;
}
