#![allow(clippy::too_many_arguments)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use datafusion::arrow::datatypes::{DataType, Schema, TimeUnit};
use deadpool_redis::{Pool as RedisPool, Runtime};
use moka::future::Cache;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tracing::{debug, warn};

use crate::doc_mapping::{is_dynamic_mode, parse_index_meta, IndexMeta};

pub static CACHE_HITS: AtomicU64 = AtomicU64::new(0);
pub static CACHE_MISSES: AtomicU64 = AtomicU64::new(0);

pub fn cache_stats() -> (u64, u64) {
    (
        CACHE_HITS.load(Ordering::Relaxed),
        CACHE_MISSES.load(Ordering::Relaxed),
    )
}

// ── Result-quality signals ────────────────────────────────────────────────
//
// Counters for results that are silently incomplete or silently rewritten.
// None of them changes a result: each one makes an existing behaviour
// visible (one WARN line per event + a counter read by `quality_counters()`
// for `/metrics`).

/// TBD-38 #1/#18, Q01: catalog (`qw.default."<index>"`) scans whose Quickwit
/// `num_hits` exceeded the hits returned (the implicit 10k cap), where no
/// DataFusion `limit` explains the shortfall.
static QW_TRUNCATED_CATALOG_SCANS: AtomicU64 = AtomicU64::new(0);
/// The same for `qw_raw` scans (there the cap is the user's `max_hits` argument).
static QW_TRUNCATED_RAW_SCANS: AtomicU64 = AtomicU64::new(0);
/// Q02: `qw_agg` / aggregation-pushdown scans whose response reported a terms
/// aggregation with `sum_other_doc_count > 0` (buckets beyond `size` dropped).
static QW_TERMS_SUM_OTHER_SCANS: AtomicU64 = AtomicU64::new(0);
/// Q15: `histogram.interval` values rewritten by `adjust_histogram_intervals`.
static QW_HISTOGRAM_INTERVAL_REWRITES: AtomicU64 = AtomicU64::new(0);

/// Fields to add to an index schema even when no sampled hit carries them.
/// `RUSTRINO_QW_FALLBACK_FIELDS` holds JSON: `{"<index>": {"<field>": "utf8|float64|int64"}}`.
fn fallback_fields(index: &str) -> &'static [(String, datafusion::arrow::datatypes::DataType)] {
    use datafusion::arrow::datatypes::DataType;
    use std::collections::{BTreeMap, HashMap};
    type Fields = Vec<(String, DataType)>;
    static MAP: std::sync::OnceLock<HashMap<String, Fields>> = std::sync::OnceLock::new();
    let map = MAP.get_or_init(|| {
        let Ok(raw) = std::env::var("RUSTRINO_QW_FALLBACK_FIELDS") else {
            return HashMap::new();
        };
        match serde_json::from_str::<HashMap<String, BTreeMap<String, String>>>(&raw) {
            Ok(m) => m
                .into_iter()
                .map(|(idx, f)| {
                    let typed = |(n, t): (String, String)| match t.as_str() {
                        "float64" => (n, DataType::Float64),
                        "int64" => (n, DataType::Int64),
                        _ => (n, DataType::Utf8),
                    };
                    (idx, f.into_iter().map(typed).collect())
                })
                .collect(),
            Err(e) => {
                tracing::warn!("RUSTRINO_QW_FALLBACK_FIELDS ignored: {e}");
                HashMap::new()
            }
        }
    });
    map.get(index).map(Vec::as_slice).unwrap_or(&[])
}

/// How often one (signal, index) pair may write its WARN line. The counters
/// always count; only the log line is limited. A dashboard repeats the same
/// panel queries every few seconds, and the explicit top-N shape
/// (`qw_terms(.., 'size=N')`) truncates by design, so an unlimited WARN per
/// scan would flood the log without adding information.
#[cfg(not(test))]
const WARN_INTERVAL_MS: u64 = 60_000;
/// Unit tests assert on individual WARN events, so they are not limited.
#[cfg(test)]
const WARN_INTERVAL_MS: u64 = 0;

static WARN_LAST_MS: LazyLock<Mutex<HashMap<String, u64>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
static WARN_CLOCK: LazyLock<Instant> = LazyLock::new(Instant::now);

/// Pure rate-limit decision (the clock is passed in so it can be tested):
/// `true` when `key` has not logged within `interval_ms`; records `now_ms`
/// when it returns `true`. The map stays small (keys are signal x index), and
/// is cleared rather than grown without bound.
fn warn_due(last: &mut HashMap<String, u64>, key: &str, now_ms: u64, interval_ms: u64) -> bool {
    match last.get(key) {
        Some(prev) if now_ms.saturating_sub(*prev) < interval_ms => false,
        _ => {
            if last.len() >= 1024 && !last.contains_key(key) {
                last.clear();
            }
            last.insert(key.to_string(), now_ms);
            true
        }
    }
}

fn warn_allowed(key: &str) -> bool {
    let now_ms = u64::try_from(WARN_CLOCK.elapsed().as_millis()).unwrap_or(u64::MAX);
    let mut last = WARN_LAST_MS.lock().unwrap_or_else(PoisonError::into_inner);
    warn_due(&mut last, key, now_ms, WARN_INTERVAL_MS)
}

/// Snapshot of the result-quality counters (all monotonic, process-wide).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct QualityCounters {
    /// Catalog scans truncated below `num_hits` (TBD-38 #1/#18, Q01).
    pub truncated_catalog_scans: u64,
    /// `qw_raw` scans truncated below `num_hits` (cap = the `max_hits` argument).
    pub truncated_raw_scans: u64,
    /// Aggregation scans with a terms `sum_other_doc_count > 0` (Q02).
    pub terms_sum_other_scans: u64,
    /// Histogram intervals rewritten before sending (Q15).
    pub histogram_interval_rewrites: u64,
    /// Integer values above `i64::MAX` returned as NULL (Q19).
    pub u64_overflow_nulled_values: u64,
    /// Process-wide, all connectors: non-null values a `strict=false` schema
    /// align cast turned into NULL (grok #25, `rustrino_core::align`).
    pub align_cast_nulled_values: u64,
}

/// Result-quality counters for `/metrics` (see [`QualityCounters`]).
pub fn quality_counters() -> QualityCounters {
    QualityCounters {
        truncated_catalog_scans: QW_TRUNCATED_CATALOG_SCANS.load(Ordering::Relaxed),
        truncated_raw_scans: QW_TRUNCATED_RAW_SCANS.load(Ordering::Relaxed),
        terms_sum_other_scans: QW_TERMS_SUM_OTHER_SCANS.load(Ordering::Relaxed),
        histogram_interval_rewrites: QW_HISTOGRAM_INTERVAL_REWRITES.load(Ordering::Relaxed),
        u64_overflow_nulled_values: crate::schema::U64_OVERFLOW_NULLED.load(Ordering::Relaxed),
        align_cast_nulled_values: rustrino_core::align::cast_nulled_values_total(),
    }
}

/// Which provider a hit-returning scan came from (labels the truncation signal).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ScanPath {
    /// `qw.default."<index>"` (`QwIndexProvider`, implicit 10k cap).
    Catalog,
    /// `qw_raw(...)` (`QwRawProvider`, cap = the `max_hits` argument).
    Raw,
}

/// TBD-38 #1/#18, Q01: signal a Quickwit result that is shorter than what
/// matched. Call it right after `search()` returns, so cache hits count too.
///
/// A shortfall is "explained" (no signal) when DataFusion pushed a `limit`
/// into the scan and at least `limit` hits came back: the query never needed
/// more. Returns whether the signal fired.
pub(crate) fn note_truncation(
    path: ScanPath,
    index: &str,
    resp: &QuickwitSearchResponse,
    max_hits: u64,
    limit: Option<usize>,
) -> bool {
    let returned = resp.hits.len();
    let returned_u64 = u64::try_from(returned).unwrap_or(u64::MAX);
    let truncated = resp.num_hits > returned_u64 && limit.is_none_or(|l| l > returned);
    if !truncated {
        return false;
    }
    let (counter, path_name) = match path {
        ScanPath::Catalog => (&QW_TRUNCATED_CATALOG_SCANS, "catalog"),
        ScanPath::Raw => (&QW_TRUNCATED_RAW_SCANS, "qw_raw"),
    };
    counter.fetch_add(1, Ordering::Relaxed);
    if warn_allowed(&format!("truncated:{path_name}:{index}")) {
        warn!(
            index,
            path = path_name,
            num_hits = resp.num_hits,
            returned,
            max_hits,
            "Quickwit result truncated: fewer hits returned than matched, SQL sees a sample"
        );
    }
    true
}

/// Q02: signal a terms aggregation that dropped buckets beyond its `size`
/// (`sum_other_doc_count > 0` anywhere in the response). One WARN per scan,
/// naming the agg ids, however many parent buckets report it. Returns
/// whether the signal fired.
pub(crate) fn note_terms_truncation(index: &str, aggregations: Option<&Value>, dsl: &str) -> bool {
    /// Recursion depth is bounded by `serde_json`'s 128-level parse limit:
    /// every response reaching here was deserialized from bytes.
    fn walk(v: &Value, agg_id: Option<&str>, out: &mut std::collections::BTreeMap<String, u64>) {
        match v {
            Value::Object(map) => {
                if let (Some(id), Some(n)) = (
                    agg_id,
                    map.get("sum_other_doc_count").and_then(Value::as_u64),
                ) {
                    if n > 0 {
                        let total = out.entry(id.to_string()).or_insert(0);
                        *total = total.saturating_add(n);
                    }
                }
                for (key, child) in map {
                    walk(child, Some(key), out);
                }
            }
            Value::Array(items) => {
                for item in items {
                    walk(item, None, out);
                }
            }
            _ => {}
        }
    }
    let Some(aggs) = aggregations else {
        return false;
    };
    let mut truncated = std::collections::BTreeMap::new();
    walk(aggs, None, &mut truncated);
    if truncated.is_empty() {
        return false;
    }
    QW_TERMS_SUM_OTHER_SCANS.fetch_add(1, Ordering::Relaxed);
    let ids = truncated
        .keys()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join(",");
    let total = truncated
        .values()
        .fold(0u64, |acc, n| acc.saturating_add(*n));
    // Explicit top-N (`qw_terms(.., 'size=N')`) truncates by design and repeats on
    // every panel refresh: the counter counts every scan, the log line is limited.
    if warn_allowed(&format!("terms:{index}")) {
        let dsl_clipped = clip_chars(dsl, 300);
        warn!(
            index,
            truncated_aggs = ids.as_str(),
            sum_other_doc_count = total,
            dsl = dsl_clipped.as_ref(),
            "Quickwit terms aggregation dropped buckets beyond `size` (sum_other_doc_count > 0)"
        );
    }
    true
}

#[cfg(test)]
mod warn_limit_tests {
    use super::warn_due;
    use std::collections::HashMap;

    #[test]
    fn warn_is_limited_per_key_and_interval() {
        let mut last = HashMap::new();
        assert!(
            warn_due(&mut last, "terms:a", 0, 60_000),
            "first event logs"
        );
        assert!(
            !warn_due(&mut last, "terms:a", 1_000, 60_000),
            "repeat inside the interval is suppressed"
        );
        assert!(!warn_due(&mut last, "terms:a", 59_999, 60_000));
        assert!(
            warn_due(&mut last, "terms:a", 61_000, 60_000),
            "logs again once the interval has passed"
        );
        assert!(
            warn_due(&mut last, "terms:b", 61_001, 60_000),
            "another key is independent"
        );
        assert!(
            warn_due(&mut last, "terms:a", 61_002, 0),
            "interval 0 never limits"
        );
    }

    #[test]
    fn warn_map_stays_bounded() {
        let mut last = HashMap::new();
        for i in 0..5_000u64 {
            assert!(warn_due(&mut last, &format!("k{i}"), i, 60_000));
            assert!(last.len() <= 1024, "map must never grow past its bound");
        }
    }
}

/// `s` cut to at most `max_chars` characters (char-boundary safe), `…` appended if cut.
fn clip_chars(s: &str, max_chars: usize) -> std::borrow::Cow<'_, str> {
    match s.char_indices().nth(max_chars) {
        Some((cut, _)) => std::borrow::Cow::Owned(format!("{}…", &s[..cut])),
        None => std::borrow::Cow::Borrowed(s),
    }
}

/// Startup'ta seçilen cache backend'i — `/metrics` için.
static CACHE_BACKEND_NAME: std::sync::OnceLock<String> = std::sync::OnceLock::new();
pub fn set_cache_backend_name(name: &str) {
    let _ = CACHE_BACKEND_NAME.set(name.to_string());
}
pub fn cache_backend_name() -> &'static str {
    CACHE_BACKEND_NAME
        .get()
        .map(|s| s.as_str())
        .unwrap_or("moka")
}

/// Redis pool referansı — `/metrics` için pool stats.
static REDIS_POOL_REF: std::sync::OnceLock<Arc<RedisPool>> = std::sync::OnceLock::new();

/// Redis pool durumu: `Some((size, available, waiting))`, Redis yoksa `None`.
pub fn redis_pool_status() -> Option<(usize, usize, usize)> {
    REDIS_POOL_REF.get().map(|pool| {
        let s = pool.status();
        (s.size, s.available, s.waiting)
    })
}

/// Moka cache referansı — `entry_count()` + `max_capacity()` için.
/// `Cache::clone()` underlying Arc'ı paylaşır; aynı cache'e bakıyoruz.
static MOKA_CACHE_REF: std::sync::OnceLock<Cache<SearchCacheKey, Arc<QuickwitSearchResponse>>> =
    std::sync::OnceLock::new();

/// Cache TTL (saniye, 0 = kapalı). Startup'ta set edilir.
static CACHE_TTL_SECS: AtomicU64 = AtomicU64::new(0);

pub fn set_cache_ttl_secs(secs: u64) {
    CACHE_TTL_SECS.store(secs, Ordering::Relaxed);
}

pub fn cache_ttl_secs() -> u64 {
    CACHE_TTL_SECS.load(Ordering::Relaxed)
}

/// Moka cache istatistikleri: `Some((entries, capacity))`, moka yoksa `None`.
pub fn moka_cache_stats() -> Option<(u64, u64)> {
    MOKA_CACHE_REF.get().map(|c| {
        let entries = c.entry_count();
        let cap = c.policy().max_capacity().unwrap_or(0);
        (entries, cap)
    })
}

// ── Config-time backend seçimi ────────────────────────────────────────────

/// `RUSTRINO_CACHE_BACKEND` env var değerinden oluşturulan seçenek.
/// `connector.rs`'te okunur, `QuickwitClient::new()`'e geçirilir.
#[derive(Debug)]
pub enum CacheBackendKind {
    Moka,
    Redis {
        url: String,
        pool_size: usize, // RUSTRINO_REDIS_POOL_SIZE, default 10 (Trino maxTotal)
        min_idle: usize,  // RUSTRINO_REDIS_MIN_IDLE, default 0 (startup pre-warm)
    },
}

// ── Runtime backend ───────────────────────────────────────────────────────

enum SearchCacheBackend {
    Moka(Cache<SearchCacheKey, Arc<QuickwitSearchResponse>>),
    Redis {
        pool: Arc<RedisPool>, // Arc: hem SearchCacheBackend hem REDIS_POOL_REF paylaşır
        ttl_secs: u64,
        /// Q16: the Quickwit base URL this client talks to. Redis is shared
        /// between processes, so it is part of every key (a Moka cache is
        /// per client and needs no namespace).
        base_url: String,
    },
}

impl SearchCacheBackend {
    async fn get(&self, key: &SearchCacheKey) -> Option<Arc<QuickwitSearchResponse>> {
        match self {
            SearchCacheBackend::Moka(cache) => cache.get(key).await,
            SearchCacheBackend::Redis { pool, base_url, .. } => {
                let mut conn = pool.get().await.ok()?;
                let rkey = redis_key(base_url, &key.0, &key.1, key.2, &key.3);
                let bytes: Option<Vec<u8>> = redis::cmd("GET")
                    .arg(&rkey)
                    .query_async(&mut *conn)
                    .await
                    .ok()?;
                let bytes = bytes?;
                let resp: QuickwitSearchResponse = serde_json::from_slice(&bytes).ok()?;
                Some(Arc::new(resp))
            }
        }
    }

    async fn insert(&self, key: SearchCacheKey, val: Arc<QuickwitSearchResponse>) {
        match self {
            SearchCacheBackend::Moka(cache) => {
                cache.insert(key, val).await;
            }
            SearchCacheBackend::Redis {
                pool,
                ttl_secs,
                base_url,
            } => {
                let Ok(mut conn) = pool.get().await else {
                    warn!("Redis pool'dan bağlantı alınamadı, cache fill atlandı");
                    return;
                };
                let rkey = redis_key(base_url, &key.0, &key.1, key.2, &key.3);
                let Ok(bytes) = serde_json::to_vec(&*val) else {
                    return;
                };
                let res: std::result::Result<(), _> = redis::cmd("SETEX")
                    .arg(&rkey)
                    .arg(*ttl_secs)
                    .arg(bytes)
                    .query_async(&mut *conn)
                    .await;
                if let Err(e) = res {
                    warn!(key = %rkey, "Redis SETEX hata: {e}");
                }
            }
        }
    }
}

// Redis key: (base_url, index, body_json, compat, columns_hint)
// H-7 & H-8: SHA-256 hash collision prevention and extra parameter tracking.
// Q16: Redis may be shared by deployments that talk to different Quickwit
// clusters, so the (normalized) base URL is part of the key. It goes first,
// length-prefixed, so no character inside it can shift a component boundary.
fn redis_key(
    base_url: &str,
    index: &str,
    body_json: &str,
    compat: bool,
    columns_hint: &str,
) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update((base_url.len() as u64).to_le_bytes());
    hasher.update(base_url.as_bytes());
    hasher.update(index.as_bytes());
    hasher.update(b"|");
    hasher.update(body_json.as_bytes());
    hasher.update(b"|");
    hasher.update([compat as u8]);
    hasher.update(b"|");
    hasher.update(columns_hint.as_bytes());
    let result = hasher.finalize();
    let mut hex_str = String::with_capacity(12 + 64);
    hex_str.push_str("rustrino:qw:");
    for b in result {
        use std::fmt::Write;
        let _ = write!(hex_str, "{b:02x}");
    }
    hex_str
}

/// R07a-2: tek bir JSON değerinden Arrow tipi çıkar (nested sub-field discovery).
fn infer_json_dt(v: &Value) -> datafusion::arrow::datatypes::DataType {
    use datafusion::arrow::datatypes::DataType;
    match v {
        Value::Bool(_) => DataType::Boolean,
        Value::Number(n) => {
            if n.as_i64().is_some() || n.as_u64().is_some() {
                DataType::Int64
            } else {
                DataType::Float64
            }
        }
        _ => DataType::Utf8,
    }
}

/// R07a-3: bir nested kolonun örneklerdeki tip sayımlarından nihai tipi seç.
/// **Majority-vote, eşitlikte numeric tercih** — böylece çoğunlukla sayısal ama
/// ara sıra string/boş olan alanlar Utf8'e genişleyip `sum`'ı kırmaz (Quickwit
/// numeric sub-field'ı aggregate eder; string değerleri yok sayılır). Sadece
/// sayısal görülürse Float64 (varsa) / Int64.
fn resolve_dt(
    counts: &std::collections::HashMap<datafusion::arrow::datatypes::DataType, usize>,
) -> datafusion::arrow::datatypes::DataType {
    use datafusion::arrow::datatypes::DataType;
    let c = |dt: &DataType| counts.get(dt).copied().unwrap_or(0);
    let numeric = c(&DataType::Int64) + c(&DataType::Float64);
    let utf8 = c(&DataType::Utf8);
    let boolean = c(&DataType::Boolean);
    if numeric > 0 && numeric >= utf8 && numeric >= boolean {
        if c(&DataType::Float64) > 0 {
            DataType::Float64
        } else {
            DataType::Int64
        }
    } else if utf8 >= boolean {
        DataType::Utf8
    } else {
        DataType::Boolean
    }
}

// ── QuickwitClient ────────────────────────────────────────────────────────

#[derive(Clone, Debug)]
pub struct QuickwitClient {
    base_url: String,
    http: Client,
    search_backend: Option<Arc<SearchCacheBackend>>,
    /// Index-meta cache (index sayısı kadar küçük): schema + fast-fields +
    /// timestamp_field. Her iki backend'de in-process moka.
    schema_cache: Option<Cache<SchemaCacheKey, Arc<IndexMeta>>>,
}

// Debug için yeterli; derive ile Clone sorun çıkarırdı (OnceCell).
impl std::fmt::Debug for SearchCacheBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SearchCacheBackend::Moka(_) => write!(f, "SearchCacheBackend::Moka"),
            SearchCacheBackend::Redis { ttl_secs, .. } => {
                write!(f, "SearchCacheBackend::Redis(ttl={ttl_secs}s)")
            }
        }
    }
}

// (index, body_json, compat, columns_hint)
type SearchCacheKey = (String, String, bool, String);
type SchemaCacheKey = (String, bool);

/// Extra time slices (and hits per slice) of the nested sub-field sampling for an
/// index with more documents than the first sample returned.
const NESTED_SLICES: u64 = 4;
const NESTED_SLICE_HITS: u64 = 1000;

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct QuickwitSearchResponse {
    #[serde(default)]
    pub num_hits: u64,
    #[serde(default)]
    pub elapsed_time_micros: u64,
    /// Eşleşen belgeler — her biri `_source` JSON nesnesi.
    #[serde(default)]
    pub hits: Vec<Value>,
    /// Aggregations — flatten edilmemiş ham JSON.
    #[serde(default)]
    pub aggregations: Option<Value>,
}

impl QuickwitClient {
    /// `cache_ttl` `None` / zero → cache devre dışı.
    /// `cache_backend`: `CacheBackendKind::Moka` (default) veya `Redis(url)`.
    pub fn new(
        base_url: impl Into<String>,
        connect_timeout: Duration,
        read_timeout: Duration,
        cache_ttl: Option<Duration>,
        cache_capacity: u64,
        cache_backend: CacheBackendKind,
    ) -> Result<Self> {
        let base_url = base_url.into().trim_end_matches('/').to_string();
        let http = Client::builder()
            .connect_timeout(connect_timeout)
            .timeout(read_timeout)
            .user_agent(concat!("rustrino/", env!("CARGO_PKG_VERSION")))
            .build()
            .context("reqwest client build")?;

        let (search_backend, schema_cache) = match cache_ttl {
            Some(ttl) if !ttl.is_zero() => {
                let cap = if cache_capacity == 0 {
                    1024
                } else {
                    cache_capacity
                };
                let ttl_secs = ttl.as_secs().max(1);
                set_cache_ttl_secs(ttl_secs);

                let backend = match cache_backend {
                    CacheBackendKind::Moka => {
                        set_cache_backend_name("moka");
                        let cache = Cache::builder().time_to_live(ttl).max_capacity(cap).build();
                        // Clone Arc'ı paylaşır; metrics için entry_count() buradan okunur.
                        let _ = MOKA_CACHE_REF.set(cache.clone());
                        SearchCacheBackend::Moka(cache)
                    }
                    CacheBackendKind::Redis {
                        url,
                        pool_size,
                        min_idle,
                    } => {
                        set_cache_backend_name("redis");
                        let pool_size = pool_size.max(1);
                        let mut cfg = deadpool_redis::Config::from_url(&url);
                        cfg.pool = Some(deadpool_redis::PoolConfig {
                            max_size: pool_size,
                            ..Default::default()
                        });
                        let pool = Arc::new(
                            cfg.create_pool(Some(Runtime::Tokio1))
                                .with_context(|| format!("Redis pool oluşturma: {url}"))?,
                        );
                        let _ = REDIS_POOL_REF.set(pool.clone());
                        // Pre-warm min_idle connections so they're immediately available.
                        // Each get() borrows a connection; dropping it returns it to the pool.
                        let warm = min_idle.min(pool_size);
                        for _ in 0..warm {
                            let p = pool.clone();
                            tokio::spawn(async move { drop(p.get().await) });
                        }
                        if warm > 0 {
                            debug!("Redis pool: spawned {warm} pre-warm tasks");
                        }
                        SearchCacheBackend::Redis {
                            pool,
                            ttl_secs,
                            base_url: base_url.clone(),
                        }
                    }
                };

                let schema = Cache::builder().time_to_live(ttl).max_capacity(64).build();
                (Some(Arc::new(backend)), Some(schema))
            }
            _ => {
                set_cache_backend_name("disabled");
                (None, None)
            }
        };

        Ok(Self {
            base_url,
            http,
            search_backend,
            schema_cache,
        })
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    pub async fn search(
        &self,
        index: &str,
        body: &Value,
        use_cache: bool,
        compat: bool,
        columns_hint: &str,
        flatten_columns: &[(String, String, String)],
        timestamp_field: Option<&str>,
    ) -> Result<Arc<QuickwitSearchResponse>> {
        let mut body = body.clone();
        if let Some(query_val) = body.get_mut("query") {
            if let Some(q_str) = query_val.as_str() {
                let cleaned = crate::raw_provider::clean_empty_query_fields(q_str);
                *query_val = Value::String(cleaned.into_owned());
            }
        }

        // Dynamically adjust histogram intervals if they would exceed Tantivy bucket limits
        adjust_histogram_intervals(&mut body);

        // Build the cache key only when caching is actually active
        let cache_key: Option<SearchCacheKey> = if use_cache && self.search_backend.is_some() {
            Some((
                index.to_string(),
                serde_json::to_string(&body)?,
                compat,
                columns_hint.to_string(),
            ))
        } else {
            None
        };

        if let Some(ref key) = cache_key {
            if let Some(backend) = &self.search_backend {
                if let Some(hit) = backend.get(key).await {
                    CACHE_HITS.fetch_add(1, Ordering::Relaxed);
                    debug!(index, "qw cache hit");
                    return Ok(hit);
                }
                CACHE_MISSES.fetch_add(1, Ordering::Relaxed);
            }
        }

        let url = format!("{}/api/v1/{index}/search", self.base_url);
        let resp = self
            .http
            .post(&url)
            .json(&body)
            .send()
            .await
            .map_err(|e| anyhow::anyhow!("POST {url}: {}", error_chain(&e)))?;
        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            anyhow::bail!("Quickwit search failed: {status} body={text}");
        }
        let mut parsed: QuickwitSearchResponse = resp
            .json()
            .await
            .with_context(|| format!("decode search response from {url}"))?;

        if let Some(ts_field) = timestamp_field {
            crate::raw_provider::populate_timestamp_column(&mut parsed.hits, ts_field);
        }
        if !flatten_columns.is_empty() {
            crate::raw_provider::flatten_hit_columns(&mut parsed.hits, flatten_columns);
        }

        let arc = Arc::new(parsed);

        if let (Some(key), Some(backend)) = (cache_key, &self.search_backend) {
            backend.insert(key, arc.clone()).await;
            debug!(index, "qw cache fill");
        }
        Ok(arc)
    }

    /// `/api/v1/indexes` — tüm index ID'lerini listele (3c-vi katalog kaydı için).
    pub async fn list_indexes(&self) -> Result<Vec<String>> {
        let url = format!("{}/api/v1/indexes", self.base_url);
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .with_context(|| format!("GET {url}"))?;
        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            anyhow::bail!("Quickwit list_indexes failed: {status} body={text}");
        }
        let val: Value = resp
            .json()
            .await
            .with_context(|| format!("decode list_indexes from {url}"))?;
        let ids = val
            .as_array()
            .unwrap_or(&vec![])
            .iter()
            .filter_map(|entry| {
                entry
                    .get("index_config")
                    .and_then(|c| c.get("index_id"))
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string())
            })
            .collect();
        Ok(ids)
    }

    pub async fn describe_index(&self, index: &str) -> Result<Value> {
        let url = format!("{}/api/v1/indexes/{index}", self.base_url);
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .with_context(|| format!("GET {url}"))?;
        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            anyhow::bail!("Quickwit describe_index failed: {status} body={text}");
        }
        resp.json::<Value>()
            .await
            .with_context(|| format!("decode index meta from {url}"))
    }

    /// Index için [`IndexMeta`] (schema + fast-fields + timestamp_field) —
    /// doc-mapping'i fetch eder, in-process cache'ler. R07 pushdown kuralı
    /// fast-fields/timestamp metadata'sını buradan okur.
    ///
    /// M-rust-02: `mode: dynamic`/`lenient` index'lerde doc-mapping sadece
    /// açıkça tanımlı field'ları listeler; gerçek hit'lerde görünen dinamik
    /// key'leri içermez. Bu durumda 5-hit sample ile top-level key'ler keşfedilir
    /// ve schema'ya Utf8 olarak eklenir. Keşfedilen dinamik alanlar **fast
    /// değildir** → pushdown'da doğru şekilde reject edilirler.
    pub async fn index_meta_for(&self, index: &str, compat: bool) -> Result<Arc<IndexMeta>> {
        let key = (index.to_string(), compat);

        if let Some(cache) = &self.schema_cache {
            if let Some(hit) = cache.get(&key).await {
                debug!(index, compat, "qw index-meta cache hit");
                return Ok(hit);
            }
        }

        let meta = self.describe_index(index).await?;
        let parsed = parse_index_meta(&meta, compat)?;

        use datafusion::arrow::datatypes::{Field, Schema as ArrowSchema};
        let mut fields: Vec<Field> = parsed
            .schema
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        let mut names: std::collections::HashSet<String> =
            fields.iter().map(|f| f.name().clone()).collect();
        let mut fast_fields = parsed.fast_fields.clone();

        // M-rust-02: dynamic-mode top-level key keşfi (Utf8).
        if is_dynamic_mode(&meta) {
            for k in self
                .discover_dynamic_fields(index, compat)
                .await
                .unwrap_or_default()
            {
                if names.insert(k.clone()) {
                    fields.push(Field::new(
                        &k,
                        datafusion::arrow::datatypes::DataType::Utf8,
                        true,
                    ));
                }
            }
        }

        // R07a-2: nested json/object sub-field keşfi (`span_attributes.h` vb.).
        // qw_agg bunları string olarak Quickwit'e geçer; düz SQL pushdown için
        // kolonun catalog şemasında olması şart. Parent json alanı fast ise
        // alt-field de fast (Quickwit flatten aggregation).
        let mut nested_pending = false;
        if !parsed.json_fields.is_empty() {
            let nested = self
                .discover_nested_fields(
                    index,
                    &parsed.json_fields,
                    parsed.timestamp_field.as_deref(),
                    5000,
                    compat,
                )
                .await
                .unwrap_or_default();
            // Nothing sampled (empty index, or the sample failed): provisional.
            nested_pending = nested.is_empty();
            let mut extra = 0usize;
            for (col, dt) in nested {
                if names.insert(col.clone()) {
                    fields.push(Field::new(&col, dt, true));
                    extra += 1;
                }
                if let Some(parent) = col.split('.').next() {
                    if fast_fields.contains(parent) {
                        fast_fields.insert(col.clone());
                    }
                }
            }
            if extra > 0 {
                debug!(
                    index,
                    extra, "R07a-2: nested json sub-field discovery augmented schema"
                );
            }
        }

        // Operator-declared fields that sparse sample hits may miss (RUSTRINO_QW_FALLBACK_FIELDS)
        for (col, dt) in fallback_fields(index) {
            let arrow_ty = if compat { DataType::Utf8 } else { dt.clone() };
            if names.insert(col.clone()) {
                fields.push(Field::new(col, arrow_ty, true));
            }
            fast_fields.insert(col.clone());
        }

        // Automatically add "timestamp" alias mapping to schema if it has a timestamp field
        let mut timestamp_is_alias = false;
        if let Some(ts_field) = &parsed.timestamp_field {
            if !names.contains("timestamp") {
                let ts_type = fields
                    .iter()
                    .find(|f| f.name() == ts_field)
                    .map(|f| f.data_type().clone())
                    .unwrap_or(DataType::Timestamp(
                        TimeUnit::Nanosecond,
                        Some(Arc::from("UTC")),
                    ));
                fields.push(Field::new("timestamp", ts_type, true));
                names.insert("timestamp".to_string());
                timestamp_is_alias = ts_field != "timestamp";
            }
        }

        let index_meta = Arc::new(IndexMeta {
            schema: Arc::new(ArrowSchema::new(fields)),
            timestamp_field: parsed.timestamp_field,
            fast_fields,
            json_fields: parsed.json_fields,
            timestamp_is_alias,
            nested_pending,
        });
        // A provisional schema must not be cached, or an index that was empty
        // when first described keeps its field-less schema for the whole TTL.
        if let (Some(cache), false) = (&self.schema_cache, nested_pending) {
            cache.insert(key, index_meta.clone()).await;
            debug!(index, compat, "qw index-meta cache fill");
        }
        Ok(index_meta)
    }

    /// R07a-2: `json`/`object` alanların nested sub-key'lerini örnekleme ile keşfet.
    /// `sample` hit çeker; her json alanının (obje veya string-encoded JSON obje)
    /// alt-key'lerini `<field>.<key>` olarak toplar, değerlerden Arrow tipi çıkarır
    /// (tip karışırsa genişletir). Hata → boş Vec (schema discovery'yi engellemez).
    async fn discover_nested_fields(
        &self,
        index: &str,
        json_fields: &[String],
        timestamp_field: Option<&str>,
        sample: u64,
        compat: bool,
    ) -> Result<Vec<(String, datafusion::arrow::datatypes::DataType)>> {
        use datafusion::arrow::datatypes::DataType;
        use std::collections::{BTreeMap, HashMap};
        let body = serde_json::json!({"query": "*", "max_hits": sample});
        let resp = self
            .search(index, &body, false, compat, "[]", &[], None)
            .await?;
        // col -> (tip -> sayım); nihai tip majority-vote (resolve_dt, R07a-3).
        let mut counts: BTreeMap<String, HashMap<DataType, usize>> = BTreeMap::new();
        Self::accumulate_nested(&resp.hits, json_fields, &mut counts);

        // The first sample is the newest `sample` hits. A field that exists in a
        // minority of documents, or only in an older stretch of the index (2026-11-07:
        // `span_attributes.avg_delay`, ~8% of `metrics_idx`), is invisible to it. When the
        // index has more documents than the sample returned, add up to
        // `NESTED_SLICES` (4) time slices across the whole range: 1 min/max aggregation
        // + `NESTED_SLICES` searches, a constant bound per index. Small indexes
        // (everything already sampled) and indexes without a timestamp field cost
        // exactly what they cost before. Failures here keep what was found so far.
        if let Some(ts) = timestamp_field.filter(|_| resp.num_hits > resp.hits.len() as u64) {
            if let Err(e) = self
                .sample_time_slices(index, json_fields, ts, compat, &mut counts)
                .await
            {
                debug!(index, "nested sub-field time-slice sampling skipped: {e}");
            }
        }
        let out: Vec<(String, DataType)> = counts
            .iter()
            .map(|(c, m)| (c.clone(), resolve_dt(m)))
            .collect();
        debug!(
            index,
            count = out.len(),
            "R07a-2: nested sub-fields discovered"
        );
        Ok(out)
    }

    /// Time-sliced extra sample for [`Self::discover_nested_fields`].
    async fn sample_time_slices(
        &self,
        index: &str,
        json_fields: &[String],
        ts: &str,
        compat: bool,
        counts: &mut std::collections::BTreeMap<
            String,
            std::collections::HashMap<datafusion::arrow::datatypes::DataType, usize>,
        >,
    ) -> Result<()> {
        let body = serde_json::json!({
            "query": "*", "max_hits": 0,
            "aggs": {"mn": {"min": {"field": ts}}, "mx": {"max": {"field": ts}}},
        });
        let resp = self
            .search(index, &body, false, compat, "[]", &[], None)
            .await?;
        let agg = |k: &str| {
            resp.aggregations
                .as_ref()
                .and_then(|a| a.get(k))
                .and_then(|v| v.get("value"))
                .and_then(Value::as_f64)
        };
        let (Some(mn), Some(mx)) = (agg("mn"), agg("mx")) else {
            anyhow::bail!("no min/max of `{ts}`");
        };
        // Datetime fast fields aggregate in nanoseconds; search bounds are seconds.
        let (lo, hi) = ((mn / 1e9).floor() as i64, (mx / 1e9).floor() as i64 + 1);
        if hi <= lo {
            return Ok(());
        }
        let n = NESTED_SLICES.min((hi - lo) as u64).max(1) as i64;
        for i in 0..n {
            let start = lo + (hi - lo) * i / n;
            let end = lo + (hi - lo) * (i + 1) / n;
            if end <= start {
                continue;
            }
            let body = serde_json::json!({
                "query": "*", "max_hits": NESTED_SLICE_HITS,
                "start_timestamp": start, "end_timestamp": end,
            });
            let r = self
                .search(index, &body, false, compat, "[]", &[], None)
                .await?;
            Self::accumulate_nested(&r.hits, json_fields, counts);
        }
        Ok(())
    }

    fn accumulate_nested(
        hits: &[Value],
        json_fields: &[String],
        counts: &mut std::collections::BTreeMap<
            String,
            std::collections::HashMap<datafusion::arrow::datatypes::DataType, usize>,
        >,
    ) {
        for hit in hits {
            let Value::Object(map) = hit else { continue };
            for jf in json_fields {
                let prefix = format!("{jf}.");
                // Nested JSON object (Quickwit json-type stored as object in hit).
                let obj = match map.get(jf) {
                    Some(Value::Object(o)) => Some(o.clone()),
                    Some(Value::String(s)) => serde_json::from_str::<Value>(s)
                        .ok()
                        .and_then(|p| p.as_object().cloned()),
                    _ => None,
                };
                if let Some(obj) = obj {
                    for (k, val) in &obj {
                        if val.is_object() || val.is_array() {
                            continue; // 1 seviye flatten (derin nesting V1 dışı)
                        }
                        *counts
                            .entry(format!("{jf}.{k}"))
                            .or_default()
                            .entry(infer_json_dt(val))
                            .or_insert(0) += 1;
                    }
                } else {
                    // Quickwit object-type flattened in hit: "parent.child": value top-level.
                    for (k, val) in map {
                        if let Some(sub) = k.strip_prefix(&prefix) {
                            if val.is_object() || val.is_array() {
                                continue;
                            }
                            *counts
                                .entry(format!("{jf}.{sub}"))
                                .or_default()
                                .entry(infer_json_dt(val))
                                .or_insert(0) += 1;
                        }
                    }
                }
            }
        }
    }

    /// Index için Arrow `Schema` — [`Self::index_meta_for`]'dan türetilir.
    pub async fn schema_for(&self, index: &str, compat: bool) -> Result<Arc<Schema>> {
        Ok(self.index_meta_for(index, compat).await?.schema.clone())
    }

    /// Dynamic-mode index'ler için top-level hit key'lerini keşfet (M-rust-02).
    /// 500-hit sample ile top-level JSON key'lerini toplar (R07a-3: seyrek dynamic
    /// alanların — `targetusername` vb. — kaçırılmaması için 5→200→500). Hata → boş Vec.
    async fn discover_dynamic_fields(&self, index: &str, compat: bool) -> Result<Vec<String>> {
        let body = serde_json::json!({
            "query": "*",
            "max_hits": 500,
        });
        let resp = self
            .search(index, &body, false, compat, "[]", &[], None)
            .await?;
        let mut keys = std::collections::BTreeSet::new();
        for hit in &resp.hits {
            if let Value::Object(map) = hit {
                for k in map.keys() {
                    keys.insert(k.clone());
                }
            }
        }
        debug!(
            index,
            count = keys.len(),
            "M-rust-02: discovered dynamic field keys"
        );
        Ok(keys.into_iter().collect())
    }
}

fn adjust_histogram_intervals(body: &mut Value) {
    let mut range_secs = None;
    if let (Some(start_val), Some(end_val)) =
        (body.get("start_timestamp"), body.get("end_timestamp"))
    {
        if let (Some(start), Some(end)) = (start_val.as_i64(), end_val.as_i64()) {
            // N11: `end - start` overflowed i64 for extreme windows; the
            // distance between two i64 always fits u64 (at most 2^64 - 1).
            let span = (i128::from(end) - i128::from(start)).unsigned_abs();
            range_secs = Some(u64::try_from(span).unwrap_or(u64::MAX));
        }
    }

    let range = range_secs.unwrap_or(86400);

    fn traverse(val: &mut Value, range: u64) {
        if let Some(obj) = val.as_object_mut() {
            if let Some(hist) = obj.get_mut("histogram") {
                if let Some(hist_obj) = hist.as_object_mut() {
                    if let Some(interval_val) = hist_obj.get_mut("interval") {
                        let mut updated = None;
                        if let Some(interval_str) = interval_val.as_str() {
                            let clean = interval_str.trim().to_lowercase();
                            // N11: saturating unit conversion (a huge
                            // number of minutes/hours/days overflowed u64).
                            let interval_secs = if clean.ends_with('s') {
                                clean[..clean.len() - 1].parse::<u64>().unwrap_or(1)
                            } else if clean.ends_with('m') {
                                clean[..clean.len() - 1]
                                    .parse::<u64>()
                                    .unwrap_or(1)
                                    .saturating_mul(60)
                            } else if clean.ends_with('h') {
                                clean[..clean.len() - 1]
                                    .parse::<u64>()
                                    .unwrap_or(1)
                                    .saturating_mul(3600)
                            } else if clean.ends_with('d') {
                                clean[..clean.len() - 1]
                                    .parse::<u64>()
                                    .unwrap_or(1)
                                    .saturating_mul(86400)
                            } else {
                                clean.parse::<u64>().unwrap_or(1)
                            };

                            if interval_secs > 0 && (range / interval_secs) > 50000 {
                                let new_interval = (range / 50000).max(1);
                                updated = Some(Value::String(format!("{}s", new_interval)));
                            }
                        } else if let Some(interval_num) = interval_val.as_u64() {
                            if interval_num > 0 && (range / interval_num) > 50000 {
                                let new_interval = (range / 50000).max(1);
                                updated = Some(Value::from(new_interval));
                            }
                        }
                        if let Some(new_val) = updated {
                            // Q15: the rewrite stays (it avoids Quickwit's
                            // max-bucket error), but it changes the user's
                            // aggregation, so it must not be silent.
                            QW_HISTOGRAM_INTERVAL_REWRITES.fetch_add(1, Ordering::Relaxed);
                            warn!(
                                old = %interval_val,
                                new = %new_val,
                                range_secs = range,
                                "Quickwit histogram interval rewritten to stay under 50000 buckets"
                            );
                            *interval_val = new_val;
                        }
                    }
                }
            }
            for (_, child) in obj.iter_mut() {
                traverse(child, range);
            }
        } else if let Some(arr) = val.as_array_mut() {
            for child in arr.iter_mut() {
                traverse(child, range);
            }
        }
    }

    traverse(body, range);
}

#[cfg(test)]
mod tests {
    use super::*;
    use mockito::Server;

    fn make_client(base_url: &str) -> QuickwitClient {
        QuickwitClient::new(
            base_url,
            Duration::from_secs(5),
            Duration::from_secs(10),
            Some(Duration::from_secs(60)),
            64,
            CacheBackendKind::Moka,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn schema_for_dynamic_mode_augments_with_sample_fields() {
        let mut server = Server::new_async().await;
        // doc-mapping: mode=dynamic, only a timestamp field
        let meta_mock = server
            .mock("GET", "/api/v1/indexes/userinfo")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                serde_json::json!({
                    "index_config": {
                        "doc_mapping": {
                            "mode": "dynamic",
                            "field_mappings": [
                                {"name": "systemtime", "type": "datetime"}
                            ]
                        }
                    }
                })
                .to_string(),
            )
            .create_async()
            .await;
        // sample search returns hits with dynamic fields
        let search_mock = server.mock("POST", "/api/v1/userinfo/search")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(serde_json::json!({
                "num_hits": 2,
                "elapsed_time_micros": 100,
                "hits": [
                    {"systemtime": "2024-01-01T00:00:00Z", "eventid": 4768, "targetusername": "alice", "ipaddress": "10.0.0.1"},
                    {"systemtime": "2024-01-01T00:00:01Z", "eventid": 4624, "targetusername": "bob",   "ipaddress": "10.0.0.2"},
                ]
            }).to_string())
            .create_async().await;

        let client = make_client(&server.url());
        let schema = client.schema_for("userinfo", false).await.unwrap();

        meta_mock.assert_async().await;
        search_mock.assert_async().await;

        let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        // Base field from doc-mapping
        assert!(field_names.contains(&"systemtime"), "base field present");
        // Discovered dynamic fields
        assert!(field_names.contains(&"eventid"), "eventid discovered");
        assert!(
            field_names.contains(&"targetusername"),
            "targetusername discovered"
        );
        assert!(field_names.contains(&"ipaddress"), "ipaddress discovered");
    }

    #[tokio::test]
    async fn schema_for_strict_mode_skips_discovery() {
        let mut server = Server::new_async().await;
        let meta_mock = server
            .mock("GET", "/api/v1/indexes/conntrack")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                serde_json::json!({
                    "index_config": {
                        "doc_mapping": {
                            "mode": "strict",
                            "field_mappings": [
                                {"name": "ts",    "type": "datetime"},
                                {"name": "proto", "type": "text"}
                            ]
                        }
                    }
                })
                .to_string(),
            )
            .create_async()
            .await;

        let client = make_client(&server.url());
        let schema = client.schema_for("conntrack", false).await.unwrap();

        meta_mock.assert_async().await;
        // Only 2 fields from doc-mapping; no search call was made
        assert_eq!(schema.fields().len(), 2);
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert!(names.contains(&"proto"));
    }

    #[tokio::test]
    async fn index_meta_nested_json_discovery() {
        use datafusion::arrow::datatypes::DataType;
        let mut server = Server::new_async().await;
        let _meta = server
            .mock("GET", "/api/v1/indexes/metrics_idx")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                serde_json::json!({
                    "index_config": {"doc_mapping": {
                        "mode": "strict",
                        "timestamp_field": "span_start_timestamp_nanos",
                        "field_mappings": [
                            {"name": "span_start_timestamp_nanos", "type": "datetime"},
                            {"name": "span_attributes", "type": "json", "fast": true}
                        ]
                    }}
                })
                .to_string(),
            )
            .create_async()
            .await;
        // span_attributes hit'lerde string-encoded JSON (prod paritesi).
        let _search = server
            .mock("POST", "/api/v1/metrics_idx/search")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                serde_json::json!({
                    "num_hits": 2,
                    "hits": [
                        {"span_attributes": "{\"h\":\"abc\",\"delay_ms\":491205,\"value\":1.5}"},
                        {"span_attributes": "{\"h\":\"def\",\"p\":\"lte\",\"value\":2}"}
                    ]
                })
                .to_string(),
            )
            .create_async()
            .await;

        let client = make_client(&server.url());
        let im = client.index_meta_for("metrics_idx", false).await.unwrap();
        let names: Vec<&str> = im
            .schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        // nested sub-field'lar keşfedildi
        assert!(
            names.contains(&"span_attributes.h"),
            "nested keys: {names:?}"
        );
        assert!(names.contains(&"span_attributes.delay_ms"));
        assert!(names.contains(&"span_attributes.value"));
        assert!(names.contains(&"span_attributes.p"));
        // tip çıkarımı: h Utf8, delay_ms Int64, value (1.5 + 2) → Float64
        let dt = |n: &str| im.schema.field_with_name(n).unwrap().data_type().clone();
        assert_eq!(dt("span_attributes.h"), DataType::Utf8);
        assert_eq!(dt("span_attributes.delay_ms"), DataType::Int64);
        assert_eq!(dt("span_attributes.value"), DataType::Float64);
        // fast inheritance: parent span_attributes fast → alt-field'lar fast
        assert!(im.fast_fields.contains("span_attributes.h"));
        assert!(im.fast_fields.contains("span_attributes.value"));
    }

    // ── Q15: the histogram interval rewrite is kept but no longer silent ──

    /// A 7-day window with a 1 s (numeric) and a "1s" (string) histogram
    /// interval would exceed 50000 buckets: both are rewritten exactly as
    /// before (604800 / 50000 = 12), and each rewrite logs one WARN with the
    /// old and the new interval. A sane interval is left alone, silently.
    #[test]
    fn q15_histogram_interval_rewrite_is_kept_and_logged() {
        let mut body = serde_json::json!({
            "start_timestamp": 0,
            "end_timestamp": 604_800,
            "aggs": {
                "n": {"histogram": {"field": "bytes", "interval": 1}},
                "s": {"histogram": {"field": "bytes", "interval": "1s"}},
                "ok": {"histogram": {"field": "bytes", "interval": 60}}
            }
        });
        let before = quality_counters().histogram_interval_rewrites;
        let capture = crate::test_support::WarnCapture::start();
        adjust_histogram_intervals(&mut body);
        let warns = capture.matching("histogram interval");
        drop(capture);

        assert_eq!(
            body["aggs"]["n"]["histogram"]["interval"],
            serde_json::json!(12)
        );
        assert_eq!(
            body["aggs"]["s"]["histogram"]["interval"],
            serde_json::json!("12s")
        );
        assert_eq!(
            body["aggs"]["ok"]["histogram"]["interval"],
            serde_json::json!(60)
        );

        assert_eq!(warns.len(), 2, "{warns:?}");
        assert!(
            warns
                .iter()
                .any(|w| w.contains("old=1 ") && w.contains("new=12 ")),
            "{warns:?}"
        );
        assert!(
            warns
                .iter()
                .any(|w| w.contains("old=\"1s\"") && w.contains("new=\"12s\"")),
            "{warns:?}"
        );
        assert!(
            warns.iter().all(|w| w.contains("range_secs=604800")),
            "{warns:?}"
        );
        let after = quality_counters().histogram_interval_rewrites;
        assert!(
            after >= before + 2,
            "counter: before={before} after={after}"
        );
    }

    // ── Q16: the shared Redis cache is namespaced by the Quickwit base URL ──

    #[test]
    fn q16_redis_key_includes_the_quickwit_base_url() {
        let key = |base: &str| redis_key(base, "flows_idx", r#"{"query":"*"}"#, false, "[]");
        assert_ne!(
            key("http://quickwit-a:7280"),
            key("http://quickwit-b:7280"),
            "two Quickwit backends must not share Redis entries"
        );
        assert_eq!(key("http://quickwit-a:7280"), key("http://quickwit-a:7280"));
        assert!(key("http://quickwit-a:7280").starts_with("rustrino:qw:"));
        // The other key components still matter.
        assert_ne!(
            redis_key("http://q:7280", "a", "{}", false, "[]"),
            redis_key("http://q:7280", "b", "{}", false, "[]")
        );
        // A separator inside the URL cannot shift a boundary between components.
        assert_ne!(
            redis_key("http://q|x", "y", "{}", false, "[]"),
            redis_key("http://q", "x|y", "{}", false, "[]")
        );
    }

    // ── N11: no arithmetic overflow on extreme windows / intervals ──
    //
    // Release builds have no `overflow-checks`, so these sites silently
    // wrapped; under `overflow-checks` (debug/test builds) they panicked.

    #[test]
    fn n11_histogram_adjust_survives_extreme_windows_and_intervals() {
        // i64::MIN .. i64::MAX: `end - start` overflowed i64.
        let mut body = serde_json::json!({
            "start_timestamp": i64::MIN,
            "end_timestamp": i64::MAX,
            "aggs": {"h": {"histogram": {"field": "f", "interval": 1}}}
        });
        adjust_histogram_intervals(&mut body);
        // range = 2^64 - 1 s (saturated, not wrapped to 1): rewritten to range / 50000.
        assert_eq!(
            body["aggs"]["h"]["histogram"]["interval"],
            serde_json::json!(u64::MAX / 50_000)
        );

        // "<u64::MAX>m" / "h" / "d": the unit multiplication overflowed u64.
        for unit in ["m", "h", "d"] {
            let interval = format!("{}{unit}", u64::MAX);
            let mut body = serde_json::json!({
                "start_timestamp": 0,
                "end_timestamp": 86_400,
                "aggs": {"h": {"histogram": {"field": "f", "interval": interval.clone()}}}
            });
            adjust_histogram_intervals(&mut body);
            assert_eq!(
                body["aggs"]["h"]["histogram"]["interval"],
                serde_json::json!(interval)
            );
        }

        // Sane input is unchanged: 1 day / 60 s = 1440 buckets, no rewrite.
        let mut body = serde_json::json!({
            "start_timestamp": 1_790_762_400_i64,
            "end_timestamp": 1_790_848_800_i64,
            "aggs": {"h": {"histogram": {"field": "f", "interval": "1m"}}}
        });
        adjust_histogram_intervals(&mut body);
        assert_eq!(
            body["aggs"]["h"]["histogram"]["interval"],
            serde_json::json!("1m")
        );
    }
}

/// Render an error with its whole `source()` chain ("a: b: c"). A bare
/// `reqwest::Error` only says "error sending request"; the useful part
/// (timeout, connection reset, refused) is in the sources.
fn error_chain(e: &dyn std::error::Error) -> String {
    let mut out = e.to_string();
    let mut cur = e.source();
    while let Some(inner) = cur {
        out.push_str(": ");
        out.push_str(&inner.to_string());
        cur = inner.source();
    }
    out
}

#[cfg(test)]
mod error_chain_tests {
    use super::error_chain;

    #[derive(Debug)]
    struct Outer(std::io::Error);
    impl std::fmt::Display for Outer {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "error sending request")
        }
    }
    impl std::error::Error for Outer {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            Some(&self.0)
        }
    }

    #[test]
    fn chain_includes_root_cause() {
        let e = Outer(std::io::Error::new(
            std::io::ErrorKind::ConnectionReset,
            "connection reset by peer",
        ));
        assert_eq!(
            error_chain(&e),
            "error sending request: connection reset by peer"
        );
    }
}
