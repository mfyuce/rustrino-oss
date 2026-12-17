use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use async_trait::async_trait;
use datafusion::catalog::{
    CatalogProvider, MemoryCatalogProvider, MemorySchemaProvider, SchemaProvider,
};
use datafusion::optimizer::OptimizerRule;
use datafusion::prelude::SessionContext;
use rustrino_core::{Connector, ConnectorBuilder, ConnectorConfig};
use tracing::{debug, error, info, warn};

use crate::agg::QwAggTvf;
use crate::agg_pushdown::QwAggPushdownRule;
use crate::client::QuickwitClient;
use crate::index_provider::QwIndexProvider;
use crate::raw::QwRawTvf;

#[derive(Debug)]
pub struct QuickwitConnector {
    name: String,
    client: Arc<QuickwitClient>,
    default_index: Option<String>,
    enable_history: bool,
    history_index: Option<serde_json::Value>,
    history_cutoff_hours: Option<u64>,
    /// Opt-in `schema_refresh_secs`: rebuild the `<catalog>.default.*` tables
    /// this often even when the catalog is complete (new indexes appear
    /// without a restart).
    refresh_secs: Option<u64>,
    /// `catalog_retry_secs` (default 60, 0 = off): while the catalog is
    /// missing or incomplete, `register` is called again this often, so a
    /// Quickwit (or DNS) that was down at pod start heals without a restart.
    retry_secs: u64,
    /// The last build registered every listed index.
    catalog_complete: AtomicBool,
    /// Tables in the catalog that is currently registered.
    catalog_tables: AtomicUsize,
    last_full_build: Mutex<Option<Instant>>,
    /// Consecutive builds whose ONLY incompleteness was `nested_pending`
    /// (a json index with no documents yet). Drives [`pending_backoff`]: an
    /// index that stays empty must not trigger a full catalog rebuild
    /// (every index described) every `retry_secs` forever.
    pending_streak: AtomicU32,
    /// Earliest instant a pending-only catalog is rebuilt again.
    next_pending_retry: Mutex<Option<Instant>>,
}

/// Cap for the pending-only retry interval.
const PENDING_BACKOFF_CAP_SECS: u64 = 900;

/// Delay before the next rebuild of a catalog whose only gap is empty json
/// indexes: `retry_secs * 2^streak`, capped at 15 min. Failures (a Quickwit
/// that is down) never use this: they keep retrying every `retry_secs`.
fn pending_backoff(retry_secs: u64, streak: u32) -> Duration {
    let secs = retry_secs
        .max(1)
        .saturating_mul(1u64.checked_shl(streak.min(20)).unwrap_or(u64::MAX))
        .min(PENDING_BACKOFF_CAP_SECS);
    Duration::from_secs(secs)
}

impl QuickwitConnector {
    /// Whether this `register` call has to (re)build the catalog: always until
    /// a build got every index, afterwards only when the opt-in periodic
    /// refresh is due. The tick is the smaller of the two intervals, so a
    /// second of slack keeps a due refresh from slipping a whole tick.
    fn catalog_build_due(&self) -> bool {
        if !self.catalog_complete.load(Ordering::SeqCst) {
            // Pending-only incompleteness backs off; any failure resets it.
            let next = self
                .next_pending_retry
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            return next.is_none_or(|t| Instant::now() + Duration::from_secs(1) >= t);
        }
        let Some(secs) = self.refresh_secs.filter(|s| *s > 0) else {
            return false;
        };
        let last = self
            .last_full_build
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        last.is_none_or(|t| t.elapsed() + Duration::from_secs(1) >= Duration::from_secs(secs))
    }

    /// TVF adını üret. Catalog "qw" ise → `qw_raw`; aksi halde `<catalog>_raw`.
    fn raw_tvf_name(&self) -> String {
        self.tvf_name("raw")
    }

    fn agg_tvf_name(&self) -> String {
        self.tvf_name("agg")
    }

    fn tvf_name(&self, suffix: &str) -> String {
        if self.name == "qw" {
            format!("qw_{suffix}")
        } else {
            format!("{}_{suffix}", self.name)
        }
    }
}

#[async_trait]
impl Connector for QuickwitConnector {
    fn name(&self) -> &str {
        &self.name
    }

    fn kind(&self) -> &str {
        "quickwit"
    }

    fn schema_refresh_secs(&self) -> Option<u64> {
        [self.refresh_secs.unwrap_or(0), self.retry_secs]
            .into_iter()
            .filter(|s| *s > 0)
            .min()
    }

    async fn register(&self, ctx: &SessionContext) -> Result<()> {
        // Retry ticks of a complete catalog (the registry calls us every
        // `schema_refresh_secs`) have nothing to do.
        if !self.catalog_build_due() {
            return Ok(());
        }
        let raw_tvf = QwRawTvf::new(
            self.client.clone(),
            self.default_index.clone(),
            self.enable_history,
            self.history_index.clone(),
            self.history_cutoff_hours,
        );
        let raw_name = self.raw_tvf_name();
        ctx.register_udtf(&raw_name, Arc::new(raw_tvf));

        let agg_tvf = QwAggTvf::new(
            self.client.clone(),
            self.default_index.clone(),
            self.enable_history,
            self.history_index.clone(),
            self.history_cutoff_hours,
        );
        let agg_name = self.agg_tvf_name();
        ctx.register_udtf(&agg_name, Arc::new(agg_tvf));

        // 3c-vi: catalog notation — `FROM <catalog>.default."<index>"`.
        // N9: a failed catalog registration is logged at ERROR with its cause
        // but NOT returned as an error. `/healthz` answers 500 whenever the
        // registry holds a failed connector and the readiness AND liveness
        // probes both hit `/healthz`, so returning `Err` here would turn
        // "Quickwit is down while the pod starts" from "everything but the
        // `qw.default.*` catalog works" into NotReady + a liveness-restart loop
        // that also takes the Postgres panels offline. The TVFs above stay
        // registered either way (they are lazy and work once Quickwit is up).
        // Making this failure visible in `/info` without failing `/healthz`
        // needs the health semantics decided first (internal notes).
        let catalog_count = match self.register_catalog(ctx).await {
            Ok(n) => n,
            Err(e) => {
                error!(
                    catalog = %self.name,
                    error = %format!("{e:#}"),
                    "Quickwit catalog registration failed: `{}.default.*` tables are missing or stale until a retry succeeds (catalog_retry_secs={}); qw_raw/qw_agg still work",
                    self.name,
                    self.retry_secs
                );
                0
            }
        };

        info!(
            catalog = %self.name,
            url = %self.client.base_url(),
            raw_tvf = %raw_name,
            agg_tvf = %agg_name,
            catalog_tables = catalog_count,
            "Quickwit connector hazır"
        );
        Ok(())
    }

    /// R07: aggregation-pushdown kuralı. `QwIndexProvider` downcast guard'ı
    /// sayesinde diğer connector'ların planlarında inert kalır.
    fn optimizer_rules(&self) -> Vec<Arc<dyn OptimizerRule + Send + Sync>> {
        vec![Arc::new(QwAggPushdownRule::from_env())]
    }
}

impl QuickwitConnector {
    /// Index'leri `<catalog>.default.<index>` olarak kaydet.
    /// Dönen değer: başarıyla kaydedilen tablo sayısı (loglama için).
    ///
    /// N9: `Err` when the catalog could not be built at all: listing failed,
    /// the schema could not be registered, or not one of N > 0 indexes could
    /// be described. One failing index among several stays a WARN (partial
    /// catalog); a Quickwit without indexes is `Ok(0)`.
    async fn register_catalog(&self, ctx: &SessionContext) -> Result<usize> {
        let indexes = self.client.list_indexes().await.with_context(|| {
            format!(
                "Quickwit catalog `{}`: list_indexes failed, no catalog tables registered",
                self.name
            )
        })?;
        let previous = self.catalog_tables.load(Ordering::SeqCst);
        if indexes.is_empty() {
            return Ok(previous);
        }

        let schema_prov = Arc::new(MemorySchemaProvider::new());
        let mut registered = 0usize;
        let mut pending = 0usize;

        let mut set = tokio::task::JoinSet::new();
        for index_id in &indexes {
            let client = self.client.clone();
            let idx = index_id.clone();
            set.spawn(async move {
                let res = client.index_meta_for(&idx, false).await;
                (idx, res)
            });
        }

        while let Some(res) = set.join_next().await {
            match res {
                Ok((index_id, Ok(meta))) => {
                    if meta.nested_pending {
                        pending += 1;
                    }
                    let provider = Arc::new(QwIndexProvider::new_with_meta(
                        self.client.clone(),
                        index_id.clone(),
                        meta,
                    ));
                    match schema_prov.register_table(index_id.clone(), provider) {
                        Ok(_) => registered += 1,
                        Err(e) => warn!(index = %index_id, "register_table hata: {e}"),
                    }
                }
                Ok((index_id, Err(e))) => warn!(index = %index_id, "index_meta_for hata: {e}"),
                Err(e) => warn!("tokio join error during index_meta_for: {e}"),
            }
        }

        // Bail before touching the registered catalog: a retry that got nothing
        // must not replace a good catalog with an empty one.
        if registered == 0 {
            anyhow::bail!(
                "Quickwit catalog `{}`: registered 0 of {} indexes (every index_meta_for failed, see WARN lines)",
                self.name,
                indexes.len()
            );
        }
        let failures = indexes.len() - registered;
        if failures > 0 && previous > registered {
            // A rebuild that lost tables to failed `index_meta_for` calls
            // (a Quickwit that is flapping) must not shrink a bigger catalog.
            warn!(
                catalog = %self.name,
                registered,
                total = indexes.len(),
                previous,
                "Quickwit catalog rebuild incomplete: keeping the previous {previous}-table catalog, retrying"
            );
            self.catalog_complete.store(false, Ordering::SeqCst);
            self.pending_streak.store(0, Ordering::SeqCst);
            *self
                .next_pending_retry
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = None;
            return Ok(previous);
        }

        let catalog = Arc::new(MemoryCatalogProvider::new());
        catalog
            .register_schema("default", schema_prov)
            .with_context(|| format!("Quickwit catalog `{}`: register_schema failed", self.name))?;
        ctx.register_catalog(&self.name, catalog);
        self.catalog_tables.store(registered, Ordering::SeqCst);
        if pending > 0 {
            debug!(catalog = %self.name, pending, "indexes with json fields but no sampled sub-fields: catalog stays incomplete, re-sampled on the next retry");
        }
        self.catalog_complete
            .store(failures == 0 && pending == 0, Ordering::SeqCst);
        {
            let mut next = self
                .next_pending_retry
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if failures == 0 && pending > 0 {
                let streak = self.pending_streak.fetch_add(1, Ordering::SeqCst) + 1;
                let delay = pending_backoff(self.retry_secs, streak);
                *next = Some(Instant::now() + delay);
                debug!(catalog = %self.name, pending, streak, ?delay, "only empty json indexes missing: next re-sample backed off");
            } else {
                self.pending_streak.store(0, Ordering::SeqCst);
                *next = None;
            }
        }
        *self
            .last_full_build
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
        Ok(registered)
    }
}

pub struct QuickwitBuilder;

pub fn get_history_index(
    qwindex: &str,
    default_index: Option<&str>,
    history_index_val: &serde_json::Value,
) -> Option<String> {
    match history_index_val {
        serde_json::Value::String(s) => {
            if default_index.is_none_or(|def| def == qwindex) {
                Some(s.clone())
            } else {
                None
            }
        }
        serde_json::Value::Object(map) => map
            .get(qwindex)
            .and_then(|v| v.as_str())
            .map(str::to_string),
        _ => None,
    }
}

/// Should a `qw_agg`/`qw_raw` call route to the history/rollup index?
///
/// True only when a cutoff was actually configured (per-query or on the
/// connector) *and* the query window exceeds it. An unset cutoff must never
/// silently mean "route everything" — `effective_cutoff_hours` used to
/// `.unwrap_or(0)`, and since almost every real query has a positive
/// duration, that cleared the bar unconditionally and routed queries with no
/// configured cutoff straight to the rollup (2026-09-13 Engine Audit).
pub fn should_route_to_history(duration_secs: i64, cutoff_hours: Option<u64>) -> bool {
    match cutoff_hours {
        // N11: `hours as i64 * 3600` wrapped (overflow) for huge cutoffs. A
        // cutoff beyond i64::MAX seconds saturates there and is never exceeded.
        Some(hours) => {
            let cutoff_secs = i64::try_from(hours)
                .unwrap_or(i64::MAX)
                .saturating_mul(3600);
            duration_secs > cutoff_secs
        }
        None => false,
    }
}

impl ConnectorBuilder for QuickwitBuilder {
    fn kind(&self) -> &'static str {
        "quickwit"
    }

    fn build(&self, cfg: &ConnectorConfig) -> Result<Arc<dyn Connector>> {
        let url: String = cfg
            .require_option("url")
            .context("Quickwit `url` zorunlu")?;
        let default_index: Option<String> = cfg.option("default_index")?;
        let connect_ms: u64 = cfg.option("connect_timeout_ms")?.unwrap_or(3_000);
        let read_ms: u64 = cfg.option("read_timeout_ms")?.unwrap_or(10_000);
        // Faz 3c: in-process search response cache (TTL + capacity).
        // `cache_ttl_secs=0` → cache devre dışı.
        // Override önceliği: connector JSON > RUSTRINO_CACHE_CAPACITY env > 1024 default.
        let env_capacity = std::env::var("RUSTRINO_CACHE_CAPACITY")
            .ok()
            .and_then(|v| v.parse::<u64>().ok());
        let cache_ttl_secs: u64 = cfg.option("cache_ttl_secs")?.unwrap_or(60);
        let cache_capacity: u64 = cfg
            .option("cache_capacity")?
            .or(env_capacity)
            .unwrap_or(1024);

        let cache_ttl = if cache_ttl_secs == 0 {
            None
        } else {
            Some(Duration::from_secs(cache_ttl_secs))
        };

        // RUSTRINO_CACHE_BACKEND=moka|redis (default moka)
        // RUSTRINO_REDIS_URL=redis://... (redis seçilince; default redis://127.0.0.1:6379)
        let cache_backend = match std::env::var("RUSTRINO_CACHE_BACKEND")
            .unwrap_or_default()
            .to_lowercase()
            .as_str()
        {
            "redis" => {
                let url = std::env::var("RUSTRINO_REDIS_URL")
                    .unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string());
                let pool_size = std::env::var("RUSTRINO_REDIS_POOL_SIZE")
                    .ok()
                    .and_then(|v| v.parse::<usize>().ok())
                    .unwrap_or(10);
                let min_idle = std::env::var("RUSTRINO_REDIS_MIN_IDLE")
                    .ok()
                    .and_then(|v| v.parse::<usize>().ok())
                    .unwrap_or(0);
                crate::client::CacheBackendKind::Redis {
                    url,
                    pool_size,
                    min_idle,
                }
            }
            _ => crate::client::CacheBackendKind::Moka,
        };

        let enable_history: bool = cfg.option("enable_history")?.unwrap_or(false);
        let history_index: Option<serde_json::Value> = cfg.option("history_index")?;
        let history_cutoff_hours: Option<u64> = cfg.option("history_cutoff_hours")?;
        let refresh_secs: Option<u64> = cfg.option("schema_refresh_secs")?;
        let retry_secs: u64 = cfg.option("catalog_retry_secs")?.unwrap_or(60);

        let client = QuickwitClient::new(
            &url,
            Duration::from_millis(connect_ms),
            Duration::from_millis(read_ms),
            cache_ttl,
            cache_capacity,
            cache_backend,
        )?;

        Ok(Arc::new(QuickwitConnector {
            name: cfg.catalog.clone(),
            client: Arc::new(client),
            default_index,
            enable_history,
            history_index,
            history_cutoff_hours,
            refresh_secs,
            retry_secs,
            catalog_complete: AtomicBool::new(false),
            catalog_tables: AtomicUsize::new(0),
            last_full_build: Mutex::new(None),
            pending_streak: AtomicU32::new(0),
            next_pending_retry: Mutex::new(None),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_get_history_index_string() {
        let history_val = json!("flows_idx-history");

        // 1. qwindex matches default_index -> routes to history
        let routed = get_history_index("flows_idx", Some("flows_idx"), &history_val);
        assert_eq!(routed, Some("flows_idx-history".to_string()));

        // 2. qwindex does not match default_index -> no routing
        let routed = get_history_index("other", Some("flows_idx"), &history_val);
        assert_eq!(routed, None);

        // 3. no default_index -> routes anyway
        let routed = get_history_index("any", None, &history_val);
        assert_eq!(routed, Some("flows_idx-history".to_string()));
    }

    #[test]
    fn test_get_history_index_map() {
        let history_val = json!({
            "flows_idx": "flows_idx-history",
            "logs": "logs-history"
        });

        // 1. qwindex in map -> routes to mapped history index
        let routed = get_history_index("flows_idx", None, &history_val);
        assert_eq!(routed, Some("flows_idx-history".to_string()));

        let routed = get_history_index("logs", None, &history_val);
        assert_eq!(routed, Some("logs-history".to_string()));

        // 2. qwindex not in map -> no routing
        let routed = get_history_index("other", None, &history_val);
        assert_eq!(routed, None);
    }

    #[test]
    fn test_should_route_to_history_no_cutoff_never_routes() {
        // No cutoff configured anywhere (neither per-query nor connector) ->
        // never route, regardless of how long the window is. This is the
        // 2026-09-13 Engine Audit regression test: it used to default to a
        // 0h cutoff, which routed every positive-duration query.
        assert!(!should_route_to_history(1, None));
        assert!(!should_route_to_history(365 * 24 * 3600, None));
    }

    #[test]
    fn test_should_route_to_history_respects_configured_cutoff() {
        let cutoff = Some(3); // 3 hours
        assert!(!should_route_to_history(2 * 3600, cutoff)); // under cutoff
        assert!(!should_route_to_history(3 * 3600, cutoff)); // exactly at cutoff (strict >)
        assert!(should_route_to_history(4 * 3600, cutoff)); // over cutoff
    }

    #[test]
    fn test_should_route_to_history_zero_cutoff_still_explicit() {
        // An *explicitly* configured 0h cutoff is a deliberate choice (route
        // everything) and stays honored -- only the implicit unset case changed.
        assert!(should_route_to_history(1, Some(0)));
    }

    /// N11: `hours as i64 * 3600` overflowed for cutoffs above i64::MAX / 3600
    /// h (wrapped in release, panicked under `overflow-checks`). A cutoff that
    /// large can never be exceeded, so it never routes.
    #[test]
    fn n11_huge_cutoff_never_routes_and_does_not_overflow() {
        assert!(!should_route_to_history(i64::MAX, Some(u64::MAX / 2)));
        assert!(!should_route_to_history(i64::MAX, Some(u64::MAX)));
        assert!(!should_route_to_history(
            i64::MAX,
            Some((i64::MAX / 3600) as u64 + 1)
        ));
        // The largest exact cutoff still compares exactly.
        let h = (i64::MAX / 3600) as u64;
        assert!(!should_route_to_history(h as i64 * 3600, Some(h)));
        assert!(should_route_to_history(h as i64 * 3600 + 1, Some(h)));
    }

    // ── N9: a failed catalog registration is logged loudly but stays Ok ──
    //
    // `register` must NOT return `Err` here: `/healthz` answers 500 whenever the
    // registry holds a failed connector and both Kubernetes probes use it, so an
    // `Err` would turn "Quickwit down at pod start" into NotReady plus a
    // liveness-restart loop that also takes the Postgres panels offline.

    fn connector_for(url: &str) -> Arc<dyn Connector> {
        let cfg: ConnectorConfig = serde_json::from_value(json!({
            "kind": "quickwit",
            "catalog": "qw",
            "options": {"url": url, "connect_timeout_ms": 500, "read_timeout_ms": 2000, "cache_ttl_secs": 0}
        }))
        .unwrap();
        QuickwitBuilder.build(&cfg).unwrap()
    }

    /// Quickwit is down at boot (`list_indexes` fails): `register` stays `Ok`
    /// (availability), the TVFs are registered (lazy, they work once Quickwit
    /// is back), no catalog is registered, and the cause is logged at ERROR.
    #[tokio::test]
    async fn n9_register_stays_ok_and_logs_the_cause_when_index_listing_fails() {
        let mut server = mockito::Server::new_async().await;
        let _list = server
            .mock("GET", "/api/v1/indexes")
            .with_status(503)
            .with_body("unavailable")
            .create_async()
            .await;
        let ctx = SessionContext::new();
        let capture = crate::test_support::WarnCapture::start();
        connector_for(&server.url())
            .register(&ctx)
            .await
            .expect("must stay Ok for /healthz");
        let logged = capture.matching("catalog registration failed");
        assert_eq!(logged.len(), 1, "exactly one ERROR line: {logged:?}");
        assert!(
            logged[0].contains("list_indexes"),
            "cause is named: {logged:?}"
        );
        let tvfs = ctx.state().table_functions().clone();
        assert!(tvfs.contains_key("qw_raw") && tvfs.contains_key("qw_agg"));
        assert!(ctx.catalog("qw").is_none(), "no catalog without a listing");
    }

    /// Every index failed `describe` (0 of N registered): same handling.
    #[tokio::test]
    async fn n9_register_stays_ok_and_logs_when_no_index_could_be_registered() {
        let mut server = mockito::Server::new_async().await;
        let _list = server
            .mock("GET", "/api/v1/indexes")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                json!([{"index_config": {"index_id": "a"}}, {"index_config": {"index_id": "b"}}])
                    .to_string(),
            )
            .create_async()
            .await;
        let _describe = server
            .mock(
                "GET",
                mockito::Matcher::Regex(r"^/api/v1/indexes/[ab]$".to_string()),
            )
            .with_status(500)
            .create_async()
            .await;
        let ctx = SessionContext::new();
        let capture = crate::test_support::WarnCapture::start();
        connector_for(&server.url())
            .register(&ctx)
            .await
            .expect("must stay Ok for /healthz");
        let logged = capture.matching("catalog registration failed");
        assert_eq!(logged.len(), 1, "{logged:?}");
        assert!(logged[0].contains("0 of 2"), "{logged:?}");
    }

    /// Partial success (1 of 2) stays `Ok` with the good table registered, and
    /// an empty Quickwit (no indexes) is not an error.
    #[tokio::test]
    async fn n9_partial_or_empty_catalog_still_registers() {
        let mut server = mockito::Server::new_async().await;
        let _list = server
            .mock("GET", "/api/v1/indexes")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(json!([{"index_config": {"index_id": "good"}}, {"index_config": {"index_id": "bad"}}]).to_string())
            .create_async()
            .await;
        let _good = server
            .mock("GET", "/api/v1/indexes/good")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                json!({"index_config": {"doc_mapping": {"mode": "strict", "field_mappings": [{"name": "m", "type": "text"}]}}})
                    .to_string(),
            )
            .create_async()
            .await;
        let _bad = server
            .mock("GET", "/api/v1/indexes/bad")
            .with_status(500)
            .create_async()
            .await;
        let ctx = SessionContext::new();
        connector_for(&server.url())
            .register(&ctx)
            .await
            .expect("partial catalog is Ok");
        let tables = ctx
            .catalog("qw")
            .unwrap()
            .schema("default")
            .unwrap()
            .table_names();
        assert_eq!(tables, vec!["good".to_string()]);

        let mut empty = mockito::Server::new_async().await;
        let _list = empty
            .mock("GET", "/api/v1/indexes")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body("[]")
            .create_async()
            .await;
        connector_for(&empty.url())
            .register(&SessionContext::new())
            .await
            .expect("no indexes is not an error");
    }

    /// What the server does with it (`ConnectorRegistry::register_all`): Quickwit
    /// being down at boot must NOT land in the registry's `failed` list, because
    /// that list turns `/healthz` into a 500 (readiness + liveness probes).
    #[tokio::test]
    async fn n9_register_all_keeps_a_down_quickwit_out_of_the_failed_list() {
        let mut server = mockito::Server::new_async().await;
        let _list = server
            .mock("GET", "/api/v1/indexes")
            .with_status(503)
            .create_async()
            .await;
        let mut registry = rustrino_core::ConnectorRegistry::new();
        registry.add_instance(connector_for(&server.url()), false);
        let ctx = SessionContext::new();
        registry
            .register_all(&ctx)
            .await
            .expect("startup continues");
        let failed = registry.failed.lock().unwrap().clone();
        assert!(
            failed.is_empty(),
            "must not flip /healthz to 500: {failed:?}"
        );
    }

    // ── Catalog self-healing: a Quickwit that was down at pod start ──
    //
    // 2026-11-03: Quickwit/DNS was unreachable at boot, the one-shot catalog
    // registration failed and `qw.default.*` stayed missing for days (35
    // dashboards) until a manual restart.

    fn connector_with(url: &str, extra: serde_json::Value) -> Arc<dyn Connector> {
        let mut options = json!({"url": url, "connect_timeout_ms": 500, "read_timeout_ms": 2000, "cache_ttl_secs": 0});
        options
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let cfg: ConnectorConfig = serde_json::from_value(
            json!({"kind": "quickwit", "catalog": "qw", "options": options}),
        )
        .unwrap();
        QuickwitBuilder.build(&cfg).unwrap()
    }

    fn describe_body() -> String {
        json!({"index_config": {"doc_mapping": {"mode": "strict", "field_mappings": [{"name": "m", "type": "text"}]}}})
            .to_string()
    }

    fn list_body(ids: &[&str]) -> String {
        json!(ids
            .iter()
            .map(|i| json!({"index_config": {"index_id": i}}))
            .collect::<Vec<_>>())
        .to_string()
    }

    #[tokio::test]
    async fn catalog_retry_interval_defaults_and_options() {
        let url = "http://127.0.0.1:1";
        assert_eq!(
            connector_with(url, json!({})).schema_refresh_secs(),
            Some(60)
        );
        assert_eq!(
            connector_with(url, json!({"catalog_retry_secs": 0})).schema_refresh_secs(),
            None
        );
        assert_eq!(
            connector_with(
                url,
                json!({"catalog_retry_secs": 0, "schema_refresh_secs": 300})
            )
            .schema_refresh_secs(),
            Some(300)
        );
        assert_eq!(
            connector_with(
                url,
                json!({"catalog_retry_secs": 30, "schema_refresh_secs": 300})
            )
            .schema_refresh_secs(),
            Some(30)
        );
    }

    /// A complete catalog is not rebuilt on the retry ticks (one `list_indexes`
    /// in total, however often the registry calls `register`).
    #[tokio::test]
    async fn complete_catalog_is_not_rebuilt_on_retry_ticks() {
        let mut server = mockito::Server::new_async().await;
        let list = server
            .mock("GET", "/api/v1/indexes")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(list_body(&["good"]))
            .expect(1)
            .create_async()
            .await;
        let _good = server
            .mock("GET", "/api/v1/indexes/good")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(describe_body())
            .create_async()
            .await;
        let ctx = SessionContext::new();
        let conn = connector_with(&server.url(), json!({}));
        for _ in 0..3 {
            conn.register(&ctx).await.unwrap();
        }
        list.assert_async().await;
        assert_eq!(
            ctx.catalog("qw")
                .unwrap()
                .schema("default")
                .unwrap()
                .table_names(),
            vec!["good".to_string()]
        );
    }

    /// The end-to-end bug: Quickwit is down when the pod starts, then comes
    /// up. With the registry's refresh task running, the catalog appears
    /// without a restart (and `/healthz` never saw a failed connector).
    #[tokio::test]
    async fn catalog_appears_after_quickwit_comes_up_without_a_restart() {
        let mut server = mockito::Server::new_async().await;
        let down = server
            .mock("GET", "/api/v1/indexes")
            .with_status(503)
            .create_async()
            .await;
        let mut registry = rustrino_core::ConnectorRegistry::new();
        registry.add_instance(
            connector_with(&server.url(), json!({"catalog_retry_secs": 1})),
            false,
        );
        let ctx = Arc::new(SessionContext::new());
        registry.register_all(&ctx).await.unwrap();
        assert!(ctx.catalog("qw").is_none(), "down at boot: no catalog yet");

        let shutdown = Arc::new(tokio::sync::Notify::new());
        let handles = registry.start_refresh_tasks(ctx.clone(), shutdown.clone());
        assert_eq!(
            handles.len(),
            1,
            "a refresh task must run for the Quickwit connector"
        );

        down.remove_async().await;
        let _up = server
            .mock("GET", "/api/v1/indexes")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(list_body(&["good"]))
            .create_async()
            .await;
        let _good = server
            .mock("GET", "/api/v1/indexes/good")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(describe_body())
            .create_async()
            .await;

        let mut tables = Vec::new();
        for _ in 0..50 {
            tokio::time::sleep(Duration::from_millis(200)).await;
            if let Some(schema) = ctx.catalog("qw").and_then(|c| c.schema("default")) {
                tables = schema.table_names();
                break;
            }
        }
        shutdown.notify_waiters();
        for h in handles {
            let _ = tokio::time::timeout(Duration::from_secs(5), h).await;
        }
        assert_eq!(
            tables,
            vec!["good".to_string()],
            "the catalog must heal by itself"
        );
        assert!(registry.failed.lock().unwrap().is_empty());
    }

    /// Q: the 2026-11-07 live bug. `flows_idx`/`metrics_idx` were EMPTY when the catalog
    /// was built, so the nested-field sample found nothing; the catalog counted as
    /// complete, the field-less schema was cached and never rebuilt, and every
    /// panel on `"span_attributes.n"` failed with `No field named`. A json index
    /// whose sample is empty must keep the catalog incomplete and pick the
    /// fields up on the next retry once documents exist.
    #[tokio::test]
    async fn empty_json_index_gets_its_nested_fields_on_a_later_retry() {
        let mut server = mockito::Server::new_async().await;
        let _list = server
            .mock("GET", "/api/v1/indexes")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(list_body(&["ev"]))
            .create_async()
            .await;
        let _ev = server
            .mock("GET", "/api/v1/indexes/ev")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                json!({"index_config": {"doc_mapping": {"mode": "lenient", "field_mappings": [
                    {"name": "ts", "type": "datetime"}, {"name": "span_attributes", "type": "json"}]}}})
                    .to_string(),
            )
            .create_async()
            .await;
        let empty = server
            .mock("POST", "/api/v1/ev/search")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(json!({"num_hits": 0, "elapsed_time_micros": 1, "hits": []}).to_string())
            .create_async()
            .await;
        let ctx = SessionContext::new();
        // cache ON: the provisional meta must not be cached either.
        let conn = connector_with(
            &server.url(),
            json!({"cache_ttl_secs": 60, "catalog_retry_secs": 1}),
        );
        conn.register(&ctx).await.unwrap();
        let cols = |ctx: &SessionContext| {
            let ctx = ctx.clone();
            async move {
                let t = ctx
                    .catalog("qw")
                    .unwrap()
                    .schema("default")
                    .unwrap()
                    .table("ev")
                    .await
                    .unwrap()
                    .unwrap();
                t.schema()
                    .fields()
                    .iter()
                    .map(|f| f.name().clone())
                    .collect::<Vec<_>>()
            }
        };
        assert!(!cols(&ctx).await.contains(&"span_attributes.n".to_string()));

        empty.remove_async().await;
        let _full = server
            .mock("POST", "/api/v1/ev/search")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                json!({"num_hits": 1, "elapsed_time_micros": 1,
                       "hits": [{"ts": "2026-11-07T10:00:00Z", "span_attributes": {"n": "app"}}]})
                .to_string(),
            )
            .create_async()
            .await;
        // The empty build backed the next re-sample off (2 s at retry 1 s,
        // 1 s of slack in the due check): let that delay pass.
        tokio::time::sleep(Duration::from_millis(1300)).await;
        conn.register(&ctx).await.unwrap();
        assert!(
            cols(&ctx).await.contains(&"span_attributes.n".to_string()),
            "a retry after documents arrived must discover span_attributes.n"
        );
    }

    #[test]
    fn pending_backoff_grows_and_caps() {
        assert_eq!(pending_backoff(60, 1), Duration::from_secs(120));
        assert_eq!(pending_backoff(60, 2), Duration::from_secs(240));
        assert_eq!(pending_backoff(60, 4), Duration::from_secs(900));
        assert_eq!(pending_backoff(60, 500), Duration::from_secs(900));
        assert_eq!(pending_backoff(0, 1), Duration::from_secs(2));
    }

    /// An index that stays empty must not make every retry tick re-list and
    /// re-describe the whole catalog: the second `register` right after a
    /// pending-only build is skipped (backoff), so `list_indexes` is hit once.
    #[tokio::test]
    async fn permanently_empty_json_index_backs_off_instead_of_rebuilding_each_tick() {
        let mut server = mockito::Server::new_async().await;
        let list = server
            .mock("GET", "/api/v1/indexes")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(list_body(&["ev"]))
            .expect(1)
            .create_async()
            .await;
        let _ev = server
            .mock("GET", "/api/v1/indexes/ev")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(json_index_describe())
            .create_async()
            .await;
        let _empty = server
            .mock("POST", "/api/v1/ev/search")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(json!({"num_hits": 0, "elapsed_time_micros": 1, "hits": []}).to_string())
            .create_async()
            .await;
        let ctx = SessionContext::new();
        let conn = connector_with(&server.url(), json!({}));
        conn.register(&ctx).await.unwrap();
        conn.register(&ctx).await.unwrap();
        conn.register(&ctx).await.unwrap();
        list.assert_async().await;
    }

    fn json_index_describe() -> String {
        json!({"index_config": {"doc_mapping": {"mode": "strict", "timestamp_field": "ts", "field_mappings": [
            {"name": "ts", "type": "datetime", "fast": true}, {"name": "span_attributes", "type": "json"}]}}})
            .to_string()
    }

    async fn ev_columns(ctx: &SessionContext) -> Vec<String> {
        let t = ctx
            .catalog("qw")
            .unwrap()
            .schema("default")
            .unwrap()
            .table("ev")
            .await
            .unwrap()
            .unwrap();
        t.schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect()
    }

    /// 2026-11-07 (an SLA dashboard): `span_attributes.avg_delay` was in ~8% of `metrics_idx`'s
    /// documents but not in the first 5000 hits, so the catalog never had it. An
    /// index with more documents than the first sample returned gets time slices
    /// across its range: exactly 1 min/max aggregation + 4 slice searches extra
    /// (a constant bound), and the sparse field is found.
    #[tokio::test]
    async fn sparse_nested_field_is_found_by_bounded_time_slices() {
        use mockito::Matcher;
        let mut server = mockito::Server::new_async().await;
        let _list = server
            .mock("GET", "/api/v1/indexes")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(list_body(&["ev"]))
            .create_async()
            .await;
        let _ev = server
            .mock("GET", "/api/v1/indexes/ev")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(json_index_describe())
            .create_async()
            .await;
        let hdr = "content-type";
        // first sample: newest 5000 hits, no avg_delay, more documents matched than returned
        let first = server
            .mock("POST", "/api/v1/ev/search")
            .match_body(Matcher::PartialJson(json!({"max_hits": 5000})))
            .with_status(200)
            .with_header(hdr, "application/json")
            .with_body(
                json!({"num_hits": 90000, "elapsed_time_micros": 1,
                "hits": [{"ts": "2026-11-07T10:00:00Z", "span_attributes": {"n": "app"}}]})
                .to_string(),
            )
            .expect(1)
            .create_async()
            .await;
        let aggs = server
            .mock("POST", "/api/v1/ev/search")
            .match_body(Matcher::PartialJson(json!({"max_hits": 0})))
            .with_status(200)
            .with_header(hdr, "application/json")
            .with_body(
                json!({"num_hits": 90000, "elapsed_time_micros": 1, "hits": [],
                "aggregations": {"mn": {"value": 1.7940e18}, "mx": {"value": 1.7940e18 + 6.0e12}}})
                .to_string(),
            )
            .expect(1)
            .create_async()
            .await;
        let slices = server
            .mock("POST", "/api/v1/ev/search")
            .match_body(Matcher::PartialJson(json!({"max_hits": 1000})))
            .with_status(200)
            .with_header(hdr, "application/json")
            .with_body(
                json!({"num_hits": 1, "elapsed_time_micros": 1,
                "hits": [{"ts": "2026-11-07T09:00:00Z", "span_attributes": {"avg_delay": 3.5}}]})
                .to_string(),
            )
            .expect(4)
            .create_async()
            .await;
        let ctx = SessionContext::new();
        connector_with(&server.url(), json!({}))
            .register(&ctx)
            .await
            .unwrap();
        first.assert_async().await;
        aggs.assert_async().await;
        slices.assert_async().await;
        let cols = ev_columns(&ctx).await;
        assert!(cols.contains(&"span_attributes.n".to_string()));
        assert!(
            cols.contains(&"span_attributes.avg_delay".to_string()),
            "sparse field must be discovered: {cols:?}"
        );
    }

    /// An index the first sample already covers costs exactly one search, as before.
    #[tokio::test]
    async fn small_json_index_costs_one_search_no_slices() {
        let mut server = mockito::Server::new_async().await;
        let _list = server
            .mock("GET", "/api/v1/indexes")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(list_body(&["ev"]))
            .create_async()
            .await;
        let _ev = server
            .mock("GET", "/api/v1/indexes/ev")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(json_index_describe())
            .create_async()
            .await;
        let search = server
            .mock("POST", "/api/v1/ev/search")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                json!({"num_hits": 1, "elapsed_time_micros": 1,
                "hits": [{"ts": "2026-11-07T10:00:00Z", "span_attributes": {"n": "app"}}]})
                .to_string(),
            )
            .expect(1)
            .create_async()
            .await;
        let ctx = SessionContext::new();
        connector_with(&server.url(), json!({}))
            .register(&ctx)
            .await
            .unwrap();
        search.assert_async().await;
        assert!(ev_columns(&ctx)
            .await
            .contains(&"span_attributes.n".to_string()));
    }

    /// A later rebuild that lost a table to a failed `index_meta_for` (a
    /// flapping Quickwit) keeps the bigger catalog it already has.
    #[tokio::test]
    async fn rebuild_that_loses_tables_keeps_the_previous_catalog() {
        let mut server = mockito::Server::new_async().await;
        let _list = server
            .mock("GET", "/api/v1/indexes")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(list_body(&["a", "b"]))
            .create_async()
            .await;
        let _a = server
            .mock("GET", "/api/v1/indexes/a")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(describe_body())
            .create_async()
            .await;
        let b_ok = server
            .mock("GET", "/api/v1/indexes/b")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(describe_body())
            .create_async()
            .await;
        let ctx = SessionContext::new();
        let conn = connector_with(
            &server.url(),
            json!({"schema_refresh_secs": 1, "catalog_retry_secs": 0}),
        );
        conn.register(&ctx).await.unwrap();
        let names = |ctx: &SessionContext| {
            let mut n = ctx
                .catalog("qw")
                .unwrap()
                .schema("default")
                .unwrap()
                .table_names();
            n.sort();
            n
        };
        assert_eq!(names(&ctx), vec!["a".to_string(), "b".to_string()]);

        b_ok.remove_async().await;
        let _b_down = server
            .mock("GET", "/api/v1/indexes/b")
            .with_status(500)
            .create_async()
            .await;
        let capture = crate::test_support::WarnCapture::start();
        conn.register(&ctx).await.unwrap();
        assert_eq!(
            names(&ctx),
            vec!["a".to_string(), "b".to_string()],
            "must not shrink on a partial rebuild"
        );
        assert_eq!(
            capture
                .matching("keeping the previous 2-table catalog")
                .len(),
            1
        );
    }

    /// A retry that got no index at all must not replace a good catalog with
    /// an empty one.
    #[tokio::test]
    async fn rebuild_with_zero_indexes_keeps_the_previous_catalog() {
        let mut server = mockito::Server::new_async().await;
        let _list = server
            .mock("GET", "/api/v1/indexes")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(list_body(&["a"]))
            .create_async()
            .await;
        let a_ok = server
            .mock("GET", "/api/v1/indexes/a")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(describe_body())
            .create_async()
            .await;
        let ctx = SessionContext::new();
        let conn = connector_with(
            &server.url(),
            json!({"schema_refresh_secs": 1, "catalog_retry_secs": 0}),
        );
        conn.register(&ctx).await.unwrap();
        a_ok.remove_async().await;
        let _a_down = server
            .mock("GET", "/api/v1/indexes/a")
            .with_status(500)
            .create_async()
            .await;
        conn.register(&ctx).await.unwrap();
        assert_eq!(
            ctx.catalog("qw")
                .unwrap()
                .schema("default")
                .unwrap()
                .table_names(),
            vec!["a".to_string()]
        );
    }
}
