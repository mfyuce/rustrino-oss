use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use datafusion::prelude::SessionContext;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tracing::{error, info, warn};

use crate::config::ConnectorConfig;
use crate::connector::{Connector, ConnectorBuilder};
use crate::supervise::{catch_panic, spawn_supervised};
use crate::sync::LockRecover;

/// `(catalog, kind, error)` of the connectors whose last register failed.
type FailedList = Arc<std::sync::Mutex<Vec<(String, String, String)>>>;

/// Seconds between re-registration attempts of a connector whose first
/// `register` failed (env `RUSTRINO_CONNECTOR_RETRY_SECS`, `0` = off).
const DEFAULT_REGISTRATION_RETRY_SECS: u64 = 60;

/// `/healthz` verdict: only a failed *critical* connector makes the pod
/// unhealthy. A non-critical one is degraded (reported by `/healthz` text and
/// `/info`), never a liveness-restart: restarting the pod does not fix a
/// dependency that is down, and the registration retry task heals it.
pub fn has_critical_failure(
    failed: &[(String, String, String)],
    critical: &HashSet<String>,
) -> bool {
    failed
        .iter()
        .any(|(catalog, _, _)| critical.contains(catalog))
}

/// Bilinen connector tiplerini tutan ve config kayıtlarından örnek üreten kayıt defteri.
///
/// Tipik kullanım:
///
/// 1. Server başlangıcında her connector crate'i bir [`ConnectorBuilder`] kaydeder
///    (`registry.add_builder(Box::new(QuickwitBuilder))`).
/// 2. `conf/connectors/*.json` taranır → [`ConnectorConfig`] listesi.
/// 3. `registry.instantiate(&configs)` her config için doğru builder'ı bulup
///    [`Connector`] üretir.
/// 4. `registry.register_all(&ctx)` her connector'ı `SessionContext`'e kaydeder.
#[derive(Default)]
pub struct ConnectorRegistry {
    builders: HashMap<&'static str, Box<dyn ConnectorBuilder>>,
    instances: Vec<(Arc<dyn Connector>, bool)>,
    pub failed: Arc<std::sync::Mutex<Vec<(String, String, String)>>>,
    /// Test/programmatic override of the registration retry interval.
    registration_retry_secs: Option<u64>,
}

impl ConnectorRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Bir connector tipi için builder kaydet.
    pub fn add_builder(&mut self, builder: Box<dyn ConnectorBuilder>) {
        let kind = builder.kind();
        if self.builders.insert(kind, builder).is_some() {
            tracing::warn!(kind, "ConnectorBuilder üzerine yazıldı");
        }
    }

    /// Verilen config listesinden connector instance'ları üret.
    pub fn instantiate(&mut self, configs: &[ConnectorConfig]) -> Result<()> {
        for cfg in configs {
            let builder = self
                .builders
                .get(cfg.kind.as_str())
                .ok_or_else(|| anyhow!("bilinmeyen connector kind: {}", cfg.kind))?;
            let inst = builder
                .build(cfg)
                .with_context(|| format!("connector build hatası (catalog={})", cfg.catalog))?;
            info!(catalog = %cfg.catalog, kind = %cfg.kind, critical = cfg.critical, "connector örneklendi");
            self.instances.push((inst, cfg.critical));
        }
        Ok(())
    }

    /// Doğrudan örneklenmiş bir connector ekle (test/programmatic kullanım).
    pub fn add_instance(&mut self, instance: Arc<dyn Connector>, is_critical: bool) {
        self.instances.push((instance, is_critical));
    }

    /// Tüm connector'ları `ctx`'e kaydet.
    ///
    /// A connector whose `register` panics is handled like one that returned
    /// an error (recorded in `failed`; skipped if non-critical, `Err` if
    /// critical) instead of unwinding out of startup.
    pub async fn register_all(&self, ctx: &SessionContext) -> Result<()> {
        for (c, is_critical) in &self.instances {
            if let Err(e) = register_catching(c.as_ref(), ctx).await {
                let err_msg = format!("connector register hatası: {} ({})", c.name(), c.kind());
                warn!(error = %e, "{}", err_msg);
                self.failed.lock_recover().push((
                    c.name().to_string(),
                    c.kind().to_string(),
                    e.to_string(),
                ));
                if *is_critical {
                    return Err(e.context(err_msg));
                }
                continue;
            }
            // Connector'a ait optimizer kurallarını kur (ör. R07 pushdown).
            // register() refresh'te tekrar çağrılabilir ama optimizer_rules
            // yalnızca burada (startup'ta bir kez) eklenir.
            for rule in c.optimizer_rules() {
                ctx.add_optimizer_rule(rule);
            }
            info!(catalog = %c.name(), kind = %c.kind(), "connector kaydedildi");
        }
        Ok(())
    }

    /// Catalog names of the connectors configured `critical`.
    pub fn critical_catalogs(&self) -> HashSet<String> {
        self.instances
            .iter()
            .filter(|(_, critical)| *critical)
            .map(|(c, _)| c.name().to_string())
            .collect()
    }

    /// Override the registration retry interval (default: env
    /// `RUSTRINO_CONNECTOR_RETRY_SECS`, else 60 s; `0` = off).
    pub fn set_registration_retry_secs(&mut self, secs: u64) {
        self.registration_retry_secs = Some(secs);
    }

    fn registration_retry_secs(&self) -> u64 {
        self.registration_retry_secs.unwrap_or_else(|| {
            std::env::var("RUSTRINO_CONNECTOR_RETRY_SECS")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(DEFAULT_REGISTRATION_RETRY_SECS)
        })
    }

    /// Kayıtlı connector instance sayısı.
    pub fn len(&self) -> usize {
        self.instances.len()
    }

    pub fn is_empty(&self) -> bool {
        self.instances.is_empty()
    }

    /// Kayıtlı connector'ların `(catalog_name, kind)` özeti — `/info` HTTP
    /// endpoint'i için. `Connector` trait'in dynamic dispatch'inden
    /// owned `String`'ler kopyalanır (snapshot).
    pub fn summary(&self) -> Vec<(String, String)> {
        self.instances
            .iter()
            .map(|(c, _)| (c.name().to_string(), c.kind().to_string()))
            .collect()
    }

    /// `Connector::schema_refresh_secs() = Some(>0)` döndüren her connector
    /// için bir background task spawn et — her `n` saniyede `register(&ctx)`
    /// tekrar çağrılır (yeni tablo/sütun runtime'da görünür). `shutdown`
    /// `notify_waiters()` ile çağrıldığında task'lar loop'tan çıkar.
    /// Başlatılan `JoinHandle`'lar caller'a döner; server kapanışta
    /// `tokio::join!` ile temiz beklenebilir.
    ///
    /// Each loop runs under [`spawn_supervised`] (task name
    /// `schema-refresh:<catalog>`): a panic inside one `register` call is
    /// recorded in `failed` like a register error and the loop keeps ticking;
    /// any other panic restarts the loop with backoff instead of ending it
    /// silently. `shutdown` is observed by the supervisor, which aborts the
    /// loop even in the middle of a `register` call (the previous in-loop
    /// `notified()` missed a `notify_waiters()` sent during a `register`, so
    /// the task, and the caller awaiting its handle, never finished).
    pub fn start_refresh_tasks(
        &self,
        ctx: Arc<SessionContext>,
        shutdown: Arc<Notify>,
    ) -> Vec<JoinHandle<()>> {
        let mut handles = Vec::new();
        for (c, _) in &self.instances {
            let secs = c.schema_refresh_secs().unwrap_or(0);
            if secs == 0 {
                continue;
            }
            let conn = c.clone();
            let ctx = ctx.clone();
            let failed = self.failed.clone();
            let task = format!("schema-refresh:{}", conn.name());
            let handle = spawn_supervised(task, Some(shutdown.clone()), move || {
                refresh_loop(conn.clone(), ctx.clone(), failed.clone(), secs)
            });
            handles.push(handle);
        }

        // A connector whose first `register` failed (e.g. its database was
        // unreachable while the pod started) is registered again every
        // `registration_retry_secs` until it succeeds. Without this a
        // non-critical failure stays until a restart, and `/healthz` no
        // longer forces one.
        let retry_secs = self.registration_retry_secs();
        if retry_secs > 0 {
            let pending: HashSet<String> = self
                .failed
                .lock_recover()
                .iter()
                .map(|(c, _, _)| c.clone())
                .collect();
            for (c, _) in &self.instances {
                if !pending.contains(c.name()) {
                    continue;
                }
                let conn = c.clone();
                let ctx = ctx.clone();
                let failed = self.failed.clone();
                let task = format!("registration-retry:{}", conn.name());
                handles.push(spawn_supervised(task, Some(shutdown.clone()), move || {
                    registration_retry_loop(conn.clone(), ctx.clone(), failed.clone(), retry_secs)
                }));
            }
        }
        handles
    }
}

/// Re-register a connector that failed at startup every `secs` seconds until
/// it succeeds (then its optimizer rules are installed, which `register_all`
/// skipped, and the failure entry is removed). A returned run ends supervision.
async fn registration_retry_loop(
    conn: Arc<dyn Connector>,
    ctx: Arc<SessionContext>,
    failed: FailedList,
    secs: u64,
) {
    info!(
        catalog = %conn.name(),
        kind = %conn.kind(),
        interval_secs = secs,
        "registration retry task başladı (ilk register başarısız olmuştu)"
    );
    let mut tick = tokio::time::interval(Duration::from_secs(secs));
    tick.tick().await; // first tick is immediate: skip, startup just tried
    loop {
        tick.tick().await;
        match register_catching(conn.as_ref(), &ctx).await {
            Ok(()) => {
                for rule in conn.optimizer_rules() {
                    ctx.add_optimizer_rule(rule);
                }
                failed.lock_recover().retain(|(c, _, _)| c != conn.name());
                info!(catalog = %conn.name(), kind = %conn.kind(), "connector kaydedildi (yeniden denemeyle)");
                return;
            }
            Err(e) => {
                warn!(
                    catalog = %conn.name(),
                    kind = %conn.kind(),
                    error = %e,
                    "registration retry fail — {secs} sn sonra tekrar denenecek"
                );
                let mut f = failed.lock_recover();
                f.retain(|(c, _, _)| c != conn.name());
                f.push((
                    conn.name().to_string(),
                    conn.kind().to_string(),
                    e.to_string(),
                ));
            }
        }
    }
}

/// `conn.register(ctx)` with a panic inside it turned into an error of this
/// call (logged once here, counted in `supervise::supervised_panics()`), so
/// callers record it in `failed` like any other register error.
async fn register_catching(conn: &dyn Connector, ctx: &SessionContext) -> Result<()> {
    match catch_panic(conn.register(ctx)).await {
        Ok(result) => result,
        Err(panic) => {
            error!(
                catalog = %conn.name(),
                kind = %conn.kind(),
                panic = %panic,
                "connector register panicked; treated as a register error"
            );
            Err(anyhow!("connector register panicked: {panic}"))
        }
    }
}

/// One supervised run of a connector's schema refresh: every `secs` seconds
/// `register(&ctx)` again. Shutdown is handled by the supervisor around it.
async fn refresh_loop(
    conn: Arc<dyn Connector>,
    ctx: Arc<SessionContext>,
    failed: FailedList,
    secs: u64,
) {
    info!(
        catalog = %conn.name(),
        kind = %conn.kind(),
        interval_secs = secs,
        "schema refresh task başladı"
    );
    let mut tick = tokio::time::interval(Duration::from_secs(secs));
    tick.tick().await; // ilk tick anlık — atla, register zaten yapıldı.
    loop {
        tick.tick().await;
        if let Err(e) = register_catching(conn.as_ref(), &ctx).await {
            warn!(
                catalog = %conn.name(),
                kind = %conn.kind(),
                error = %e,
                "schema refresh fail — sonraki tick'te tekrar denenecek"
            );
            let mut f = failed.lock_recover();
            f.retain(|(c, _, _)| c != conn.name());
            f.push((
                conn.name().to_string(),
                conn.kind().to_string(),
                e.to_string(),
            ));
        } else {
            info!(
                catalog = %conn.name(),
                kind = %conn.kind(),
                "schema refresh OK"
            );
            failed.lock_recover().retain(|(c, _, _)| c != conn.name());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Call `n` of `register` (1-based) sleeps `register_secs`, then panics
    /// if `n` is in `panic_on`.
    struct FakeConnector {
        name: &'static str,
        refresh_secs: Option<u64>,
        panic_on: &'static [usize],
        register_secs: u64,
        calls: AtomicUsize,
    }

    impl FakeConnector {
        fn new(
            name: &'static str,
            refresh_secs: Option<u64>,
            panic_on: &'static [usize],
            register_secs: u64,
        ) -> Arc<Self> {
            Arc::new(Self {
                name,
                refresh_secs,
                panic_on,
                register_secs,
                calls: AtomicUsize::new(0),
            })
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }
    }

    #[async_trait]
    impl Connector for FakeConnector {
        fn name(&self) -> &str {
            self.name
        }
        fn kind(&self) -> &str {
            "fake"
        }
        async fn register(&self, _ctx: &SessionContext) -> Result<()> {
            let n = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            if self.register_secs > 0 {
                tokio::time::sleep(Duration::from_secs(self.register_secs)).await;
            }
            if self.panic_on.contains(&n) {
                panic!("fake register panics on call {n} (test)");
            }
            Ok(())
        }
        fn schema_refresh_secs(&self) -> Option<u64> {
            self.refresh_secs
        }
    }

    #[tokio::test(start_paused = true)]
    async fn refresh_loop_survives_a_panicking_register() {
        let fake = FakeConnector::new("cat_a", Some(10), &[1], 0);
        let mut reg = ConnectorRegistry::new();
        reg.add_instance(fake.clone(), false);
        let ctx = Arc::new(SessionContext::new());
        let shutdown = Arc::new(Notify::new());
        let handles = reg.start_refresh_tasks(Arc::clone(&ctx), Arc::clone(&shutdown));
        assert_eq!(handles.len(), 1);

        // t = 10 s: refresh #1 panics and is recorded like a register error.
        tokio::time::sleep(Duration::from_millis(10_500)).await;
        assert_eq!(fake.calls(), 1);
        let failed = reg.failed.lock().unwrap().clone();
        assert_eq!(failed.len(), 1, "{failed:?}");
        assert_eq!(
            (failed[0].0.as_str(), failed[0].1.as_str()),
            ("cat_a", "fake")
        );
        assert!(
            failed[0].2.contains("panicked") && failed[0].2.contains("call 1"),
            "{failed:?}"
        );

        // t = 20 s / 30 s: the same loop kept ticking; #2 clears the entry.
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(fake.calls(), 2);
        assert!(reg.failed.lock().unwrap().is_empty());
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(fake.calls(), 3);
        assert!(!handles[0].is_finished());

        shutdown.notify_waiters();
        for h in handles {
            h.await.unwrap();
        }

        // OLD code path (the loop before this change): plain tokio::spawn,
        // unguarded `conn.register(&ctx).await`. The panic ends the task:
        // nothing is recorded in `failed` and no later tick ever runs.
        let old_fake = FakeConnector::new("cat_old", Some(10), &[1], 0);
        let old_failed: FailedList = Default::default();
        let (conn, old_ctx, old_list) = (old_fake.clone(), Arc::clone(&ctx), old_failed.clone());
        let old = tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(10));
            tick.tick().await;
            loop {
                tick.tick().await;
                if let Err(e) = conn.register(&old_ctx).await {
                    let entry = (
                        conn.name().to_string(),
                        conn.kind().to_string(),
                        e.to_string(),
                    );
                    old_list.lock().unwrap().push(entry);
                }
            }
        });
        tokio::time::sleep(Duration::from_secs(35)).await;
        assert!(
            old.await.unwrap_err().is_panic(),
            "old loop: died with the panic"
        );
        assert_eq!(old_fake.calls(), 1, "old loop: no refresh after the panic");
        assert!(
            old_failed.lock().unwrap().is_empty(),
            "old loop: panic not recorded"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_during_an_inflight_refresh_is_not_lost() {
        // register takes 5 s; the refresh at t = 10 s is in flight at t = 12 s.
        let fake = FakeConnector::new("cat_slow", Some(10), &[], 5);
        let mut reg = ConnectorRegistry::new();
        reg.add_instance(fake.clone(), false);
        let ctx = Arc::new(SessionContext::new());
        let shutdown = Arc::new(Notify::new());
        let handles = reg.start_refresh_tasks(Arc::clone(&ctx), Arc::clone(&shutdown));
        tokio::time::sleep(Duration::from_secs(12)).await;
        assert_eq!(fake.calls(), 1, "refresh #1 is in flight");
        shutdown.notify_waiters();
        for h in handles {
            tokio::time::timeout(Duration::from_secs(60), h)
                .await
                .expect("refresh task must stop on shutdown")
                .unwrap();
        }

        // OLD code path: `select!` on `shutdown.notified()` per iteration;
        // the notification arrives while the tick arm runs `register`, no
        // `Notified` exists at that moment, and the loop never ends.
        let old_fake = FakeConnector::new("cat_slow_old", Some(10), &[], 5);
        let old_shutdown = Arc::new(Notify::new());
        let (conn, old_ctx, sd) = (
            old_fake.clone(),
            Arc::clone(&ctx),
            Arc::clone(&old_shutdown),
        );
        let old = tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(10));
            tick.tick().await;
            loop {
                tokio::select! {
                    _ = tick.tick() => { let _ = conn.register(&old_ctx).await; }
                    _ = sd.notified() => break,
                }
            }
        });
        tokio::time::sleep(Duration::from_secs(12)).await;
        assert_eq!(old_fake.calls(), 1, "old refresh #1 is in flight");
        old_shutdown.notify_waiters();
        tokio::time::sleep(Duration::from_secs(3600)).await;
        assert!(
            !old.is_finished(),
            "old loop: shutdown lost, never finishes"
        );
        old.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn a_poisoned_failed_list_is_recovered_at_startup_and_in_refresh() {
        // Calls 1 (register_all) and 2 (first refresh) panic, call 3 succeeds.
        let bad = FakeConnector::new("cat_bad", Some(10), &[1, 2], 0);
        let mut reg = ConnectorRegistry::new();
        reg.add_instance(bad.clone(), false);
        let f = Arc::clone(&reg.failed);
        let joined = std::thread::spawn(move || {
            let _guard = f.lock().unwrap();
            panic!("panic while holding the failed list (test)");
        })
        .join();
        assert!(joined.is_err() && reg.failed.is_poisoned());

        // OLD code path: `failed.lock().unwrap()` (register_all and both
        // refresh-loop sites) panics on the poisoned list.
        let old = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            reg.failed.lock().unwrap().len()
        }));
        assert!(old.is_err());

        // NEW: startup records the failure ...
        let ctx = Arc::new(SessionContext::new());
        reg.register_all(&ctx).await.unwrap();
        let failed = reg.failed.lock_recover().clone();
        assert_eq!(failed.len(), 1);
        assert!(failed[0].2.contains("call 1"), "{failed:?}");

        // ... the refresh loop replaces it (t = 10 s) and clears it (t = 20 s).
        let shutdown = Arc::new(Notify::new());
        let handles = reg.start_refresh_tasks(Arc::clone(&ctx), Arc::clone(&shutdown));
        tokio::time::sleep(Duration::from_millis(10_500)).await;
        assert_eq!(bad.calls(), 2);
        let failed = reg.failed.lock_recover().clone();
        assert_eq!(failed.len(), 1);
        assert!(failed[0].2.contains("call 2"), "{failed:?}");
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(bad.calls(), 3);
        assert!(reg.failed.lock_recover().is_empty());
        shutdown.notify_waiters();
        for h in handles {
            h.await.unwrap();
        }
    }

    #[tokio::test]
    async fn register_all_treats_a_panicking_register_as_a_register_error() {
        let ctx = SessionContext::new();

        // Non-critical: recorded and skipped; the next connector still registers.
        let bad = FakeConnector::new("cat_bad", None, &[1], 0);
        let good = FakeConnector::new("cat_good", None, &[], 0);
        let mut reg = ConnectorRegistry::new();
        reg.add_instance(bad.clone(), false);
        reg.add_instance(good.clone(), false);
        reg.register_all(&ctx)
            .await
            .expect("non-critical panic must not fail startup");
        assert_eq!((bad.calls(), good.calls()), (1, 1));
        let failed = reg.failed.lock().unwrap().clone();
        assert_eq!(failed.len(), 1, "{failed:?}");
        assert_eq!(failed[0].0, "cat_bad");
        assert!(failed[0].2.contains("panicked"), "{failed:?}");

        // Critical: an error (not a panic) comes back.
        let crit = FakeConnector::new("cat_crit", None, &[1], 0);
        let mut reg = ConnectorRegistry::new();
        reg.add_instance(crit, true);
        let err = reg.register_all(&ctx).await.unwrap_err();
        assert!(format!("{err:#}").contains("panicked"), "{err:#}");

        // OLD code path: the unguarded `c.register(ctx).await` of the old
        // register_all unwinds out of the awaiting task.
        let old = FakeConnector::new("cat_old", None, &[1], 0);
        let joined = tokio::spawn(async move { old.register(&SessionContext::new()).await }).await;
        assert!(joined.unwrap_err().is_panic());
    }

    // ── a connector that failed at startup heals without a restart ──
    //
    // 2026-11-03: the tenant Postgres registration failed on a DNS error at
    // boot; `/healthz` went 500 for any failed connector and the liveness
    // probe killed the pod 120 s later. A non-critical failure is now only
    // degraded, so something must retry the registration.

    #[test]
    fn healthz_verdict_counts_only_critical_failures() {
        let entry = |c: &str| (c.to_string(), "postgres".to_string(), "dns".to_string());
        let critical: HashSet<String> = ["core".to_string()].into();
        assert!(!has_critical_failure(&[], &critical));
        assert!(!has_critical_failure(
            &[entry("tenant"), entry("qw")],
            &critical
        ));
        assert!(has_critical_failure(
            &[entry("tenant"), entry("core")],
            &critical
        ));
        assert!(!has_critical_failure(&[entry("core")], &HashSet::new()));
    }

    #[test]
    fn critical_catalogs_lists_only_the_critical_instances() {
        let mut reg = ConnectorRegistry::new();
        reg.add_instance(FakeConnector::new("core", None, &[], 0), true);
        reg.add_instance(FakeConnector::new("tenant", None, &[], 0), false);
        assert_eq!(reg.critical_catalogs(), HashSet::from(["core".to_string()]));
    }

    /// Default interval (60 s): call 1 (startup) fails, the retry task's
    /// first attempt at t = 60 s fails again, the second at t = 120 s works,
    /// the failure entry is gone and the task has ended.
    #[tokio::test(start_paused = true)]
    async fn failed_connector_is_re_registered_until_it_succeeds() {
        let fake = FakeConnector::new("tenant", None, &[1, 2], 0);
        let mut reg = ConnectorRegistry::new();
        reg.add_instance(fake.clone(), false);
        let ctx = Arc::new(SessionContext::new());
        reg.register_all(&ctx)
            .await
            .expect("non-critical failure does not stop startup");
        assert_eq!(fake.calls(), 1);
        assert_eq!(reg.failed.lock().unwrap().len(), 1);

        let shutdown = Arc::new(Notify::new());
        let handles = reg.start_refresh_tasks(Arc::clone(&ctx), Arc::clone(&shutdown));
        assert_eq!(handles.len(), 1, "a failed connector needs a retry task");

        tokio::time::sleep(Duration::from_millis(60_500)).await;
        assert_eq!(fake.calls(), 2, "first retry at 60 s");
        assert_eq!(reg.failed.lock().unwrap().len(), 1, "still failing");
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(fake.calls(), 3, "second retry at 120 s");
        assert!(
            reg.failed.lock().unwrap().is_empty(),
            "healed: entry removed"
        );
        tokio::time::timeout(Duration::from_secs(5), async {
            for h in handles {
                h.await.unwrap();
            }
        })
        .await
        .expect("the retry task ends once the connector registered");
        tokio::time::sleep(Duration::from_secs(300)).await;
        assert_eq!(fake.calls(), 3, "no more attempts after success");
    }

    #[tokio::test(start_paused = true)]
    async fn healthy_connectors_get_no_retry_task_and_retry_can_be_turned_off() {
        let ok = FakeConnector::new("ok", None, &[], 0);
        let mut reg = ConnectorRegistry::new();
        reg.add_instance(ok, false);
        let ctx = Arc::new(SessionContext::new());
        reg.register_all(&ctx).await.unwrap();
        let shutdown = Arc::new(Notify::new());
        assert!(reg
            .start_refresh_tasks(Arc::clone(&ctx), Arc::clone(&shutdown))
            .is_empty());

        let bad = FakeConnector::new("bad", None, &[1], 0);
        let mut reg = ConnectorRegistry::new();
        reg.add_instance(bad, false);
        reg.set_registration_retry_secs(0);
        reg.register_all(&ctx).await.unwrap();
        assert!(
            reg.start_refresh_tasks(ctx, shutdown).is_empty(),
            "retry off: no task"
        );
    }
}
