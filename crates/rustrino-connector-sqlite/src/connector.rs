use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use async_trait::async_trait;
use datafusion::prelude::SessionContext;
use datafusion_table_providers::common::DatabaseCatalogProvider;
use datafusion_table_providers::sql::db_connection_pool::sqlitepool::SqliteConnectionPoolFactory;
use datafusion_table_providers::sql::db_connection_pool::Mode;
use rustrino_core::{Connector, ConnectorBuilder, ConnectorConfig};
use tracing::info;

/// Read-only SQLite connector.
///
/// Bir `.db` dosyasındaki tüm tablolar `<catalog>.main.<table>` path'iyle
/// erişilir (`SELECT * FROM gfn.main.dashboard`). TVF yok; postgres
/// connector ile birebir aynı pattern.
///
/// SQLite native sync; `SqliteConnectionPool` `tokio-rusqlite` üzerinden
/// async sarmalama yapıyor, dolayısıyla async-from-sync ekstra yapıştırma
/// gerekmez — pool ve catalog provider [`Connector::register`] içinde
/// (async context) oluşturulur.
pub struct SqliteConnector {
    name: String,
    path: String,
    busy_timeout: Duration,
    schema_refresh_secs: Option<u64>,
}

#[async_trait]
impl Connector for SqliteConnector {
    fn name(&self) -> &str {
        &self.name
    }

    fn kind(&self) -> &str {
        "sqlite"
    }

    async fn register(&self, ctx: &SessionContext) -> Result<()> {
        let factory = SqliteConnectionPoolFactory::new(&self.path, Mode::File, self.busy_timeout);
        let pool = Arc::new(
            factory
                .build()
                .await
                .map_err(|e| anyhow::anyhow!("sqlite pool init ({}): {e}", self.path))?,
        );

        let catalog = DatabaseCatalogProvider::try_new(pool)
            .await
            .map_err(|e| anyhow::anyhow!("sqlite catalog provider: {e}"))?;

        ctx.register_catalog(&self.name, Arc::new(catalog));

        info!(
            catalog = %self.name,
            path = %self.path,
            "SQLite connector hazır",
        );
        Ok(())
    }

    fn schema_refresh_secs(&self) -> Option<u64> {
        self.schema_refresh_secs
    }
}

pub struct SqliteBuilder;

impl ConnectorBuilder for SqliteBuilder {
    fn kind(&self) -> &'static str {
        "sqlite"
    }

    fn build(&self, cfg: &ConnectorConfig) -> Result<Arc<dyn Connector>> {
        let path: String = cfg
            .require_option("path")
            .context("sqlite `path` zorunlu (e.g. /var/lib/grafana/grafana.db)")?;

        let busy_ms: u64 = cfg.option("busy_timeout_ms")?.unwrap_or(5_000);
        let schema_refresh_secs: Option<u64> = cfg.option("schema_refresh_secs")?;

        Ok(Arc::new(SqliteConnector {
            name: cfg.catalog.clone(),
            path,
            busy_timeout: Duration::from_millis(busy_ms),
            schema_refresh_secs,
        }))
    }
}
