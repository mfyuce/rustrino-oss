use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use datafusion::prelude::SessionContext;
use datafusion_table_providers::common::DatabaseCatalogProvider;
use datafusion_table_providers::sql::db_connection_pool::duckdbpool::DuckDbConnectionPool;
use datafusion_table_providers::UnsupportedTypeAction;
use duckdb::AccessMode;
use rustrino_core::{Connector, ConnectorBuilder, ConnectorConfig};
use tracing::info;

/// DuckDB connector.
///
/// Lokal veya in-memory DuckDB veritabanına bağlanır. DuckDB, Parquet, CSV ve
/// S3/R2 dosyalarını SQL ile sorgulayabildiği için "federated analytics" için
/// güçlü bir connector.
///
/// Parametreler (connector config'de doğrudan, `params` altında değil):
///   path        — DuckDB dosya yolu (default veya ":memory:" → in-memory)
///   access_mode — "read_only" | "read_write" | "automatic" (default: read_only)
///
/// Örnek connector config:
///   kind: duckdb
///   catalog: analytics
///   path: /data/analytics.duckdb
///   access_mode: read_only
pub struct DuckDbConnector {
    name: String,
    pool: Arc<DuckDbConnectionPool>,
    schema_refresh_secs: Option<u64>,
}

#[async_trait]
impl Connector for DuckDbConnector {
    fn name(&self) -> &str {
        &self.name
    }
    fn kind(&self) -> &str {
        "duckdb"
    }

    async fn register(&self, ctx: &SessionContext) -> Result<()> {
        let catalog = DatabaseCatalogProvider::try_new(self.pool.clone())
            .await
            .map_err(|e| anyhow::anyhow!("duckdb catalog provider: {e}"))?;

        ctx.register_catalog(&self.name, Arc::new(catalog));
        info!(catalog = %self.name, "DuckDB connector hazır");
        Ok(())
    }

    fn schema_refresh_secs(&self) -> Option<u64> {
        self.schema_refresh_secs
    }
}

pub struct DuckDbBuilder;

impl ConnectorBuilder for DuckDbBuilder {
    fn kind(&self) -> &'static str {
        "duckdb"
    }

    fn build(&self, cfg: &ConnectorConfig) -> Result<Arc<dyn Connector>> {
        let path: Option<String> = cfg.option("path")?;
        let access_mode_str: String = cfg
            .option("access_mode")?
            .unwrap_or_else(|| "read_only".to_string());

        let access_mode = match access_mode_str.as_str() {
            "read_only" | "ro" => AccessMode::ReadOnly,
            "read_write" | "rw" => AccessMode::ReadWrite,
            _ => AccessMode::Automatic,
        };

        let pool = match path.as_deref() {
            None | Some("") | Some(":memory:") => DuckDbConnectionPool::new_memory()
                .map_err(|e| anyhow::anyhow!("duckdb memory pool: {e}"))?,
            Some(p) => DuckDbConnectionPool::new_file(p, &access_mode)
                .map_err(|e| anyhow::anyhow!("duckdb file pool '{}': {}", p, e))?,
        };

        let pool = Arc::new(pool.with_unsupported_type_action(UnsupportedTypeAction::String));

        let schema_refresh_secs: Option<u64> = cfg.option("schema_refresh_secs")?;

        Ok(Arc::new(DuckDbConnector {
            name: cfg.catalog.clone(),
            pool,
            schema_refresh_secs,
        }))
    }
}
