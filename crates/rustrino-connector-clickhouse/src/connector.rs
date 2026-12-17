use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result};
use async_trait::async_trait;
use datafusion::prelude::SessionContext;
use datafusion_table_providers::common::DatabaseCatalogProvider;
use datafusion_table_providers::sql::db_connection_pool::clickhousepool::ClickHouseConnectionPool;
use datafusion_table_providers::util::secrets::to_secret_map;
use rustrino_core::{Connector, ConnectorBuilder, ConnectorConfig};
use tracing::info;

/// ClickHouse connector.
///
/// Tablolar `<catalog>.<database>.<table>` 3-parça path'iyle erişilir
/// (`SELECT * FROM ch.default.events`). DatabaseCatalogProvider üzerinden
/// tüm ClickHouse veritabanları DataFusion'da görünür.
///
/// Parametreler (connector config `params` altında):
///   url      — ClickHouse HTTP endpoint (default: http://localhost:8123)
///   user     — kullanıcı adı
///   password — parola (veya password_env)
///   database — varsayılan veritabanı (opsiyonel)
pub struct ClickHouseConnector {
    name: String,
    params: HashMap<String, String>,
    schema_refresh_secs: Option<u64>,
}

#[async_trait]
impl Connector for ClickHouseConnector {
    fn name(&self) -> &str {
        &self.name
    }

    fn kind(&self) -> &str {
        "clickhouse"
    }

    async fn register(&self, ctx: &SessionContext) -> Result<()> {
        let secret_params = to_secret_map(self.params.clone());

        let pool = Arc::new(
            ClickHouseConnectionPool::new(secret_params)
                .await
                .map_err(|e| anyhow::anyhow!("clickhouse pool init: {e}"))?,
        );

        let catalog = DatabaseCatalogProvider::try_new(pool)
            .await
            .map_err(|e| anyhow::anyhow!("clickhouse catalog provider: {e}"))?;

        ctx.register_catalog(&self.name, Arc::new(catalog));

        info!(
            catalog = %self.name,
            url = %self.params.get("url").map(String::as_str).unwrap_or("http://localhost:8123"),
            "ClickHouse connector hazır",
        );
        Ok(())
    }

    fn schema_refresh_secs(&self) -> Option<u64> {
        self.schema_refresh_secs
    }
}

pub struct ClickHouseBuilder;

impl ConnectorBuilder for ClickHouseBuilder {
    fn kind(&self) -> &'static str {
        "clickhouse"
    }

    fn build(&self, cfg: &ConnectorConfig) -> Result<Arc<dyn Connector>> {
        let mut params: HashMap<String, String> = cfg
            .require_option("params")
            .context("clickhouse `params` zorunlu (url/user/password/database)")?;

        if let Some(env_name) = cfg.option::<String>("password_env")? {
            let pass = std::env::var(&env_name).with_context(|| {
                format!(
                    "clickhouse password_env=`{env_name}` set değil (catalog={})",
                    cfg.catalog
                )
            })?;
            params.insert("password".to_string(), pass);
        }

        let schema_refresh_secs: Option<u64> = cfg.option("schema_refresh_secs")?;

        Ok(Arc::new(ClickHouseConnector {
            name: cfg.catalog.clone(),
            params,
            schema_refresh_secs,
        }))
    }
}
