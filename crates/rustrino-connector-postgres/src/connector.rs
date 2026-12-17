use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result};
use async_trait::async_trait;
use datafusion::prelude::SessionContext;
use datafusion_table_providers::common::DatabaseCatalogProvider;
use datafusion_table_providers::sql::db_connection_pool::postgrespool::PostgresConnectionPool;
use datafusion_table_providers::util::secrets::to_secret_map;
use datafusion_table_providers::UnsupportedTypeAction;
use rustrino_core::{Connector, ConnectorBuilder, ConnectorConfig};
use tracing::info;

/// Postgres connector.
///
/// Tablolar `<catalog>.<schema>.<table>` 3-parça path'iyle erişilir
/// (`SELECT * FROM pg.public.users`). Hiçbir TVF kullanılmaz; native
/// DataFusion catalog mekanizması (`SessionContext::register_catalog`)
/// üzerinden tüm Postgres veritabanı schema'ları DataFusion'da görünür.
///
/// Connection pool (`bb8-postgres`) async olduğu için pool ve catalog
/// provider [`Connector::register`] içinde — yani async context'te —
/// oluşturulur. Builder sadece params'ı tutar.
pub struct PostgresConnector {
    name: String,
    /// Postgres bağlantı parametreleri (`host`, `user`, `db`, `port`,
    /// `sslmode`, `pass`, ...). `password_env` set edilmişse `pass`
    /// alanı runtime'da env'den doldurulur.
    params: HashMap<String, String>,
    /// R10d: periyodik schema yenileme aralığı (saniye). `Some(n)`
    /// ise `ConnectorRegistry::start_refresh_tasks` her `n` saniyede
    /// `register(&ctx)` tekrar çağırır → DataFusion catalog overwrite
    /// edilir, yeni Postgres tabloları runtime'da görünür hale gelir.
    /// `None` veya `Some(0)` → devre dışı (default).
    schema_refresh_secs: Option<u64>,
}

#[async_trait]
impl Connector for PostgresConnector {
    fn name(&self) -> &str {
        &self.name
    }

    fn kind(&self) -> &str {
        "postgres"
    }

    async fn register(&self, ctx: &SessionContext) -> Result<()> {
        let secret_params = to_secret_map(self.params.clone());

        let pool = Arc::new(
            PostgresConnectionPool::new(secret_params)
                .await
                .map(|p| p.with_unsupported_type_action(UnsupportedTypeAction::String))
                .map_err(|e| {
                    let mut chain = format!("postgres pool init: {e}");
                    let mut cur: Option<&dyn std::error::Error> = std::error::Error::source(&e);
                    while let Some(s) = cur {
                        chain.push_str(&format!("\n  caused by: {s}"));
                        cur = s.source();
                    }
                    anyhow::anyhow!(chain)
                })?,
        );

        let catalog = DatabaseCatalogProvider::try_new(pool)
            .await
            .map_err(|e| anyhow::anyhow!("postgres catalog provider: {e}"))?;

        ctx.register_catalog(&self.name, Arc::new(catalog));

        info!(
            catalog = %self.name,
            host = %self.params.get("host").map(String::as_str).unwrap_or("?"),
            db = %self.params.get("db").map(String::as_str).unwrap_or("?"),
            "Postgres connector hazır",
        );
        Ok(())
    }

    fn schema_refresh_secs(&self) -> Option<u64> {
        self.schema_refresh_secs
    }
}

pub struct PostgresBuilder;

impl ConnectorBuilder for PostgresBuilder {
    fn kind(&self) -> &'static str {
        "postgres"
    }

    fn build(&self, cfg: &ConnectorConfig) -> Result<Arc<dyn Connector>> {
        let mut params: HashMap<String, String> = cfg
            .require_option("params")
            .context("postgres `params` zorunlu (host/user/db/port/sslmode/...)")?;

        if let Some(env_name) = cfg.option::<String>("password_env")? {
            let pass = std::env::var(&env_name).with_context(|| {
                format!(
                    "postgres password_env=`{env_name}` set değil (catalog={})",
                    cfg.catalog
                )
            })?;
            params.insert("pass".to_string(), pass);
        }

        let schema_refresh_secs: Option<u64> = cfg.option("schema_refresh_secs")?;

        Ok(Arc::new(PostgresConnector {
            name: cfg.catalog.clone(),
            params,
            schema_refresh_secs,
        }))
    }
}
