use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result};
use async_trait::async_trait;
use datafusion::prelude::SessionContext;
use datafusion_table_providers::common::DatabaseCatalogProvider;
use datafusion_table_providers::sql::db_connection_pool::mysqlpool::MySQLConnectionPool;
use datafusion_table_providers::util::secrets::to_secret_map;
use rustrino_core::{Connector, ConnectorBuilder, ConnectorConfig};
use tracing::info;

/// MySQL connector.
///
/// Tablolar `<catalog>.<schema>.<table>` 3-parça path'iyle erişilir
/// (`SELECT * FROM mydb.myschema.users`). Postgres connector ile aynı
/// DatabaseCatalogProvider mekanizmasını kullanır; sadece pool tipi farklı.
///
/// Parametreler (connector config `params` altında):
///   host, user, db, pass, tcp_port, sslmode, pool_min, pool_max
///   veya tek satır `connection_string: "mysql://user:pass@host/db"`
pub struct MysqlConnector {
    name: String,
    params: HashMap<String, String>,
    schema_refresh_secs: Option<u64>,
}

#[async_trait]
impl Connector for MysqlConnector {
    fn name(&self) -> &str {
        &self.name
    }

    fn kind(&self) -> &str {
        "mysql"
    }

    async fn register(&self, ctx: &SessionContext) -> Result<()> {
        let secret_params = to_secret_map(self.params.clone());

        let pool = Arc::new(MySQLConnectionPool::new(secret_params).await.map_err(|e| {
            let mut chain = format!("mysql pool init: {e}");
            let mut cur: Option<&dyn std::error::Error> = std::error::Error::source(&e);
            while let Some(s) = cur {
                chain.push_str(&format!("\n  caused by: {s}"));
                cur = s.source();
            }
            anyhow::anyhow!(chain)
        })?);

        let catalog = DatabaseCatalogProvider::try_new(pool)
            .await
            .map_err(|e| anyhow::anyhow!("mysql catalog provider: {e}"))?;

        ctx.register_catalog(&self.name, Arc::new(catalog));

        info!(
            catalog = %self.name,
            host = %self.params.get("host").map(String::as_str).unwrap_or("?"),
            db = %self.params.get("db").map(String::as_str).unwrap_or("?"),
            "MySQL connector hazır",
        );
        Ok(())
    }

    fn schema_refresh_secs(&self) -> Option<u64> {
        self.schema_refresh_secs
    }
}

pub struct MysqlBuilder;

impl ConnectorBuilder for MysqlBuilder {
    fn kind(&self) -> &'static str {
        "mysql"
    }

    fn build(&self, cfg: &ConnectorConfig) -> Result<Arc<dyn Connector>> {
        let mut params: HashMap<String, String> = cfg
            .require_option("params")
            .context("mysql `params` zorunlu (host/user/db/tcp_port/... veya connection_string)")?;

        if let Some(env_name) = cfg.option::<String>("password_env")? {
            let pass = std::env::var(&env_name).with_context(|| {
                format!(
                    "mysql password_env=`{env_name}` set değil (catalog={})",
                    cfg.catalog
                )
            })?;
            params.insert("pass".to_string(), pass);
        }

        let schema_refresh_secs: Option<u64> = cfg.option("schema_refresh_secs")?;

        Ok(Arc::new(MysqlConnector {
            name: cfg.catalog.clone(),
            params,
            schema_refresh_secs,
        }))
    }
}
