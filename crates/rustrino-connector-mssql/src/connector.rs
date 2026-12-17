use std::sync::Arc;

use anyhow::{Context, Result};
use async_trait::async_trait;
use datafusion::catalog::{CatalogProvider, MemoryCatalogProvider, MemorySchemaProvider};
use datafusion::prelude::SessionContext;
use rustrino_core::{Connector, ConnectorBuilder, ConnectorConfig};
use tiberius::{AuthMethod, Config, EncryptionLevel};
use tracing::info;

use crate::provider::{discover_tables, MssqlTableProvider};

/// MS SQL Server connector — native TDS driver (tiberius), ODBC sürücüsüne gerek yok.
///
/// Tablolar `<catalog>.<schema>.<table>` path'iyle erişilir.
/// Örnek: `SELECT * FROM mydb.dbo.users`
///
/// Parametreler (connector config'de doğrudan, `params` altında değil):
///   host       — SQL Server host (default: localhost)
///   port       — port (default: 1433)
///   database   — veritabanı adı
///   user       — kullanıcı adı (SQL auth)
///   password   — parola (veya password_env)
///   trust_cert — "true" → self-signed sertifikalara izin ver
pub struct MssqlConnector {
    name: String,
    config: Config,
    schema_refresh_secs: Option<u64>,
}

#[async_trait]
impl Connector for MssqlConnector {
    fn name(&self) -> &str {
        &self.name
    }
    fn kind(&self) -> &str {
        "mssql"
    }

    async fn register(&self, ctx: &SessionContext) -> Result<()> {
        let tables = discover_tables(&self.config)
            .await
            .context("mssql tablo keşfi başarısız")?;

        let catalog: Arc<dyn CatalogProvider> = Arc::new(MemoryCatalogProvider::new());

        for (schema_name, table_name, arrow_schema) in tables {
            // Şema provider'ı bul veya oluştur
            if catalog.schema(&schema_name).is_none() {
                catalog
                    .register_schema(&schema_name, Arc::new(MemorySchemaProvider::new()))
                    .map_err(|e| anyhow::anyhow!("schema kayıt hatası {}: {}", schema_name, e))?;
            }
            let schema_provider = catalog
                .schema(&schema_name)
                .context(format!("schema '{}' bulunamadı", schema_name))?;

            let table_ref = format!("[{}].[{}]", schema_name, table_name);
            schema_provider
                .register_table(
                    table_name.clone(),
                    Arc::new(MssqlTableProvider::new(
                        arrow_schema,
                        self.config.clone(),
                        table_ref,
                    )),
                )
                .map_err(|e| anyhow::anyhow!("tablo kayıt hatası {}: {}", table_name, e))?;
        }

        ctx.register_catalog(&self.name, catalog);
        info!(catalog = %self.name, "MS SQL connector hazır");
        Ok(())
    }

    fn schema_refresh_secs(&self) -> Option<u64> {
        self.schema_refresh_secs
    }
}

pub struct MssqlBuilder;

impl ConnectorBuilder for MssqlBuilder {
    fn kind(&self) -> &'static str {
        "mssql"
    }

    fn build(&self, cfg: &ConnectorConfig) -> Result<Arc<dyn Connector>> {
        let host: String = cfg
            .option("host")?
            .unwrap_or_else(|| "localhost".to_string());
        let port: u16 = cfg.option::<u16>("port")?.unwrap_or(1433);
        let database: Option<String> = cfg.option("database")?;
        let user: Option<String> = cfg.option("user")?;
        let trust_cert: bool = cfg
            .option::<String>("trust_cert")?
            .map(|v| v == "true")
            .unwrap_or(false);

        let mut pass = cfg.option::<String>("password")?.unwrap_or_default();
        if let Some(env_name) = cfg.option::<String>("password_env")? {
            pass = std::env::var(&env_name).with_context(|| {
                format!(
                    "mssql password_env=`{env_name}` set değil (catalog={})",
                    cfg.catalog
                )
            })?;
        }

        let mut config = Config::new();
        config.host(&host);
        config.port(port);
        if let Some(db) = database {
            config.database(db);
        }
        if let Some(u) = user {
            config.authentication(AuthMethod::sql_server(u, pass));
        }
        if trust_cert {
            config.trust_cert();
        }
        config.encryption(EncryptionLevel::NotSupported);

        let schema_refresh_secs: Option<u64> = cfg.option("schema_refresh_secs")?;

        Ok(Arc::new(MssqlConnector {
            name: cfg.catalog.clone(),
            config,
            schema_refresh_secs,
        }))
    }
}
