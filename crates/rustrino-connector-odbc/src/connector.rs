use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result};
use async_trait::async_trait;
use datafusion::prelude::SessionContext;
use datafusion_table_providers::common::DatabaseCatalogProvider;
use datafusion_table_providers::sql::db_connection_pool::odbcpool::ODBCPool;
use datafusion_table_providers::util::secrets::to_secret_map;
use rustrino_core::{Connector, ConnectorBuilder, ConnectorConfig};
use tracing::info;

/// ODBC connector — MS SQL Server, Hive, Oracle, Teradata ve ODBC destekli tüm veritabanları.
///
/// Tablolar `<catalog>.<schema>.<table>` 3-parça path'iyle erişilir.
/// Sistemde ilgili ODBC driver kurulu olmalıdır.
///
/// Parametreler (connector config `params` altında):
///   connection_string — standart ODBC connection string
///
/// Örnek MS SQL:
///   connection_string: "Driver={ODBC Driver 18 for SQL Server};Server=host,1433;Database=mydb;Uid=sa;Pwd=pass"
///
/// Örnek Hive:
///   connection_string: "Driver=/usr/lib/hive/lib/native/Linux-amd64-64/libhadoophive.so;HOST=hiveserver;PORT=10000"
pub struct OdbcConnector {
    name: String,
    connection_string: String,
    schema_refresh_secs: Option<u64>,
}

#[async_trait]
impl Connector for OdbcConnector {
    fn name(&self) -> &str {
        &self.name
    }

    fn kind(&self) -> &str {
        "odbc"
    }

    async fn register(&self, ctx: &SessionContext) -> Result<()> {
        let mut params: HashMap<String, String> = HashMap::new();
        params.insert(
            "connection_string".to_string(),
            self.connection_string.clone(),
        );
        let secret_params = to_secret_map(params);

        let pool = Arc::new(
            ODBCPool::new(secret_params).map_err(|e| anyhow::anyhow!("odbc pool init: {e}"))?,
        );

        let catalog = DatabaseCatalogProvider::try_new(pool)
            .await
            .map_err(|e| anyhow::anyhow!("odbc catalog provider: {e}"))?;

        ctx.register_catalog(&self.name, Arc::new(catalog));

        let preview: String = self.connection_string.chars().take(40).collect();
        info!(
            catalog = %self.name,
            connection_string = %preview,
            "ODBC connector hazır",
        );
        Ok(())
    }

    fn schema_refresh_secs(&self) -> Option<u64> {
        self.schema_refresh_secs
    }
}

pub struct OdbcBuilder;

impl ConnectorBuilder for OdbcBuilder {
    fn kind(&self) -> &'static str {
        "odbc"
    }

    fn build(&self, cfg: &ConnectorConfig) -> Result<Arc<dyn Connector>> {
        let connection_string: String = cfg
            .require_option("connection_string")
            .context("odbc `connection_string` zorunlu")?;

        let schema_refresh_secs: Option<u64> = cfg.option("schema_refresh_secs")?;

        Ok(Arc::new(OdbcConnector {
            name: cfg.catalog.clone(),
            connection_string,
            schema_refresh_secs,
        }))
    }
}
