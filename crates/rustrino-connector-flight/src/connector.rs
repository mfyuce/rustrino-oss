use std::sync::Arc;

use anyhow::{Context, Result};
use arrow_flight::sql::client::FlightSqlServiceClient;
use arrow_flight::sql::CommandGetTables;
use async_trait::async_trait;
use datafusion::arrow::array::StringArray;
use datafusion::catalog::{CatalogProvider, MemoryCatalogProvider, MemorySchemaProvider};
use datafusion::datasource::memory::MemTable;
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use rustrino_core::{Connector, ConnectorBuilder, ConnectorConfig};
use tonic::transport::Channel;
use tracing::info;

/// Arrow Flight SQL connector.
///
/// Spark, Dremio, Hive 4+, Ballista ve FlightSQL destekli herhangi bir servis.
/// FlightSQL `GetTables` ile otomatik tablo keşfi yapar.
///
/// Parametreler:
///   url      — gRPC endpoint (örn. "http://spark-master:15002")
///   username — kullanıcı adı (opsiyonel)
///   password — parola (veya password_env, opsiyonel)
pub struct FlightConnector {
    name: String,
    url: String,
    username: Option<String>,
    password: String,
    schema_refresh_secs: Option<u64>,
}

#[async_trait]
impl Connector for FlightConnector {
    fn name(&self) -> &str {
        &self.name
    }
    fn kind(&self) -> &str {
        "flight"
    }

    async fn register(&self, ctx: &SessionContext) -> Result<()> {
        let channel = Channel::from_shared(self.url.clone())
            .context("flight URL geçersiz")?
            .connect()
            .await
            .context("flight bağlantısı kurulamadı")?;

        let mut client = FlightSqlServiceClient::new(channel.clone());

        if let Some(user) = &self.username {
            client
                .handshake(user, &self.password)
                .await
                .context("flight handshake başarısız")?;
        }

        // GetTables → schema + tablo listesi
        let flight_info = client
            .get_tables(CommandGetTables {
                catalog: None,
                db_schema_filter_pattern: None,
                table_name_filter_pattern: None,
                table_types: vec!["TABLE".to_string(), "VIEW".to_string()],
                include_schema: false,
            })
            .await
            .context("flight GetTables başarısız")?;

        // Her endpoint için veriyi çek
        let mut all_batches = Vec::new();
        for ep in &flight_info.endpoint {
            if let Some(ticket) = &ep.ticket {
                let mut stream = client
                    .do_get(ticket.clone())
                    .await
                    .context("flight DoGet başarısız")?;
                while let Some(batch) = stream
                    .try_next()
                    .await
                    .context("flight stream okuma hatası")?
                {
                    all_batches.push(batch);
                }
            }
        }

        let catalog: Arc<dyn CatalogProvider> = Arc::new(MemoryCatalogProvider::new());

        for batch in &all_batches {
            // GetTables response: catalog(0), schema(1), table_name(2), table_type(3)
            if batch.num_columns() < 3 {
                continue;
            }
            let schema_col = batch.column(1).as_any().downcast_ref::<StringArray>();
            let table_col = batch.column(2).as_any().downcast_ref::<StringArray>();

            if let (Some(schemas), Some(tables)) = (schema_col, table_col) {
                for i in 0..batch.num_rows() {
                    let schema_name = schemas.value(i);
                    let table_name = tables.value(i);

                    if catalog.schema(schema_name).is_none() {
                        catalog
                            .register_schema(schema_name, Arc::new(MemorySchemaProvider::new()))
                            .ok();
                    }

                    // Her tablo için lazy SELECT * okuyacak bir MemTable proxy oluştur
                    // (ilk bağlantıda fetch eder, sonra cache'le)
                    let query = format!("SELECT * FROM \"{}\".\"{}\"", schema_name, table_name);
                    let mut tbl_client = FlightSqlServiceClient::new(channel.clone());
                    if let Some(user) = &self.username {
                        let _ = tbl_client.handshake(user, &self.password).await;
                    }

                    match fetch_as_memtable(&mut tbl_client, &query).await {
                        Ok(mem) => {
                            if let Some(sp) = catalog.schema(schema_name) {
                                sp.register_table(table_name.to_string(), Arc::new(mem))
                                    .ok();
                            }
                        }
                        Err(e) => tracing::warn!(
                            table = %table_name, error = %e, "flight tablo yüklenemedi"
                        ),
                    }
                }
            }
        }

        ctx.register_catalog(&self.name, catalog);
        info!(catalog = %self.name, url = %self.url, "Arrow Flight SQL connector hazır");
        Ok(())
    }

    fn schema_refresh_secs(&self) -> Option<u64> {
        self.schema_refresh_secs
    }
}

async fn fetch_as_memtable(
    client: &mut FlightSqlServiceClient<Channel>,
    query: &str,
) -> Result<MemTable> {
    let info = client
        .execute(query.to_string(), None)
        .await
        .context("flight execute başarısız")?;

    let mut batches = Vec::new();
    for ep in &info.endpoint {
        if let Some(ticket) = &ep.ticket {
            let mut stream = client.do_get(ticket.clone()).await?;
            while let Some(b) = stream.try_next().await? {
                batches.push(b);
            }
        }
    }

    if batches.is_empty() {
        return Err(anyhow::anyhow!("flight: boş sonuç"));
    }

    let schema = batches[0].schema();
    MemTable::try_new(schema, vec![batches])
        .map_err(|e| anyhow::anyhow!("MemTable oluşturulamadı: {}", e))
}

pub struct FlightBuilder;

impl ConnectorBuilder for FlightBuilder {
    fn kind(&self) -> &'static str {
        "flight"
    }

    fn build(&self, cfg: &ConnectorConfig) -> Result<Arc<dyn Connector>> {
        let url: String = cfg
            .option("url")?
            .context("flight `url` zorunlu (örn. http://host:15002)")?;
        let username: Option<String> = cfg.option("username")?;
        let mut password = cfg.option::<String>("password")?.unwrap_or_default();
        if let Some(env_name) = cfg.option::<String>("password_env")? {
            password = std::env::var(&env_name).with_context(|| {
                format!(
                    "flight password_env=`{env_name}` set değil (catalog={})",
                    cfg.catalog
                )
            })?;
        }
        let schema_refresh_secs: Option<u64> = cfg.option("schema_refresh_secs")?;

        Ok(Arc::new(FlightConnector {
            name: cfg.catalog.clone(),
            url,
            username,
            password,
            schema_refresh_secs,
        }))
    }
}
