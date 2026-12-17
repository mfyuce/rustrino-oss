use std::sync::{Arc, RwLock};

use anyhow::{Context, Result};
use async_trait::async_trait;
use datafusion::prelude::SessionContext;
use rustrino_core::supervise::spawn_supervised;
use rustrino_core::{Connector, ConnectorBuilder, ConnectorConfig, HybridBuffer};
use tracing::info;

use crate::client::CoapClient;
use crate::observe::{start_observe, CoapObserveTableProvider, ObserveTableDef};
use crate::provider::{CoapTableProvider, TableDef};
use crate::tvf::CoapGetTvf;

#[derive(Debug)]
pub struct CoapConnector {
    name: String,
    client: Arc<CoapClient>,
    /// GET tabloları (istek/yanıt, static config).
    tables: Vec<TableDef>,
    /// Observe tabloları (RFC 7641 streaming, background subscriber).
    observe_tables: Vec<ObserveTableDef>,
}

#[async_trait]
impl Connector for CoapConnector {
    fn name(&self) -> &str {
        &self.name
    }
    fn kind(&self) -> &str {
        "coap"
    }

    async fn register(&self, ctx: &SessionContext) -> Result<()> {
        let tvf_name = if self.name == "coap" {
            "coap_get".to_string()
        } else {
            format!("{}_get", self.name)
        };
        ctx.register_udtf(&tvf_name, Arc::new(CoapGetTvf::new(self.client.clone())));

        // GET tabloları
        for def in &self.tables {
            let provider = CoapTableProvider::new(self.client.clone(), def);
            ctx.register_table(def.name.as_str(), Arc::new(provider))
                .with_context(|| format!("coap GET tablo register `{}`", def.name))?;
        }

        // Observe tabloları — her biri için buffer + TableProvider + background task
        for def in &self.observe_tables {
            let buffer = Arc::new(RwLock::new(HybridBuffer::new(def.max_rows, def.ttl_secs)));
            let provider = CoapObserveTableProvider::new(Arc::clone(&buffer), def);
            ctx.register_table(def.name.as_str(), Arc::new(provider))
                .with_context(|| format!("coap observe tablo register `{}`", def.name))?;

            // Supervised: a panic in the observe loop restarts it with backoff
            // instead of ending it silently (panics in the notification
            // handler are contained inside the handler, see observe.rs).
            let url = def.url.clone();
            let fmt = def.format.clone();
            let cat = self.name.clone();
            spawn_supervised(
                format!("coap-observe:{}.{}", self.name, def.name),
                None,
                move || start_observe(url.clone(), Arc::clone(&buffer), fmt.clone(), cat.clone()),
            );
        }

        info!(
            catalog = %self.name,
            tvf = %tvf_name,
            get_tables = self.tables.len(),
            observe_tables = self.observe_tables.len(),
            host = %self.client.base_url(),
            "coap connector registered"
        );
        Ok(())
    }
}

pub struct CoapBuilder;

impl ConnectorBuilder for CoapBuilder {
    fn kind(&self) -> &'static str {
        "coap"
    }

    fn build(&self, cfg: &ConnectorConfig) -> Result<Arc<dyn Connector>> {
        let host: String = cfg
            .require_option("host")
            .context("coap `host` zorunlu (örn coap://192.168.1.100:5683)")?;
        let timeout_ms: u64 = cfg.option("request_timeout_ms")?.unwrap_or(5_000);

        let tables: Vec<TableDef> = cfg.option("tables")?.unwrap_or_default();
        let observe_tables: Vec<ObserveTableDef> =
            cfg.option("observe_tables")?.unwrap_or_default();

        let client = CoapClient::new(&host, timeout_ms);

        Ok(Arc::new(CoapConnector {
            name: cfg.catalog.clone(),
            client: Arc::new(client),
            tables,
            observe_tables,
        }))
    }
}
