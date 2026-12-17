//! Iggy connector — config, builder, register.

use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use async_trait::async_trait;
use datafusion::prelude::SessionContext;
use rustrino_core::supervise::spawn_supervised;
use rustrino_core::{Connector, ConnectorBuilder, ConnectorConfig, HybridBuffer};
use tracing::info;

use crate::provider::{IggyTableProvider, TableDef};
use crate::subscriber::run_subscriber;

#[derive(Debug)]
pub struct IggyConnector {
    name: String,
    url: String,
    tables: Vec<TableDef>,
}

#[async_trait]
impl Connector for IggyConnector {
    fn name(&self) -> &str {
        &self.name
    }
    fn kind(&self) -> &str {
        "iggy"
    }

    async fn register(&self, ctx: &SessionContext) -> Result<()> {
        for def in &self.tables {
            let buffer = Arc::new(Mutex::new(HybridBuffer::new(def.max_rows, def.ttl_secs)));
            let provider = IggyTableProvider::new(Arc::clone(&buffer), def);
            ctx.register_table(def.name.as_str(), Arc::new(provider))
                .with_context(|| format!("iggy tablo register `{}`", def.name))?;

            info!(
                catalog = %self.name,
                stream = %def.stream,
                topic = %def.topic,
                table = %def.name,
                "Iggy tablo registered, subscriber başlatılıyor"
            );

            // Supervised: a panic in the subscriber restarts it (with backoff)
            // instead of ending it silently and leaving the table stale.
            let (url, table, catalog) = (self.url.clone(), def.clone(), self.name.clone());
            spawn_supervised(
                format!("iggy-subscriber:{}.{}", self.name, def.name),
                None,
                move || {
                    run_subscriber(
                        url.clone(),
                        table.clone(),
                        Arc::clone(&buffer),
                        catalog.clone(),
                    )
                },
            );
        }
        Ok(())
    }
}

pub struct IggyBuilder;

impl ConnectorBuilder for IggyBuilder {
    fn kind(&self) -> &'static str {
        "iggy"
    }

    fn build(&self, cfg: &ConnectorConfig) -> Result<Arc<dyn Connector>> {
        let url: String = cfg
            .require_option("url")
            .context("iggy `url` zorunlu (örn iggy://iggy:iggy@host:8090)")?;
        let tables: Vec<TableDef> = cfg.option("tables")?.unwrap_or_default();

        Ok(Arc::new(IggyConnector {
            name: cfg.catalog.clone(),
            url,
            tables,
        }))
    }
}
