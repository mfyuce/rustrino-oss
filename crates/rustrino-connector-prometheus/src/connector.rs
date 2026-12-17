use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use async_trait::async_trait;
use datafusion::prelude::SessionContext;
use rustrino_core::{Connector, ConnectorBuilder, ConnectorConfig};
use tracing::info;

use crate::client::PrometheusClient;
use crate::tvf::{PromInstantTvf, PromRangeTvf};

#[derive(Debug)]
pub struct PrometheusConnector {
    name: String,
    client: Arc<PrometheusClient>,
}

impl PrometheusConnector {
    /// Catalog "prom" ise → `prom_instant`/`prom_query`; aksi halde
    /// `<catalog>_instant`/`<catalog>_query`.
    fn tvf_name(&self, suffix: &str) -> String {
        if self.name == "prom" {
            format!("prom_{suffix}")
        } else {
            format!("{}_{suffix}", self.name)
        }
    }
}

#[async_trait]
impl Connector for PrometheusConnector {
    fn name(&self) -> &str {
        &self.name
    }

    fn kind(&self) -> &str {
        "prometheus"
    }

    async fn register(&self, ctx: &SessionContext) -> Result<()> {
        let instant = PromInstantTvf::new(self.client.clone());
        let range = PromRangeTvf::new(self.client.clone());

        let instant_name = self.tvf_name("instant");
        let range_name = self.tvf_name("query");
        ctx.register_udtf(&instant_name, Arc::new(instant));
        ctx.register_udtf(&range_name, Arc::new(range));

        info!(
            catalog = %self.name,
            url = %self.client.base_url(),
            instant_tvf = %instant_name,
            range_tvf = %range_name,
            "Prometheus connector hazır"
        );
        Ok(())
    }
}

pub struct PrometheusBuilder;

impl ConnectorBuilder for PrometheusBuilder {
    fn kind(&self) -> &'static str {
        "prometheus"
    }

    fn build(&self, cfg: &ConnectorConfig) -> Result<Arc<dyn Connector>> {
        let url: String = cfg
            .require_option("url")
            .context("prometheus `url` zorunlu (örn. http://localhost:9090)")?;
        let connect_ms: u64 = cfg.option("connect_timeout_ms")?.unwrap_or(3_000);
        let read_ms: u64 = cfg.option("read_timeout_ms")?.unwrap_or(15_000);

        let client = PrometheusClient::new(
            &url,
            Duration::from_millis(connect_ms),
            Duration::from_millis(read_ms),
        )?;

        Ok(Arc::new(PrometheusConnector {
            name: cfg.catalog.clone(),
            client: Arc::new(client),
        }))
    }
}
