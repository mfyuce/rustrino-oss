use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use async_trait::async_trait;
use datafusion::prelude::SessionContext;
use rustrino_core::{Connector, ConnectorBuilder, ConnectorConfig};
use tracing::{info, warn};

use crate::client::GraphQlClient;
use crate::introspect;
use crate::provider::{GraphQlTableProvider, TableDef};
use crate::tvf::GqlQueryTvf;

#[derive(Debug)]
pub struct GraphQlConnector {
    name: String,
    client: Arc<GraphQlClient>,
    tables: Vec<TableDef>,
    introspect: bool,
    /// 0 = OBJECT field'lar atlanır (default, mevcut davranış).
    /// 1 = bir seviye nested OBJECT field'lar keşfedilir (path="parent.child").
    nested_depth: u32,
}

impl GraphQlConnector {
    fn tvf_name(&self) -> String {
        if self.name == "gql" {
            "gql_query".to_string()
        } else {
            format!("{}_query", self.name)
        }
    }
}

#[async_trait]
impl Connector for GraphQlConnector {
    fn name(&self) -> &str {
        &self.name
    }

    fn kind(&self) -> &str {
        "graphql"
    }

    async fn register(&self, ctx: &SessionContext) -> Result<()> {
        let tvf_name = self.tvf_name();
        ctx.register_udtf(&tvf_name, Arc::new(GqlQueryTvf::new(self.client.clone())));

        let mut tables = self.tables.clone();
        if self.introspect {
            match self
                .client
                .execute(introspect::INTROSPECTION_QUERY, None)
                .await
            {
                Ok(resp) => match introspect::tables_from_introspection(&resp, self.nested_depth) {
                    Ok(discovered) => {
                        let n = discovered.len();
                        tables = introspect::merge_tables(discovered, self.tables.clone());
                        info!(catalog = %self.name, discovered = n, total = tables.len(),
                                  nested_depth = self.nested_depth,
                                  "graphql introspection: otomatik tablo keşfedildi");
                    }
                    Err(e) => warn!(catalog = %self.name, error = %e,
                            "graphql introspection parse başarısız — yalnızca config tabloları"),
                },
                Err(e) => warn!(catalog = %self.name, error = %e,
                    "graphql introspection isteği başarısız — yalnızca config tabloları"),
            }
        }

        for def in &tables {
            let provider = GraphQlTableProvider::new(self.client.clone(), def);
            ctx.register_table(def.name.as_str(), Arc::new(provider))
                .with_context(|| format!("graphql tablo register `{}`", def.name))?;
        }
        info!(
            catalog = %self.name,
            tvf = %tvf_name,
            tables = tables.len(),
            introspect = self.introspect,
            url = %self.client.url(),
            "graphql connector registered"
        );
        Ok(())
    }
}

pub struct GraphQlBuilder;

impl ConnectorBuilder for GraphQlBuilder {
    fn kind(&self) -> &'static str {
        "graphql"
    }

    fn build(&self, cfg: &ConnectorConfig) -> Result<Arc<dyn Connector>> {
        let url: String = cfg.require_option("url").context(
            "graphql `url` zorunlu (GraphQL endpoint, örn https://api.example.com/graphql)",
        )?;
        let connect_ms: u64 = cfg.option("connect_timeout_ms")?.unwrap_or(3_000);
        let read_ms: u64 = cfg.option("read_timeout_ms")?.unwrap_or(15_000);

        let bearer_token: Option<String> =
            if let Some(env_name) = cfg.option::<String>("auth_bearer_env")? {
                Some(std::env::var(&env_name).with_context(|| {
                    format!(
                        "graphql auth_bearer_env=`{env_name}` set değil (catalog={})",
                        cfg.catalog
                    )
                })?)
            } else {
                None
            };
        let extra_headers: Vec<(String, String)> = cfg
            .option::<HashMap<String, String>>("headers")?
            .unwrap_or_default()
            .into_iter()
            .collect();

        let client = GraphQlClient::new(
            &url,
            Duration::from_millis(connect_ms),
            Duration::from_millis(read_ms),
            bearer_token,
            extra_headers,
        )?;

        let tables: Vec<TableDef> = cfg.option("tables")?.unwrap_or_default();
        let introspect: bool = cfg.option("introspect")?.unwrap_or(false);
        let nested_depth: u32 = cfg.option("nested_depth")?.unwrap_or(0);

        Ok(Arc::new(GraphQlConnector {
            name: cfg.catalog.clone(),
            client: Arc::new(client),
            tables,
            introspect,
            nested_depth,
        }))
    }
}
