use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use async_trait::async_trait;
use datafusion::prelude::SessionContext;
use rustrino_core::supervise::spawn_supervised;
use rustrino_core::{Connector, ConnectorBuilder, ConnectorConfig};
use serde::Deserialize;
use tracing::info;

use crate::provider::{MqttTableProvider, TableDef};
use crate::subscriber::{make_topic_buffer, run_v311, run_v5, TopicBuffer};

/// MQTT protokol versiyonu.
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum ProtocolVersion {
    /// MQTT 3.1.1 (default).
    #[default]
    #[serde(alias = "311", alias = "v311", alias = "3.1.1")]
    V311,
    /// MQTT 5.0.
    #[serde(alias = "5", alias = "v5", alias = "5.0")]
    V5,
}

/// QoS seviyesi.
#[derive(Debug, Clone, Deserialize, Default)]
pub enum QosLevel {
    #[serde(rename = "0")]
    AtMostOnce,
    #[default]
    #[serde(rename = "1")]
    AtLeastOnce,
    #[serde(rename = "2")]
    ExactlyOnce,
}

impl From<QosLevel> for rumqttc::QoS {
    fn from(q: QosLevel) -> Self {
        match q {
            QosLevel::AtMostOnce => rumqttc::QoS::AtMostOnce,
            QosLevel::AtLeastOnce => rumqttc::QoS::AtLeastOnce,
            QosLevel::ExactlyOnce => rumqttc::QoS::ExactlyOnce,
        }
    }
}

#[derive(Debug)]
pub struct MqttConnector {
    name: String,
    host: String,
    port: u16,
    client_id: String,
    username: Option<String>,
    password: Option<String>,
    protocol: ProtocolVersion,
    qos: rumqttc::QoS,
    keep_alive_secs: u64,
    tables: Vec<TableDef>,
}

#[async_trait]
impl Connector for MqttConnector {
    fn name(&self) -> &str {
        &self.name
    }
    fn kind(&self) -> &str {
        "mqtt"
    }

    async fn register(&self, ctx: &SessionContext) -> Result<()> {
        // Per-topic buffer'ları oluştur + TableProvider'ları kaydet
        let mut topic_buffers: Vec<Arc<TopicBuffer>> = Vec::with_capacity(self.tables.len());
        for def in &self.tables {
            let tb = make_topic_buffer(def);
            let provider = MqttTableProvider::new(Arc::clone(&tb.buffer), def);
            ctx.register_table(def.name.as_str(), Arc::new(provider))
                .with_context(|| format!("mqtt tablo register `{}`", def.name))?;
            topic_buffers.push(tb);
        }

        info!(
            catalog = %self.name,
            host = %self.host,
            port = self.port,
            tables = self.tables.len(),
            "MQTT connector registered, subscriber başlatılıyor"
        );

        // Subscriber background task başlat
        let catalog = self.name.clone();
        let qos = self.qos;
        let host = self.host.clone();
        let port = self.port;
        let client_id = self.client_id.clone();
        let keep_alive = Duration::from_secs(self.keep_alive_secs);
        let username = self.username.clone();
        let password = self.password.clone();

        // Supervised: a panic in the subscriber loop restarts it (with backoff)
        // instead of ending it silently. The client and event loop are not
        // reusable after a panic mid-poll, so every run builds a fresh pair
        // from the same options (and re-subscribes, as at startup).
        let task = format!("mqtt-subscriber:{catalog}");
        match self.protocol {
            ProtocolVersion::V311 => {
                let mut opts = rumqttc::MqttOptions::new(&client_id, &host, port);
                opts.set_keep_alive(keep_alive);
                if let (Some(u), Some(p)) = (&username, &password) {
                    opts.set_credentials(u, p);
                }
                spawn_supervised(task, None, move || {
                    let (client, eventloop) = rumqttc::AsyncClient::new(opts.clone(), 128);
                    run_v311(
                        client,
                        eventloop,
                        topic_buffers.clone(),
                        qos,
                        catalog.clone(),
                    )
                });
            }
            ProtocolVersion::V5 => {
                let mut opts = rumqttc::v5::MqttOptions::new(&client_id, &host, port);
                opts.set_keep_alive(keep_alive);
                if let (Some(u), Some(p)) = (&username, &password) {
                    opts.set_credentials(u, p);
                }
                spawn_supervised(task, None, move || {
                    let (client, eventloop) = rumqttc::v5::AsyncClient::new(opts.clone(), 128);
                    run_v5(
                        client,
                        eventloop,
                        topic_buffers.clone(),
                        qos,
                        catalog.clone(),
                    )
                });
            }
        }

        Ok(())
    }
}

pub struct MqttBuilder;

impl ConnectorBuilder for MqttBuilder {
    fn kind(&self) -> &'static str {
        "mqtt"
    }

    fn build(&self, cfg: &ConnectorConfig) -> Result<Arc<dyn Connector>> {
        let host: String = cfg
            .require_option("host")
            .context("mqtt `host` zorunlu (örn 192.168.1.100)")?;
        let port: u16 = cfg.option("port")?.unwrap_or(1883);
        let client_id: String = cfg
            .option("client_id")?
            .unwrap_or_else(|| format!("rustrino-{}", cfg.catalog));
        let username: Option<String> = cfg.option("username")?;
        let password: Option<String> = cfg.option("password")?;
        let protocol: ProtocolVersion = cfg.option("protocol")?.unwrap_or_default();
        let qos_level: QosLevel = cfg.option("qos")?.unwrap_or_default();
        let keep_alive_secs: u64 = cfg.option("keep_alive_secs")?.unwrap_or(60);
        let tables: Vec<TableDef> = cfg.option("tables")?.unwrap_or_default();

        Ok(Arc::new(MqttConnector {
            name: cfg.catalog.clone(),
            host,
            port,
            client_id,
            username,
            password,
            protocol,
            qos: qos_level.into(),
            keep_alive_secs,
            tables,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustrino_core::ConnectorRegistry;

    /// `max_rows: 0` makes `HybridBuffer::new` panic (its `assert!`) inside
    /// `register()`, before any network activity. A real panic path for the
    /// registry's register catch: no broker is needed.
    fn zero_max_rows_config() -> ConnectorConfig {
        serde_json::from_value(serde_json::json!({
            "kind": "mqtt",
            "catalog": "mq",
            "options": {
                "host": "127.0.0.1",
                "port": 1,
                "tables": [{"name": "t", "topic": "a/#", "max_rows": 0}]
            }
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn a_register_panic_from_config_is_recorded_not_fatal() {
        // OLD code path: the plain `register()` call panics (it unwound out
        // of the old register_all, i.e. out of server startup).
        let conn = MqttBuilder.build(&zero_max_rows_config()).unwrap();
        let joined = tokio::spawn(async move { conn.register(&SessionContext::new()).await }).await;
        assert!(joined.unwrap_err().is_panic());

        // NEW: register_all records it like a register error and continues.
        let mut reg = ConnectorRegistry::new();
        reg.add_builder(Box::new(MqttBuilder));
        reg.instantiate(&[zero_max_rows_config()]).unwrap();
        reg.register_all(&SessionContext::new())
            .await
            .expect("a non-critical connector's panic must not fail startup");
        let failed = reg.failed.lock().unwrap().clone();
        assert_eq!(failed.len(), 1, "{failed:?}");
        assert_eq!((failed[0].0.as_str(), failed[0].1.as_str()), ("mq", "mqtt"));
        assert!(
            failed[0].2.contains("panicked") && failed[0].2.contains("max_rows > 0"),
            "{failed:?}"
        );
    }
}
