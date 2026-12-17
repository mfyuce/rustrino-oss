//! rustrino-connector-mqtt: MQTT connector (IoT V06, Faz 3).
//!
//! **Mimari**: Background subscriber task → per-topic hybrid ring buffer →
//! snapshot-at-query TableProvider. DataFusion pull modeli ile uyumlu.
//!
//! - Her topic → ayrı SQL tablo (Arroyo DDL stili, `tables` config).
//! - Buffer politikası: max_rows + TTL hybrid, drop-oldest (tam dolduğunda).
//! - SELECT: sorgu anındaki buffer snapshot'ı döner (sonlu, bounded).
//! - MQTT 3.1.1 (`rumqttc::AsyncClient`) + MQTT 5.0 (`rumqttc::v5`).
//! - Payload: JSON (default), CBOR (CoAP crate'inden reuse), UTF-8 raw.
//!
//! Config örn:
//! ```json
//! { "kind": "mqtt", "catalog": "telemetry",
//!   "options": {
//!     "host": "192.168.1.100", "port": 1883,
//!     "client_id": "rustrino-001", "protocol": "v311",
//!     "tables": [
//!       { "name": "temperature",
//!         "topic": "sensors/+/temperature",
//!         "columns": [{"name":"device","type":"string"},{"name":"value","type":"float"}],
//!         "format": "json", "max_rows": 10000, "ttl_secs": 3600 }
//!     ]
//!   }
//! }
//! ```

pub mod connector;
pub mod provider;
pub mod subscriber;
pub mod topic;

pub use connector::{MqttBuilder, MqttConnector};
pub use provider::TableDef;

pub const NAME: &str = "rustrino-connector-mqtt";
