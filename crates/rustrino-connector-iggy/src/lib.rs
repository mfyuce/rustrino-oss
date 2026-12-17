//! rustrino-connector-iggy: Apache Iggy connector (IoT streaming).
//!
//! **Mimari**: Background subscriber task → per-topic hybrid ring buffer →
//! snapshot-at-query TableProvider. MQTT connector ile aynı HybridBuffer pattern.
//!
//! - Her (stream, topic) çifti → ayrı SQL tablo (`tables` config).
//! - Buffer: max_rows + TTL hybrid, drop-oldest.
//! - SELECT: sorgu anındaki snapshot döner (bounded).
//! - Schema: user-defined kolonlar + `iggy_offset` (Int64) + `iggy_partition` (Int32).
//! - Protokol: `iggy://` (TCP) | `iggy+tls://` (TLS) | `iggy+quic://` (QUIC)
//!
//! Config örn:
//! ```json
//! { "kind": "iggy", "catalog": "events",
//!   "options": {
//!     "url": "iggy://iggy:iggy@iggy:8090",
//!     "tables": [
//!       { "name": "k8s_events",
//!         "stream": "platform",
//!         "topic": "k8s-events",
//!         "partition": 1,
//!         "consumer_name": "rustrino",
//!         "columns": [
//!           {"name":"namespace","type":"string"},
//!           {"name":"reason","type":"string"},
//!           {"name":"message","type":"string"}
//!         ],
//!         "format": "json", "max_rows": 50000, "ttl_secs": 86400 }
//!     ]
//!   }
//! }
//! ```
//!
//! SQL örn:
//! ```sql
//! SELECT iggy_offset, iggy_partition, namespace, reason, message
//! FROM events.default.k8s_events
//! WHERE namespace = 'kube-system'
//! ORDER BY iggy_offset DESC
//! LIMIT 100
//! ```

pub mod connector;
pub mod provider;
pub mod subscriber;

pub use connector::{IggyBuilder, IggyConnector};
pub use provider::TableDef;

pub const NAME: &str = "rustrino-connector-iggy";
