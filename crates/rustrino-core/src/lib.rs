//! rustrino-core: Connector trait, config loader, registry.
//!
//! Connector mimarisi minimal tutuluyor: bir [`Connector`], adı verilen
//! [`SessionContext`] üzerine kendi tablo / TVF / UDF tanımlarını kaydetmekle
//! yükümlü. Configuration `conf/connectors/*.json` dosyalarından okunur.
//!
//! Faz 3+'da gerçek connector'lar (`quickwit`, `postgres`, ...) burada
//! tanımlı [`ConnectorBuilder`]'ı implement ederek kayıt olur.

pub mod align;
pub mod config;
pub mod connector;
pub mod flatten;
pub mod registry;
pub mod streaming;
pub mod supervise;
pub mod sync;

pub use align::align_batch_to_schema;
pub use config::{load_connectors_dir, ConnectorConfig};
pub use connector::{Connector, ConnectorBuilder};
pub use flatten::{json_to_record_batch, json_to_record_batch_multi, rows_from_value};
pub use registry::ConnectorRegistry;
pub use streaming::HybridBuffer;

pub const NAME: &str = "rustrino-core";
