//! rustrino-connector-coap: CoAP GET connector (IoT V06, Faz 2).
//!
//! `coap_get(path VARCHAR)` TVF — CoAP UDP GET → JSON/CBOR payload →
//! `rustrino_core::json_to_record_batch`. Optional feature; prod binary'e
//! `--features coap` ile eklenir.
//!
//! Ayrıca config-driven `TableProvider`: `WHERE col=val` → CoAP query
//! string pushdown (Exact), projection pushdown.
//!
//! CBOR desteği: content-format option 60 ise ciborium ile decode edilir;
//! aksi halde JSON beklenir. Block-wise transfer `coap` crate tarafından
//! otomatik yönetilir.
//!
//! Config örn:
//! ```json
//! { "kind": "coap", "catalog": "sensors",
//!   "options": {
//!     "host": "coap://192.168.1.100:5683",
//!     "request_timeout_ms": 5000,
//!     "tables": [
//!       { "name": "temperature",
//!         "path": "/sensors/temperature",
//!         "columns": [
//!           { "name": "room", "type": "string" },
//!           { "name": "value", "type": "float" }
//!         ],
//!         "query_params": ["room"] }
//!     ]
//!   }
//! }
//! ```

pub mod client;
pub mod connector;
pub mod observe;
pub mod provider;
pub mod tvf;

pub use connector::{CoapBuilder, CoapConnector};
pub use observe::{CoapObserveTableProvider, ObserveTableDef};
pub use provider::TableDef;

pub const NAME: &str = "rustrino-connector-coap";
