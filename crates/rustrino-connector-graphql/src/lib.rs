//! rustrino-connector-graphql: GraphQL connector (IoT V06, Faz 1).
//!
//! `gql_query(query VARCHAR, json_pointer VARCHAR?)` TVF — GraphQL endpoint'e
//! `POST {"query": ...}` atar, response'u (`errors` kontrolü sonrası)
//! `json_pointer` (RFC 6901, default `/data`) ile gezer ve
//! [`rustrino_core::json_to_record_batch`] ile Arrow `RecordBatch`'e flatten
//! eder. OpenAPI connector'ın request/response template'ini izler
//! (deep-research V06 Faz 1: en düşük riskli, yeni alt-sistem yok).
//!
//! Catalog "gql" → TVF adı `gql_query`; aksi halde `<catalog>_query`.
//!
//! Auth: `auth_bearer_env` (env'den okunan Bearer token) + statik `headers`
//! map. Config örn:
//! ```json
//! { "kind": "graphql", "catalog": "gql",
//!   "options": { "url": "https://api.github.com/graphql",
//!                "auth_bearer_env": "GH_TOKEN" } }
//! ```
//!
//! V06 Faz 1: config `tables` üzerinden WHERE→GraphQL argument (Exact) +
//! projection pushdown ✓; `introspect: true` ile `__schema` introspection →
//! otomatik tablo keşfi ✓ (config tabloları çakışmada kazanır).

pub mod client;
pub mod connector;
pub mod introspect;
pub mod provider;
pub mod tvf;

pub use client::GraphQlClient;
pub use connector::{GraphQlBuilder, GraphQlConnector};
pub use provider::{GraphQlTableProvider, TableDef};

pub const NAME: &str = "rustrino-connector-graphql";
