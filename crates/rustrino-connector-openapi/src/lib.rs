//! rustrino-connector-openapi: OpenAPI / REST connector.
//!
//! V1 yüzey:
//! - `oa_get(path VARCHAR, query VARCHAR?) -> Arrow RecordBatch`
//!   (catalog "oa" ise; aksi halde `<catalog>_get`).
//!   `path` host-relative, '/' ile başlasın veya başlamasın; query
//!   opsiyonel, URL-encoded form (`status=available&limit=10`).
//!
//! Auth (V1):
//! - `auth_bearer_env` config — env'den okunup `Authorization: Bearer ...`
//! - `headers` config — statik header map (örn `X-Api-Key: ...`).
//!
//! V2'de (TODO Faz 7-ii): OpenAPI 3.x spec parse → her parametresiz GET
//! için `register_table`, predicate pushdown (path/query params).

pub mod auth;
pub mod client;
pub mod connector;
pub mod flatten;
pub mod pagination;
pub mod provider;
pub mod schema_parser;
pub mod sigv4;
pub mod spec;
pub mod swagger2;
pub mod tvf;

pub use auth::{JwtBodyFormat, JwtConfig, JwtGrantType, JwtTokenManager};
pub use client::{response_cache_stats, OpenApiClient, WriteMethod};
pub use connector::{OpenApiBuilder, OpenApiConnector};
pub use flatten::{json_to_record_batch, json_to_record_batch_multi};
pub use pagination::{fetch_all_pages, PaginationConfig};
pub use provider::{RangeBounds, RangeParams};
pub use sigv4::{SigV4Config, SigV4Signer};
pub use spec::{discover_endpoints, DiscoveredEndpoint};
pub use tvf::OaGetTvf;

pub const NAME: &str = "rustrino-connector-openapi";
