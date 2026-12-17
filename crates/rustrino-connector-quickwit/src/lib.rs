//! rustrino-connector-quickwit: Quickwit connector.
//!
//! Faz 3a kapsamı:
//! - HTTP `QuickwitClient` (`/api/v1/<index>/search`).
//! - JSON hits → Arrow `RecordBatch` (typed default + `compat=true` Utf8 fallback).
//! - `qw_raw` TVF (DataFusion `TableFunctionImpl`).
//! - `QuickwitConnector` + `QuickwitBuilder` (rustrino-core API'sine uyumlu).
//!
//! Faz 3b: `qw_agg` TVF + `AggsDslCompiler` portu (Java `AggsDslCompiler.java`).

pub mod agg;
pub mod agg_provider;
pub mod agg_pushdown;
pub mod aggs_dsl;
pub mod client;
pub mod connector;
pub mod doc_mapping;
pub mod index_provider;
pub mod raw;
pub mod raw_provider;
pub mod schema;
pub mod udf;

#[cfg(test)]
mod test_support;

pub use agg::{flatten_aggregations, QwAggTvf};
pub use agg_pushdown::{FallbackMode, QwAggPushdownRule};
pub use client::{
    cache_backend_name, cache_stats, cache_ttl_secs, moka_cache_stats, quality_counters,
    redis_pool_status, QualityCounters, QuickwitClient, QuickwitSearchResponse,
};
pub use connector::{QuickwitBuilder, QuickwitConnector};
pub use index_provider::QwIndexProvider;
pub use raw::QwRawTvf;
pub use raw_provider::QwRawProvider;
pub use udf::register_qw_terms_udf;

pub const NAME: &str = "rustrino-connector-quickwit";
