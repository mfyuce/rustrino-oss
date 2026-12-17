//! rustrino-connector-prometheus: Prometheus connector.
//!
//! TVF'ler:
//! - `prom_instant(query VARCHAR, time INT?) -> (metric_name, labels, timestamp, value)`
//!   `/api/v1/query` (instant vector). `time` opsiyonel; verilmezse server'ın
//!   `now()`'ı kullanılır.
//! - `prom_query(query VARCHAR, start INT, end INT, step VARCHAR='15s') -> (...)`
//!   `/api/v1/query_range` (matrix). `start`/`end` epoch seconds.
//!
//! Çıkış schema'sı her iki TVF için aynı (denormalized — matrix'te bir seri'nin
//! her sample'ı ayrı row):
//!
//! | metric_name (Utf8) | labels (Utf8 JSON) | timestamp (f64) | value (f64) |
//! |--------------------|--------------------|-----------------|-------------|
//! | up                 | {"job":"prometheus","instance":"localhost:9090"} | 1735689600.123 | 1.0 |
//!
//! `labels` kolonu `__name__` dışındaki tüm etiketleri JSON object olarak
//! tutar (BTreeMap → deterministik sıra).
//!
//! **Predicate pushdown (R09a)**: `WHERE metric_name = 'X'` filter'ı pure
//! `{...}` matcher PromQL'ine `__name__="X"` olarak enjekte edilir
//! (`?status=open&status=closed` benzeri server-side filtre). Diğer
//! query şekillerinde (function call, `metric{}`) augmentation
//! atlanır; downstream re-apply güvenli kalsın diye `Inexact` döner.
//! `labels` kolonu üzerindeki LIKE/JSON filter pushdown V1 dışı —
//! kullanıcı PromQL string içine matcher yazabilir.

pub mod client;
pub mod connector;
pub mod provider;
pub mod tvf;

pub use client::{PromData, PromMatrixEntry, PromResponse, PromVectorEntry, PrometheusClient};
pub use connector::{PrometheusBuilder, PrometheusConnector};
pub use provider::{PromInstantProvider, PromRangeProvider};
pub use tvf::{PromInstantTvf, PromRangeTvf};

pub const NAME: &str = "rustrino-connector-prometheus";
