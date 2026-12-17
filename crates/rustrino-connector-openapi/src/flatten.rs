//! JSON Value → Arrow `RecordBatch` flatten.
//!
//! Implementasyon `rustrino-core`'a taşındı (paylaşılan altyapı — openapi +
//! graphql + diğer JSON-tabanlı connector'lar aynı flatten'ı kullanır). Bu
//! modül geriye dönük uyumluluk için core'un API'sini re-export eder; mevcut
//! `crate::flatten::...` çağrıları (tvf.rs / connector.rs / pagination.rs)
//! değişmeden çalışır.

pub use rustrino_core::flatten::{
    json_to_record_batch, json_to_record_batch_multi, rows_from_value,
};
