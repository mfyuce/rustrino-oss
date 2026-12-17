//! Quickwit `/api/v1/indexes/<index>` → Arrow `Schema` türetme.
//!
//! Quickwit doc-mapping JSON yapısı:
//! ```json
//! {
//!   "index_config": {
//!     "doc_mapping": {
//!       "field_mappings": [
//!         {"name": "ts",       "type": "datetime"},
//!         {"name": "proto",    "type": "text"},
//!         {"name": "orig_src", "type": "ip"},
//!         {"name": "dport",    "type": "u64"}
//!       ]
//!     }
//!   }
//! }
//! ```
//!
//! Tip mapping (Trino/Java connector ile uyumlu, `compat=true` yokken):
//! - `text`, `ip`, `bytes`, `json` → Utf8
//! - `u64`, `i64` → Int64 (Trino paritesi; büyük u64 değerler u63 sınırını
//!   aşarsa null'a düşer — V1 sınırlaması)
//! - `f64` → Float64
//! - `bool` → Boolean
//! - `datetime` → Utf8 (rfc3339 string; Faz 3c'de yeterli — gerekirse
//!   ileride `Timestamp(ns, "UTC")`'e geçilir, output_format'a göre)
//! - `object` (nested) → explicit `field_mappings` child'ları `parent.child` olarak eklenir; child'sız → atlanır.
//! - bilinmeyen → Utf8 (defensive default).
//!
//! `compat=true` ise üstteki mapping'in çıktısı tek tip-Utf8'e indirilir.

use anyhow::{anyhow, Context, Result};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use serde_json::Value;
use std::collections::HashSet;
use std::sync::Arc;

/// Quickwit `describe_index` JSON çıktısından Arrow `Schema` üret.
/// `compat=true` ise tüm field'lar `Utf8` olur (nullable).
pub fn parse_doc_mapping(meta: &Value, compat: bool) -> Result<Schema> {
    let field_mappings = meta
        .pointer("/index_config/doc_mapping/field_mappings")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            anyhow!("doc_mapping: index_config.doc_mapping.field_mappings yok veya array değil")
        })?;

    let mut fields: Vec<Field> = Vec::with_capacity(field_mappings.len());
    for fm in field_mappings {
        let name = fm
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("doc_mapping field: `name` zorunlu, got {fm:?}"))?
            .to_string();
        let qw_type = fm
            .get("type")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("doc_mapping field `{name}`: `type` zorunlu"))?;

        // `object` type: explicit child field_mappings varsa parent.child olarak ekle.
        if qw_type == "object" {
            if let Some(children) = fm.get("field_mappings").and_then(Value::as_array) {
                for child in children {
                    let Some(child_name) = child.get("name").and_then(Value::as_str) else {
                        continue;
                    };
                    let child_type = child.get("type").and_then(Value::as_str).unwrap_or("text");
                    let arrow_ty = if compat {
                        DataType::Utf8
                    } else {
                        qw_type_to_arrow(child_type)
                    };
                    fields.push(Field::new(format!("{name}.{child_name}"), arrow_ty, true));
                }
            }
            continue;
        }

        let arrow_ty = if compat {
            DataType::Utf8
        } else {
            qw_type_to_arrow(qw_type)
        };
        fields.push(Field::new(name, arrow_ty, true));
    }

    Ok(Schema::new(fields))
}

/// Index doc-mapping'inden türetilen, aggregation-pushdown için gerekli
/// metadata: Arrow schema + timestamp alanı + fast (aggregatable) alanlar.
///
/// Quickwit yalnızca **fast** alanlar üzerinde server-side aggregation yapar;
/// `date_histogram` ancak `timestamp_field` üzerinde anlamlıdır. R07 pushdown
/// kuralı bu bilgiyi plan-time'da kullanarak hangi `GROUP BY`/metric'lerin
/// güvenle push edilebileceğine karar verir.
#[derive(Debug, Clone)]
pub struct IndexMeta {
    /// Tam Arrow schema (dynamic-mode + nested-json augment dahil — `client::index_meta_for`).
    pub schema: SchemaRef,
    /// `timestamp_field` (varsa) — date_histogram + count(*) value_count hedefi.
    pub timestamp_field: Option<String>,
    /// `fast: true` (effective) alanların adları + timestamp alanı (+ nested `a.b`).
    pub fast_fields: HashSet<String>,
    /// `json` tipli alanlar — R07a-2 nested sub-field sampling adayları
    /// (`span_attributes` → örnekleme ile `span_attributes.h` vb. keşfedilir).
    /// `object` tipli alanların statik child'ları schema'ya doğrudan eklenir (fast_fields da).
    pub json_fields: Vec<String>,
    /// Q17: `schema` has a synthetic `timestamp` column (an alias of
    /// `timestamp_field`, added by `QuickwitClient::index_meta_for`). False
    /// when the index stores a real field named `timestamp`: then filters on
    /// `timestamp` must not be redirected to the timestamp field.
    pub timestamp_is_alias: bool,
    /// The index has `json` fields but the nested sub-field sampling found
    /// nothing (empty index, or the sample failed): the schema is provisional.
    /// Such a meta is not cached and its catalog is not "complete", so the
    /// periodic catalog retry re-samples it once documents exist.
    pub nested_pending: bool,
}

/// Quickwit `describe_index` JSON'undan [`IndexMeta`] türet (base schema —
/// dynamic augment caller'da, [`crate::client::QuickwitClient::index_meta_for`]).
///
/// `fast` flag'i describe response'unda **effective** (Quickwit default'ları
/// resolve edilmiş) gelir; truthy ise alan aggregatable sayılır. Timestamp
/// alanı Quickwit'te her zaman fast'tir → set'e eklenir.
pub fn parse_index_meta(meta: &Value, compat: bool) -> Result<IndexMeta> {
    let schema = Arc::new(parse_doc_mapping(meta, compat)?);

    let timestamp_field = meta
        .pointer("/index_config/doc_mapping/timestamp_field")
        .and_then(Value::as_str)
        .map(str::to_string);

    let mut fast_fields = HashSet::new();
    let mut json_fields = Vec::new();
    if let Some(fms) = meta
        .pointer("/index_config/doc_mapping/field_mappings")
        .and_then(Value::as_array)
    {
        for fm in fms {
            let Some(name) = fm.get("name").and_then(Value::as_str) else {
                continue;
            };
            // `fast`: bool | object (opsiyonlu fast, ör. text normalizer) |
            // string ("raw"/"lowercase") → truthy; yok/false → non-fast.
            let is_fast = match fm.get("fast") {
                Some(Value::Bool(b)) => *b,
                Some(Value::Object(_)) => true,
                Some(Value::String(s)) => !s.eq_ignore_ascii_case("false"),
                _ => false,
            };
            if is_fast {
                fast_fields.insert(name.to_string());
            }
            let qw_type = fm.get("type").and_then(Value::as_str);
            // json → nested sub-field keşif adayı (R07a-2 sampling).
            if qw_type == Some("json") {
                json_fields.push(name.to_string());
            }
            // object → explicit child fast fields'ı topla; sampling değil statik.
            if qw_type == Some("object") {
                if let Some(children) = fm.get("field_mappings").and_then(Value::as_array) {
                    for child in children {
                        let Some(child_name) = child.get("name").and_then(Value::as_str) else {
                            continue;
                        };
                        let is_child_fast = match child.get("fast") {
                            Some(Value::Bool(b)) => *b,
                            Some(Value::Object(_)) => true,
                            Some(Value::String(s)) => !s.eq_ignore_ascii_case("false"),
                            _ => false,
                        };
                        if is_child_fast {
                            fast_fields.insert(format!("{name}.{child_name}"));
                        }
                    }
                }
            }
        }
    }
    if let Some(ts) = &timestamp_field {
        fast_fields.insert(ts.clone());
    }

    Ok(IndexMeta {
        schema,
        timestamp_field,
        fast_fields,
        json_fields,
        timestamp_is_alias: false,
        nested_pending: false,
    })
}

fn qw_type_to_arrow(qw_type: &str) -> DataType {
    match qw_type {
        "text" | "ip" | "bytes" | "json" => DataType::Utf8,
        "datetime" => DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("UTC"))),
        "u64" | "i64" => DataType::Int64,
        "f64" => DataType::Float64,
        "bool" => DataType::Boolean,
        // bilinmeyen / nested-flatten — defensive default
        _ => DataType::Utf8,
    }
}

/// Index doc-mapping'inin `mode: dynamic` veya `mode: lenient` olduğunu kontrol et.
///
/// Dynamic/lenient mode'da Quickwit herhangi bir top-level alanı kabul eder;
/// `field_mappings` yalnızca datetime gibi birkaç açık alan tanımlar.
/// Schema discovery bu durumda hit-sampling ile augment edilir (M-rust-02).
pub fn is_dynamic_mode(meta: &Value) -> bool {
    meta.pointer("/index_config/doc_mapping/mode")
        .and_then(Value::as_str)
        .map(|m| m == "dynamic" || m == "lenient")
        .unwrap_or(false)
}

/// Verilen schema'dan boş (0-row) RecordBatch üret. `qw_raw` empty hits
/// durumunda kullanır; SQL planner kolon isimlerini ve tipleri bilebilir.
///
/// `arrow::array::new_empty_array(&DataType)` her tipi destekler — eski elle-
/// match'lenmiş yaklaşımda timezone'lu `Timestamp(Nanosecond, Some(tz))` ve
/// diğer non-trivial tipler `_` arm'a düşüp `Utf8` döndürüyor, `try_new`
/// schema/array tip uyuşmazlığı veriyordu (kullanıcı raporundan
/// `empty_batch: RecordBatch::try_new` hatası: timezone'lu timestamp + Utf8).
pub fn empty_batch(
    schema: std::sync::Arc<Schema>,
) -> Result<datafusion::arrow::record_batch::RecordBatch> {
    use datafusion::arrow::array::{new_empty_array, ArrayRef};

    let columns: Vec<ArrayRef> = schema
        .fields()
        .iter()
        .map(|f| new_empty_array(f.data_type()))
        .collect();

    datafusion::arrow::record_batch::RecordBatch::try_new(schema, columns)
        .context("empty_batch: RecordBatch::try_new")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parse_conntrack_nat_like_mapping() {
        let meta = json!({
            "index_config": {
                "doc_mapping": {
                    "field_mappings": [
                        {"name": "ts",        "type": "datetime"},
                        {"name": "proto",     "type": "text"},
                        {"name": "orig_src",  "type": "ip"},
                        {"name": "dport",     "type": "u64"},
                        {"name": "active",    "type": "bool"},
                        {"name": "rate",      "type": "f64"},
                        {"name": "raw_bytes", "type": "bytes"},
                        {"name": "extra",     "type": "json"},
                    ]
                }
            }
        });
        let schema = parse_doc_mapping(&meta, false).unwrap();
        assert_eq!(schema.fields().len(), 8);
        assert_eq!(schema.field(0).name(), "ts");
        assert_eq!(
            schema.field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("UTC")))
        );
        assert_eq!(schema.field(2).name(), "orig_src");
        assert_eq!(schema.field(2).data_type(), &DataType::Utf8);
        assert_eq!(schema.field(3).name(), "dport");
        assert_eq!(schema.field(3).data_type(), &DataType::Int64);
        assert_eq!(schema.field(4).data_type(), &DataType::Boolean);
        assert_eq!(schema.field(5).data_type(), &DataType::Float64);
    }

    #[test]
    fn compat_true_forces_utf8() {
        let meta = json!({
            "index_config": {
                "doc_mapping": {
                    "field_mappings": [
                        {"name": "dport", "type": "u64"},
                        {"name": "rate",  "type": "f64"},
                    ]
                }
            }
        });
        let schema = parse_doc_mapping(&meta, true).unwrap();
        for f in schema.fields() {
            assert_eq!(f.data_type(), &DataType::Utf8, "field {}", f.name());
        }
    }

    #[test]
    fn empty_batch_with_timezoned_timestamp_succeeds() {
        // Regression: earlier match-arm `_ => StringBuilder` returned Utf8 for
        // `Timestamp(Nanosecond, Some(tz))` since the explicit arm used
        // `Some(_)` placeholder; that mismatched the field type at RecordBatch
        // build → `empty_batch: RecordBatch::try_new` user-visible error.
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("UTC"))),
                true,
            ),
            Field::new("host", DataType::Utf8, true),
            Field::new("rate", DataType::Float64, true),
        ]));
        let batch = empty_batch(schema.clone()).expect("empty batch build");
        assert_eq!(batch.num_rows(), 0);
        assert_eq!(batch.num_columns(), 3);
        assert_eq!(batch.schema(), schema);
    }

    #[test]
    fn is_dynamic_mode_detects_dynamic() {
        let meta = json!({
            "index_config": {"doc_mapping": {"mode": "dynamic", "field_mappings": []}}
        });
        assert!(is_dynamic_mode(&meta));
    }

    #[test]
    fn is_dynamic_mode_detects_lenient() {
        let meta = json!({
            "index_config": {"doc_mapping": {"mode": "lenient", "field_mappings": []}}
        });
        assert!(is_dynamic_mode(&meta));
    }

    #[test]
    fn is_dynamic_mode_strict_returns_false() {
        let meta = json!({
            "index_config": {"doc_mapping": {"mode": "strict", "field_mappings": []}}
        });
        assert!(!is_dynamic_mode(&meta));
    }

    #[test]
    fn is_dynamic_mode_missing_mode_returns_false() {
        let meta = json!({
            "index_config": {"doc_mapping": {"field_mappings": []}}
        });
        assert!(!is_dynamic_mode(&meta));
    }

    #[test]
    fn skips_object_typed_fields() {
        let meta = json!({
            "index_config": {
                "doc_mapping": {
                    "field_mappings": [
                        {"name": "geo", "type": "object", "field_mappings": []},
                        {"name": "country", "type": "text"},
                    ]
                }
            }
        });
        let schema = parse_doc_mapping(&meta, false).unwrap();
        assert_eq!(schema.fields().len(), 1);
        assert_eq!(schema.field(0).name(), "country");
    }

    #[test]
    fn object_with_children_flattened_to_parent_dot_child() {
        let meta = json!({
            "index_config": {
                "doc_mapping": {
                    "field_mappings": [
                        {"name": "span_attributes", "type": "object", "field_mappings": [
                            {"name": "h",      "type": "text", "fast": true},
                            {"name": "m_name", "type": "text", "fast": true},
                            {"name": "rsrp",   "type": "f64",  "fast": true},
                        ]},
                        {"name": "service", "type": "text"},
                    ]
                }
            }
        });
        let schema = parse_doc_mapping(&meta, false).unwrap();
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert!(names.contains(&"span_attributes.h"), "h missing: {names:?}");
        assert!(
            names.contains(&"span_attributes.m_name"),
            "m_name missing: {names:?}"
        );
        assert!(
            names.contains(&"span_attributes.rsrp"),
            "rsrp missing: {names:?}"
        );
        assert!(names.contains(&"service"), "service missing: {names:?}");
        assert_eq!(schema.fields().len(), 4);

        // fast fields for object children collected via parse_index_meta
        let im = parse_index_meta(&meta, false).unwrap();
        assert!(im.fast_fields.contains("span_attributes.h"));
        assert!(im.fast_fields.contains("span_attributes.m_name"));
        assert!(im.fast_fields.contains("span_attributes.rsrp"));
        // object parent itself NOT in json_fields (static, not sampled)
        assert!(im.json_fields.is_empty());
    }

    #[test]
    fn parse_index_meta_extracts_fast_and_timestamp() {
        let meta = json!({
            "index_config": {
                "doc_mapping": {
                    "timestamp_field": "ts",
                    "field_mappings": [
                        {"name": "ts",    "type": "datetime"},
                        {"name": "proto", "type": "text", "fast": true},
                        {"name": "host",  "type": "text"},
                        {"name": "bytes", "type": "u64",  "fast": false},
                        {"name": "score", "type": "f64",  "fast": {"normalizer": "lowercase"}},
                        {"name": "attrs", "type": "json", "fast": true},
                    ]
                }
            }
        });
        let im = parse_index_meta(&meta, false).unwrap();
        assert_eq!(im.timestamp_field.as_deref(), Some("ts"));
        // ts: timestamp her zaman fast; proto: explicit true; score: object → fast; attrs: json fast.
        assert!(im.fast_fields.contains("ts"));
        assert!(im.fast_fields.contains("proto"));
        assert!(im.fast_fields.contains("score"));
        assert!(im.fast_fields.contains("attrs"));
        // host: fast yok; bytes: fast=false → aggregatable değil.
        assert!(!im.fast_fields.contains("host"));
        assert!(!im.fast_fields.contains("bytes"));
        // attrs json → nested discovery adayı.
        assert_eq!(im.json_fields, vec!["attrs".to_string()]);
        // json alanı schema'da Utf8 olarak var → 6 field.
        assert_eq!(im.schema.fields().len(), 6);
    }
}
