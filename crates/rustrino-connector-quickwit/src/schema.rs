//! JSON hits → Arrow `RecordBatch` dönüşümü.
//!
//! İki mod:
//! - **typed (default)**: ilk pencerede her sütun için JSON value tipini gözleyip
//!   Arrow tipine map et (Bool / Int64 / Float64 / Utf8). Karışık veya null için Utf8.
//! - **compat=true**: tüm sütunlar Utf8 (Java connector ile birebir geri-uyum).

use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use anyhow::{Context, Result};
use datafusion::arrow::array::{
    ArrayRef, BooleanBuilder, Float64Builder, Int64Builder, StringBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use serde_json::Value;
use tracing::warn;

/// Q19: integer values above `i64::MAX` returned as NULL (read by
/// `client::quality_counters`).
pub(crate) static U64_OVERFLOW_NULLED: AtomicU64 = AtomicU64::new(0);

/// N1: apply the `limit` DataFusion pushed into a provider's `scan` to the
/// materialized batch before it becomes a `MemTable`.
///
/// Upstream DataFusion 53.1 can drop the memory source's `fetch` (an
/// alias-free reordering projection swapped into it rebuilds the source with
/// `fetch: None`) after `LimitPushdown` already removed the `GlobalLimitExec`,
/// so the provider must not rely on the plan to enforce it. DataFusion only
/// passes a `limit` when no filter or sort sits between it and the scan (these
/// providers' filters are `Inexact`/`Unsupported`, so a Filter node stays
/// above), hence keeping the first `limit` rows is a valid answer.
pub(crate) fn apply_scan_limit(batch: RecordBatch, limit: Option<usize>) -> RecordBatch {
    match limit {
        Some(l) if l < batch.num_rows() => batch.slice(0, l),
        _ => batch,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Inferred {
    Bool,
    Int,
    Float,
    Str,
}

impl Inferred {
    fn from_value(v: &Value) -> Option<Self> {
        match v {
            Value::Null => None,
            Value::Bool(_) => Some(Self::Bool),
            Value::Number(n) => {
                if n.is_i64() || n.is_u64() {
                    Some(Self::Int)
                } else {
                    Some(Self::Float)
                }
            }
            Value::String(_) => Some(Self::Str),
            // Object/Array → string'e serialize edilecek
            _ => Some(Self::Str),
        }
    }

    /// İki gözlem arası "yükselt": karışık veriyi en geniş tipe taşı.
    fn merge(a: Self, b: Self) -> Self {
        use Inferred::*;
        match (a, b) {
            (x, y) if x == y => x,
            (Int, Float) | (Float, Int) => Float,
            // Bool + sayı/string → Str
            _ => Str,
        }
    }

    fn to_arrow(self) -> DataType {
        match self {
            Inferred::Bool => DataType::Boolean,
            Inferred::Int => DataType::Int64,
            Inferred::Float => DataType::Float64,
            Inferred::Str => DataType::Utf8,
        }
    }
}

/// DSL'den türetilmiş kolon listesinden 0 satırlı typed `RecordBatch` üret.
///
/// `qw_agg` 0 hit döndürdüğünde `hits_to_record_batch` `_empty` sentinel
/// üretiyordu — Grafana paneli `SELECT date, value FROM qw_agg(...)`
/// yaparken kolon resolve edilemeyince hata veriyordu. DSL'den türetilen
/// typed boş şema ile SELECT temiz biçimde 0 satır döner.
pub fn build_empty_record_batch(cols: &[(String, DataType)]) -> Result<RecordBatch> {
    use datafusion::arrow::array::{ArrayRef, BooleanArray, Float64Array, Int64Array, StringArray};
    let fields: Vec<Field> = cols
        .iter()
        .map(|(name, dt)| Field::new(name, dt.clone(), true))
        .collect();
    let schema = Arc::new(Schema::new(fields));
    let arrays: Vec<ArrayRef> = cols
        .iter()
        .map(|(_, dt)| -> ArrayRef {
            match dt {
                DataType::Boolean => Arc::new(BooleanArray::from(Vec::<bool>::new())),
                DataType::Int64 => Arc::new(Int64Array::from(Vec::<i64>::new())),
                DataType::Float64 => Arc::new(Float64Array::from(Vec::<f64>::new())),
                _ => Arc::new(StringArray::from(Vec::<&str>::new())),
            }
        })
        .collect();
    RecordBatch::try_new(schema, arrays).context("empty typed record batch")
}

/// N2: [`hits_to_record_batch`] restricted to the columns of `declared`.
///
/// Providers align every batch to their declared schema
/// (`align_batch_to_schema` drops undeclared columns and null-fills missing
/// ones), so building builders for undeclared keys only costs memory: with N
/// hits that each carry a distinct key that was N columns x N rows. The
/// aligned result is identical (pinned by the tests below). The columns come
/// in declared order; a batch where no hit carries a declared key keeps its
/// row count (zero columns), so align still yields one NULL row per hit.
pub fn hits_to_record_batch_for_schema(
    hits: &[Value],
    compat: bool,
    declared: &Schema,
) -> Result<RecordBatch> {
    build_record_batch(hits, compat, Some(declared))
}

/// Hit listesini RecordBatch'e çevir.
///
/// `compat == true` ise tüm kolonlar Utf8.
pub fn hits_to_record_batch(hits: &[Value], compat: bool) -> Result<RecordBatch> {
    build_record_batch(hits, compat, None)
}

fn build_record_batch(
    hits: &[Value],
    compat: bool,
    declared: Option<&Schema>,
) -> Result<RecordBatch> {
    if hits.is_empty() {
        let schema = Schema::new(vec![Field::new("_empty", DataType::Utf8, true)]);
        return RecordBatch::try_new(
            Arc::new(schema),
            vec![Arc::new(StringBuilder::new().finish()) as ArrayRef],
        )
        .context("empty record batch");
    }

    // 1) Sütun keşfi — tüm hits'in birleşik anahtar kümesi (ekleme sırası ilk gözlem).
    //    N2: with a declared schema, only its fields that some hit carries,
    //    in declared order.
    let mut keys: Vec<String> = Vec::new();
    if let Some(declared) = declared {
        let wanted: HashSet<&str> = declared
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        let mut present: HashSet<&str> = HashSet::new();
        for hit in hits {
            if let Value::Object(map) = hit {
                for k in map.keys() {
                    if let Some(&name) = wanted.get(k.as_str()) {
                        present.insert(name);
                    }
                }
            }
        }
        for f in declared.fields() {
            let name = f.name().as_str();
            if present.remove(name) {
                keys.push(name.to_string());
            }
        }
        if keys.is_empty() {
            return RecordBatch::try_new_with_options(
                Arc::new(Schema::empty()),
                vec![],
                &RecordBatchOptions::new().with_row_count(Some(hits.len())),
            )
            .context("record batch without declared columns");
        }
    } else {
        let mut seen: HashSet<String> = Default::default();
        for hit in hits {
            if let Value::Object(map) = hit {
                for k in map.keys() {
                    if !seen.contains(k) {
                        seen.insert(k.clone());
                        keys.push(k.clone());
                    }
                }
            }
        }
    }

    if keys.is_empty() {
        // Tüm hit'ler skaler — tek "value" sütunu.
        keys.push("value".to_string());
    }

    // 2) Tip çıkarımı (compat değilse).
    let mut types: BTreeMap<String, Option<Inferred>> = BTreeMap::new();
    if !compat {
        for k in &keys {
            types.insert(k.clone(), None);
        }
        for hit in hits {
            if let Value::Object(map) = hit {
                for k in &keys {
                    if let Some(v) = map.get(k) {
                        if let Some(inf) = Inferred::from_value(v) {
                            let entry = types.get_mut(k).expect("key inserted above");
                            *entry = Some(match *entry {
                                None => inf,
                                Some(prev) => Inferred::merge(prev, inf),
                            });
                        }
                    }
                }
            }
        }
    }

    // 3) Schema kur.
    let fields: Vec<Field> = keys
        .iter()
        .map(|k| {
            let dt = if compat {
                DataType::Utf8
            } else {
                types
                    .get(k)
                    .and_then(|t| *t)
                    .map(Inferred::to_arrow)
                    .unwrap_or(DataType::Utf8)
            };
            Field::new(k, dt, true) // hepsi nullable
        })
        .collect();
    let schema = Arc::new(Schema::new(fields.clone()));

    // 4) Builder'ları hazırla.
    enum ColBuilder {
        Bool(BooleanBuilder),
        Int(Int64Builder),
        Float(Float64Builder),
        Str(StringBuilder, Vec<u8>),
    }
    let mut builders: Vec<ColBuilder> = fields
        .iter()
        .map(|f| match f.data_type() {
            DataType::Boolean => ColBuilder::Bool(BooleanBuilder::with_capacity(hits.len())),
            DataType::Int64 => ColBuilder::Int(Int64Builder::with_capacity(hits.len())),
            DataType::Float64 => ColBuilder::Float(Float64Builder::with_capacity(hits.len())),
            // Pre-allocate ~32 bytes per row for string data; actual strings grow the
            // buffer on demand. The old "16 * N" heuristic over-allocated 16x for
            // single-char fields and under-allocated for long strings anyway.
            _ => ColBuilder::Str(
                StringBuilder::with_capacity(hits.len(), 32 * hits.len()),
                Vec::new(),
            ),
        })
        .collect();

    // 5) Satırları doldur.
    // Q19: per column, integers above i64::MAX that became NULL.
    let mut u64_nulled = vec![0usize; keys.len()];
    for hit in hits {
        let map = match hit {
            Value::Object(m) => Some(m),
            _ => None,
        };
        for (idx, k) in keys.iter().enumerate() {
            let v = map.and_then(|m| m.get(k));
            match (&mut builders[idx], v) {
                (ColBuilder::Bool(b), Some(Value::Bool(x))) => b.append_value(*x),
                (ColBuilder::Bool(b), _) => b.append_null(),

                (ColBuilder::Int(b), Some(Value::Number(n))) => {
                    if let Some(i) = n.as_i64() {
                        b.append_value(i);
                    } else {
                        // Q19: a u64 above i64::MAX has no Int64 value; it
                        // used to wrap negative (`u as i64`). NULL, as
                        // `doc_mapping.rs` documents.
                        if n.as_u64().is_some() {
                            u64_nulled[idx] += 1;
                        }
                        b.append_null();
                    }
                }
                (ColBuilder::Int(b), _) => b.append_null(),

                (ColBuilder::Float(b), Some(Value::Number(n))) => {
                    if let Some(f) = n.as_f64() {
                        b.append_value(f);
                    } else {
                        b.append_null();
                    }
                }
                (ColBuilder::Float(b), _) => b.append_null(),

                (ColBuilder::Str(b, _), Some(Value::String(s))) => b.append_value(s),
                (ColBuilder::Str(b, _), Some(Value::Null)) | (ColBuilder::Str(b, _), None) => {
                    b.append_null()
                }
                (ColBuilder::Str(b, buf), Some(other)) => {
                    buf.clear();
                    let _ = serde_json::to_writer(&mut *buf, other);
                    b.append_value(unsafe { std::str::from_utf8_unchecked(buf) });
                }
            }
        }
    }
    for (k, &nulled) in keys.iter().zip(&u64_nulled) {
        if nulled > 0 {
            U64_OVERFLOW_NULLED
                .fetch_add(u64::try_from(nulled).unwrap_or(u64::MAX), Ordering::Relaxed);
            warn!(
                column = k.as_str(),
                nulled,
                rows = hits.len(),
                "Quickwit integer above i64::MAX returned as NULL (no Int64 value)"
            );
        }
    }

    let arrays: Vec<ArrayRef> = builders
        .into_iter()
        .map(|c| -> ArrayRef {
            match c {
                ColBuilder::Bool(mut b) => Arc::new(b.finish()),
                ColBuilder::Int(mut b) => Arc::new(b.finish()),
                ColBuilder::Float(mut b) => Arc::new(b.finish()),
                ColBuilder::Str(mut b, _) => Arc::new(b.finish()),
            }
        })
        .collect();

    RecordBatch::try_new(schema, arrays).context("record batch build")
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Array, Int64Array};
    use datafusion::arrow::datatypes::TimeUnit;
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use rustrino_core::align_batch_to_schema;
    use serde_json::json;

    /// A provider's declared schema: typed columns, nested/array columns kept
    /// as text, and one declared column no hit carries.
    fn declared() -> Schema {
        Schema::new(vec![
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("UTC"))),
                true,
            ),
            Field::new("host", DataType::Utf8, true),
            Field::new("bytes", DataType::Int64, true),
            Field::new("price", DataType::Float64, true),
            Field::new("flag", DataType::Boolean, true),
            Field::new("obj", DataType::Utf8, true),
            Field::new("arr", DataType::Utf8, true),
            Field::new("count_as_text", DataType::Utf8, true),
            Field::new("absent", DataType::Int64, true),
        ])
    }

    /// Mixed shapes: int+float merge, bool+str merge, int+str merge, nested
    /// object/array, explicit nulls, missing keys, a scalar hit, an empty
    /// object and undeclared extras.
    fn sample_hits() -> Vec<Value> {
        vec![
            json!({"ts": "2026-09-30T10:00:00Z", "host": "a", "bytes": 5, "price": 1.5, "flag": true,
                   "obj": {"k": 1}, "arr": [1, 2], "count_as_text": 7, "extra1": "x"}),
            json!({"ts": "2026-09-30T10:00:01.5Z", "host": null, "bytes": 2.5, "price": 2, "flag": "yes",
                   "count_as_text": 8, "extra2": 7}),
            json!({"host": "c", "bytes": "n/a", "obj": "plain", "extra1": {"deep": [1]}}),
            json!(42),
            json!({}),
            json!({"ts": "not a time", "price": null, "flag": false, "arr": []}),
        ]
    }

    /// What `raw_provider`/`index_provider` do: hits -> batch -> align.
    fn provider_pipeline(hits: &[Value], compat: bool, declared: &Schema) -> RecordBatch {
        let batch = hits_to_record_batch_for_schema(hits, compat, declared).unwrap();
        align_batch_to_schema(&batch, Arc::new(declared.clone()), false).unwrap()
    }

    /// The pre-N2 pipeline: every key of every hit, then align.
    fn legacy_pipeline(hits: &[Value], compat: bool, declared: &Schema) -> RecordBatch {
        let batch = hits_to_record_batch(hits, compat).unwrap();
        align_batch_to_schema(&batch, Arc::new(declared.clone()), false).unwrap()
    }

    fn render(batch: &RecordBatch) -> String {
        pretty_format_batches(std::slice::from_ref(batch))
            .unwrap()
            .to_string()
    }

    /// Rendered with the code BEFORE the N2 change (`$WAVE/qwfix/n2_capture.log`).
    const PINNED: &str = "\
+--------------------------+------+-------+-------+-------+---------+-------+---------------+--------+
| ts                       | host | bytes | price | flag  | obj     | arr   | count_as_text | absent |
+--------------------------+------+-------+-------+-------+---------+-------+---------------+--------+
| 2026-09-30T10:00:00Z     | a    | 5     | 1.5   | true  | {\"k\":1} | [1,2] | 7             |        |
| 2026-09-30T10:00:01.500Z |      |       | 2.0   | true  |         |       | 8             |        |
|                          | c    |       |       |       | plain   |       |               |        |
|                          |      |       |       |       |         |       |               |        |
|                          |      |       |       |       |         |       |               |        |
|                          |      |       |       | false |         | []    |               |        |
+--------------------------+------+-------+-------+-------+---------+-------+---------------+--------+";

    /// N2 characterisation, pinned on the code BEFORE the change: the aligned
    /// output of the provider pipeline must not move.
    #[test]
    fn n2_characterisation_provider_pipeline_output_is_pinned() {
        assert_eq!(
            render(&provider_pipeline(&sample_hits(), false, &declared())),
            PINNED
        );
        assert_eq!(
            render(&provider_pipeline(&sample_hits(), true, &declared())),
            PINNED
        );
    }

    /// N2 differential: building only the declared columns gives the same
    /// aligned batch as building every key, for typed and compat mode and for
    /// edge shapes (only scalars, no declared key at all, one row).
    #[test]
    fn n2_declared_only_pipeline_equals_legacy_pipeline() {
        let with_value = Schema::new(vec![
            Field::new("value", DataType::Int64, true),
            Field::new("host", DataType::Utf8, true),
        ]);
        let cases: Vec<(Vec<Value>, Schema)> = vec![
            (sample_hits(), declared()),
            (vec![json!(1), json!("x"), json!(true)], with_value.clone()),
            (vec![json!({"other": 1}), json!({"more": "x"})], declared()),
            (vec![json!({"other": 1}), json!(7)], with_value),
            (vec![json!({"host": "only"})], declared()),
        ];
        for (i, (hits, schema)) in cases.iter().enumerate() {
            for compat in [false, true] {
                let new = provider_pipeline(hits, compat, schema);
                let old = legacy_pipeline(hits, compat, schema);
                assert_eq!(
                    new,
                    old,
                    "case {i} compat={compat}:\n{}\nvs\n{}",
                    render(&new),
                    render(&old)
                );
            }
        }
    }

    /// N2: 3,000 hits, each with one distinct undeclared key. Only the two
    /// declared columns may be materialized (the old code built 3,002
    /// columns x 3,000 rows before align dropped 3,000 of them).
    #[test]
    fn n2_undeclared_keys_are_not_materialized() {
        let hits: Vec<Value> = (0..3_000)
            .map(|i| {
                let mut hit = serde_json::Map::new();
                hit.insert("ts".into(), json!("2026-09-30T10:00:00Z"));
                hit.insert("host".into(), json!(format!("h{i}")));
                hit.insert(format!("k_{i}"), json!("x"));
                Value::Object(hit)
            })
            .collect();
        let batch = hits_to_record_batch_for_schema(&hits, false, &declared()).unwrap();
        assert_eq!(batch.num_rows(), 3_000);
        let names: Vec<&str> = batch
            .schema_ref()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(
            names,
            vec!["ts", "host"],
            "only declared keys present in the hits"
        );
    }

    /// N2: hits that carry no declared key at all still count as rows: a
    /// zero-column batch with the hit count, which align null-fills.
    #[test]
    fn n2_hits_without_any_declared_key_keep_their_row_count() {
        let hits = vec![json!({"x": 1}), json!({"y": 2}), json!({"z": 3})];
        let batch = hits_to_record_batch_for_schema(&hits, false, &declared()).unwrap();
        assert_eq!((batch.num_columns(), batch.num_rows()), (0, 3));
        let aligned = provider_pipeline(&hits, false, &declared());
        assert_eq!(aligned.num_rows(), 3);
        assert!(aligned.columns().iter().all(|c| c.null_count() == 3));
    }

    /// Q19: integers above `i64::MAX` used to wrap to negative numbers
    /// (`u as i64`); `doc_mapping.rs` documents NULL. One WARN per column per
    /// batch (not per value), and the counter moves.
    #[test]
    fn q19_u64_above_i64_max_becomes_null_not_negative() {
        let hits = vec![
            json!({"c": 18_446_744_073_709_551_615_u64}),
            json!({"c": 9_223_372_036_854_775_808_u64}),
            json!({"c": 5}),
            json!({"c": 9_223_372_036_854_775_807_i64}),
        ];
        let before = crate::client::quality_counters().u64_overflow_nulled_values;
        let capture = crate::test_support::WarnCapture::start();
        let batch = hits_to_record_batch(&hits, false).unwrap();
        let warns = capture.matching("i64::MAX");
        drop(capture);

        let c = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert!(c.is_null(0), "u64::MAX must be NULL, got {}", c.value(0));
        assert!(
            c.is_null(1),
            "i64::MAX + 1 must be NULL, got {}",
            c.value(1)
        );
        assert_eq!((c.value(2), c.value(3)), (5, i64::MAX));
        assert_eq!(warns.len(), 1, "{warns:?}");
        assert!(
            warns[0].contains("column=\"c\"") && warns[0].contains("nulled=2"),
            "{}",
            warns[0]
        );
        let after = crate::client::quality_counters().u64_overflow_nulled_values;
        assert!(
            after >= before + 2,
            "counter: before={before} after={after}"
        );
    }
}
