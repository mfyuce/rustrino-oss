//! JSON Value → Arrow `RecordBatch` flatten.
//!
//! Üç dış-yapı destekleniyor:
//! - **Array of objects**: her eleman bir row, union of keys → kolonlar.
//! - **Single object**: tek row, key'ler → kolonlar.
//! - **Wrapped array** (`{"data": [...]}` / `{"items": [...]}` / `{"results": [...]}`):
//!   yaygın list-of-things sarmalayıcılarını otomatik aç. Wrapper anahtarı
//!   (`data` / `items` / `results`) ilk array bulunan field tercih edilir.
//!
//! Tip çıkarımı (qw `schema::hits_to_record_batch`'e benzer ama bağımsız):
//! Bool / Int64 / Float64 / Utf8. Karışık veya null → Utf8. Object/Array
//! değerleri JSON string'e serialize edilir (top-level dışı).

use std::sync::Arc;

use anyhow::{anyhow, Context, Result};
use datafusion::arrow::array::{
    ArrayRef, BooleanBuilder, Float64Builder, Int64Builder, StringBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use serde_json::Value;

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
            // Object / Array → string'e serialize edilecek
            _ => Some(Self::Str),
        }
    }

    fn merge(a: Self, b: Self) -> Self {
        use Inferred::*;
        match (a, b) {
            (x, y) if x == y => x,
            (Int, Float) | (Float, Int) => Float,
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

/// Top-level JSON yanıtını "row listesine" indirger:
/// - Array → olduğu gibi
/// - Object'in içinde tek array field varsa (data/items/results öncelikli) → o array
/// - Salt object → tek-elemanlı liste
pub fn rows_from_value(v: &Value) -> Result<Vec<&Value>> {
    match v {
        Value::Array(arr) => Ok(arr.iter().collect()),
        Value::Object(map) => {
            // Yaygın wrapper'lar
            for key in ["data", "items", "results", "value"] {
                if let Some(Value::Array(arr)) = map.get(key) {
                    return Ok(arr.iter().collect());
                }
            }
            // Tek-array field'ı bul
            let array_fields: Vec<&Value> = map
                .values()
                .filter(|val| matches!(val, Value::Array(_)))
                .collect();
            if array_fields.len() == 1 {
                if let Value::Array(arr) = array_fields[0] {
                    return Ok(arr.iter().collect());
                }
            }
            // Aksi halde object'in kendisi tek row
            Ok(vec![v])
        }
        Value::Null => Ok(vec![]),
        _ => Err(anyhow!(
            "openapi flatten: top-level scalar yanıt ({v:?}) flat'lanamaz"
        )),
    }
}

/// Verilen JSON yanıtı → `RecordBatch`. Empty rows → 0-kolon, 0-row batch.
pub fn json_to_record_batch(value: &Value) -> Result<RecordBatch> {
    rows_to_record_batch(rows_from_value(value)?)
}

/// R08f: birden çok sayfanın (pagination) JSON yanıtını tek `RecordBatch`'e
/// indir. Sayfaların row'ları sırayla birleştirilir; kolon birliği + tip
/// çıkarımı **tüm** sayfalar üzerinden yapılır — böylece sayfalar arası
/// kolon farkları tek tutarlı schema'da toplanır. Boş slice → 0-row batch.
/// Tek elemanlı slice, `json_to_record_batch` ile birebir aynı sonucu verir.
pub fn json_to_record_batch_multi(values: &[Value]) -> Result<RecordBatch> {
    let mut rows = Vec::new();
    for v in values {
        rows.extend(rows_from_value(v)?);
    }
    rows_to_record_batch(rows)
}

/// Row listesi (her biri ideal olarak JSON object) → `RecordBatch`.
/// İki geçiş: kolon/tip çıkarımı, ardından builder doldurma.
pub fn rows_to_record_batch(rows: Vec<&Value>) -> Result<RecordBatch> {
    // Pass 1: kolon listesi + tip çıkarımı.
    let mut columns: std::collections::HashMap<String, Inferred> = std::collections::HashMap::new();
    for row in &rows {
        if let Value::Object(map) = row {
            for (k, v) in map {
                let inferred = Inferred::from_value(v);
                if let Some(t) = inferred {
                    if let Some(entry) = columns.get_mut(k) {
                        *entry = Inferred::merge(*entry, t);
                    } else {
                        columns.insert(k.clone(), t);
                    }
                } else if !columns.contains_key(k) {
                    columns.insert(k.clone(), Inferred::Str);
                }
            }
        }
    }

    if columns.is_empty() {
        // `RecordBatch::try_new(empty_schema, [])` DF53'te row_count belirsizliği
        // hatası verir. `new_empty` 0-row batch'i doğrudan üretir.
        return Ok(RecordBatch::new_empty(Arc::new(Schema::empty())));
    }

    // Pass 2: builders. `ColumnBuilder` enum tek slot — `Vec<Option<X>>`
    // dispatch pattern'i `unwrap()` zincirine yol açıyordu; type-tagged
    // enum ile invariant compile-time'da garanti.
    let mut names: Vec<String> = columns.keys().cloned().collect();
    names.sort();
    let types: Vec<Inferred> = names.iter().map(|n| columns[n]).collect();
    let fields: Vec<Field> = names
        .iter()
        .zip(types.iter())
        .map(|(n, t)| Field::new(n, t.to_arrow(), true))
        .collect();
    let schema = Arc::new(Schema::new(fields));

    let mut builders: Vec<ColumnBuilder> = types
        .iter()
        .map(|t| ColumnBuilder::new(*t, rows.len()))
        .collect();

    for row in &rows {
        let map = match row {
            Value::Object(m) => m,
            _ => continue,
        };
        for (i, name) in names.iter().enumerate() {
            builders[i].append(map.get(name));
        }
    }

    let arrays: Vec<ArrayRef> = builders.into_iter().map(ColumnBuilder::finish).collect();
    RecordBatch::try_new(schema, arrays).context("openapi flatten: RecordBatch::try_new")
}

/// Type-tagged kolon builder. `Inferred` ile aynı 4 tip; her variant
/// kendi tip-uyumlu builder'ını taşır → mismatch compile-time imkânsız.
enum ColumnBuilder {
    Bool(BooleanBuilder),
    Int(Int64Builder),
    Float(Float64Builder),
    Str(StringBuilder, Vec<u8>),
}

impl ColumnBuilder {
    fn new(ty: Inferred, capacity: usize) -> Self {
        match ty {
            Inferred::Bool => Self::Bool(BooleanBuilder::with_capacity(capacity)),
            Inferred::Int => Self::Int(Int64Builder::with_capacity(capacity)),
            Inferred::Float => Self::Float(Float64Builder::with_capacity(capacity)),
            Inferred::Str => Self::Str(
                StringBuilder::with_capacity(capacity, 32 * capacity),
                Vec::with_capacity(128),
            ),
        }
    }

    fn append(&mut self, v: Option<&Value>) {
        match self {
            Self::Bool(b) => match v {
                Some(Value::Bool(x)) => b.append_value(*x),
                _ => b.append_null(),
            },
            Self::Int(b) => match v {
                Some(Value::Number(n)) => match n.as_i64() {
                    Some(x) => b.append_value(x),
                    None => b.append_null(),
                },
                _ => b.append_null(),
            },
            Self::Float(b) => match v {
                Some(Value::Number(n)) => match n.as_f64() {
                    Some(x) => b.append_value(x),
                    None => b.append_null(),
                },
                _ => b.append_null(),
            },
            Self::Str(b, buf) => match v {
                None | Some(Value::Null) => b.append_null(),
                Some(Value::String(s)) => b.append_value(s),
                Some(Value::Bool(x)) => b.append_value(if *x { "true" } else { "false" }),
                Some(Value::Number(n)) => {
                    buf.clear();
                    let _ = serde_json::to_writer(&mut *buf, n);
                    b.append_value(unsafe { std::str::from_utf8_unchecked(buf) });
                }
                Some(other) => {
                    buf.clear();
                    let _ = serde_json::to_writer(&mut *buf, other);
                    b.append_value(unsafe { std::str::from_utf8_unchecked(buf) });
                }
            },
        }
    }

    fn finish(mut self) -> ArrayRef {
        match &mut self {
            Self::Bool(b) => Arc::new(b.finish()),
            Self::Int(b) => Arc::new(b.finish()),
            Self::Float(b) => Arc::new(b.finish()),
            Self::Str(b, _) => Arc::new(b.finish()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn array_of_objects() {
        let v = json!([
            {"id": 1, "name": "alice", "active": true},
            {"id": 2, "name": "bob",   "active": false},
        ]);
        let batch = json_to_record_batch(&v).unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.num_columns(), 3);
        assert_eq!(batch.schema().field(0).name(), "active");
        assert_eq!(batch.schema().field(1).name(), "id");
        assert_eq!(batch.schema().field(2).name(), "name");
    }

    #[test]
    fn wrapped_data_array() {
        let v = json!({
            "data": [{"x": 10}, {"x": 20}],
            "meta": {"page": 1}
        });
        let batch = json_to_record_batch(&v).unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.num_columns(), 1);
        assert_eq!(batch.schema().field(0).name(), "x");
    }

    #[test]
    fn single_object_one_row() {
        let v = json!({"foo": "bar", "n": 42});
        let batch = json_to_record_batch(&v).unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(batch.num_columns(), 2);
    }

    #[test]
    fn type_inference_int_float_str() {
        let v = json!([{"a": 1}, {"a": 2.5}, {"a": "x"}]);
        let batch = json_to_record_batch(&v).unwrap();
        // int + float = float, ama str eklenince hepsi Utf8
        assert_eq!(batch.schema().field(0).data_type(), &DataType::Utf8);
    }
}
