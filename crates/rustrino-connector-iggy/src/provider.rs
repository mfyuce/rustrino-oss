//! Iggy snapshot TableProvider ve tablo config tipleri.

use std::any::Any;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::datasource::{MemTable, TableType};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use serde::Deserialize;

use tracing::debug;

use rustrino_core::sync::LockRecover;
use rustrino_core::{align_batch_to_schema, HybridBuffer};

// ─── Config types ─────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Deserialize)]
pub struct ColumnDef {
    pub name: String,
    #[serde(default = "default_col_type", rename = "type")]
    pub col_type: String,
}

fn default_col_type() -> String {
    "string".to_string()
}

fn col_arrow_type(t: &str) -> DataType {
    match t.to_ascii_lowercase().as_str() {
        "int" | "integer" | "int64" => DataType::Int64,
        "float" | "double" | "float64" => DataType::Float64,
        "bool" | "boolean" => DataType::Boolean,
        _ => DataType::Utf8,
    }
}

#[derive(Debug, Clone, Deserialize, Default, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum PayloadFormat {
    /// JSON parse (default).
    #[default]
    Json,
    /// Ham UTF-8 metin → tek "payload" Utf8 kolonuna + metadata.
    Utf8,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TableDef {
    /// SQL tablo adı.
    pub name: String,
    /// Iggy stream adı.
    pub stream: String,
    /// Iggy topic adı.
    pub topic: String,
    /// Iggy partition (1-indexed, default 1). Consumer group kullanılıyorsa atanır.
    #[serde(default = "default_partition")]
    pub partition: u32,
    /// Iggy consumer adı. Default: "rustrino-<catalog>-<table>".
    #[serde(default)]
    pub consumer_name: Option<String>,
    /// Consumer group adı. Set ise partition auto-assign; None → partition field kullan.
    #[serde(default)]
    pub consumer_group: Option<String>,
    /// Tablo kolonları (iggy_offset/iggy_partition otomatik eklenir).
    #[serde(default)]
    pub columns: Vec<ColumnDef>,
    /// Payload decode formatı.
    #[serde(default)]
    pub format: PayloadFormat,
    /// Buffer max satır. Default: 50000.
    #[serde(default = "default_max_rows")]
    pub max_rows: usize,
    /// Buffer TTL (saniye). None → sadece max_rows sınırlar.
    #[serde(default)]
    pub ttl_secs: Option<u64>,
    /// Poll interval ms (SDK seviyesinde). Default: 500.
    #[serde(default = "default_poll_ms")]
    pub poll_interval_ms: u64,
    /// Her poll'da okunacak max mesaj. Default: 100.
    #[serde(default = "default_batch_size")]
    pub batch_size: u32,
}

fn default_partition() -> u32 {
    1
}
fn default_max_rows() -> usize {
    50_000
}
fn default_poll_ms() -> u64 {
    500
}
fn default_batch_size() -> u32 {
    100
}

impl TableDef {
    /// Arrow schema: user kolonlar + iggy_offset (Int64) + iggy_partition (Int32).
    pub fn schema(&self) -> SchemaRef {
        let mut fields: Vec<Field> =
            if self.format == PayloadFormat::Utf8 || self.columns.is_empty() {
                vec![Field::new("payload", DataType::Utf8, true)]
            } else {
                self.columns
                    .iter()
                    .map(|c| Field::new(&c.name, col_arrow_type(&c.col_type), true))
                    .collect()
            };
        // Her tabloya Iggy metadata kolonları eklenir
        fields.push(Field::new("iggy_offset", DataType::Int64, true));
        fields.push(Field::new("iggy_partition", DataType::Int32, true));
        Arc::new(Schema::new(fields))
    }
}

// ─── Provider ─────────────────────────────────────────────────────────────────

#[derive(Debug)]
pub struct IggyTableProvider {
    buffer: Arc<Mutex<HybridBuffer>>,
    schema: SchemaRef,
    name: String,
}

impl IggyTableProvider {
    pub fn new(buffer: Arc<Mutex<HybridBuffer>>, def: &TableDef) -> Self {
        Self {
            buffer,
            schema: def.schema(),
            name: def.name.clone(),
        }
    }
}

#[async_trait]
impl TableProvider for IggyTableProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DfResult<Vec<TableProviderFilterPushDown>> {
        Ok(vec![
            TableProviderFilterPushDown::Unsupported;
            filters.len()
        ])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let batch = {
            // Poison-tolerant: a panic while the buffer was held (here or in the
            // subscriber) must not turn every later query on this table into a panic.
            let mut guard = self.buffer.lock_recover();
            let rows = guard.snapshot_ref();
            debug!(table = %self.name, rows = rows.len(), "Iggy snapshot scan");
            rustrino_core::flatten::rows_to_record_batch(rows)
                .map_err(|e| DataFusionError::External(e.into()))?
        };
        let aligned = align_batch_to_schema(&batch, self.schema.clone(), false)
            .map_err(|e| DataFusionError::External(e.into()))?;
        let mem = MemTable::try_new(aligned.schema(), vec![vec![aligned]])?;
        mem.scan(state, projection, filters, limit).await
    }
}

// ─── Tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    fn make_def(cols: Vec<(&str, &str)>, format: PayloadFormat) -> TableDef {
        TableDef {
            name: "test".into(),
            stream: "s".into(),
            topic: "t".into(),
            partition: 1,
            consumer_name: None,
            consumer_group: None,
            columns: cols
                .into_iter()
                .map(|(n, t)| ColumnDef {
                    name: n.into(),
                    col_type: t.into(),
                })
                .collect(),
            format,
            max_rows: 100,
            ttl_secs: None,
            poll_interval_ms: 500,
            batch_size: 100,
        }
    }

    #[test]
    fn schema_includes_metadata_columns() {
        let def = make_def(
            vec![("namespace", "string"), ("reason", "string")],
            PayloadFormat::Json,
        );
        let schema = def.schema();
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert!(names.contains(&"namespace"));
        assert!(names.contains(&"reason"));
        assert!(names.contains(&"iggy_offset"));
        assert!(names.contains(&"iggy_partition"));
        assert_eq!(schema.fields().len(), 4);
    }

    #[test]
    fn schema_utf8_format_has_payload_plus_metadata() {
        let def = make_def(vec![("ignored", "int")], PayloadFormat::Utf8);
        let schema = def.schema();
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, vec!["payload", "iggy_offset", "iggy_partition"]);
    }

    #[test]
    fn schema_empty_columns_defaults_to_payload_plus_metadata() {
        let def = make_def(vec![], PayloadFormat::Json);
        let schema = def.schema();
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, vec!["payload", "iggy_offset", "iggy_partition"]);
    }

    #[test]
    fn schema_int_float_bool_types() {
        let def = make_def(
            vec![("count", "int"), ("ratio", "float"), ("active", "bool")],
            PayloadFormat::Json,
        );
        let schema = def.schema();
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
        assert_eq!(schema.field(1).data_type(), &DataType::Float64);
        assert_eq!(schema.field(2).data_type(), &DataType::Boolean);
    }

    #[test]
    fn table_def_deserialize_defaults() {
        let json = r#"{
            "name": "events",
            "stream": "platform",
            "topic": "k8s-events"
        }"#;
        let def: TableDef = serde_json::from_str(json).unwrap();
        assert_eq!(def.partition, 1);
        assert_eq!(def.max_rows, 50_000);
        assert_eq!(def.format, PayloadFormat::Json);
        assert_eq!(def.poll_interval_ms, 500);
        assert_eq!(def.batch_size, 100);
    }

    /// Poisons the buffer mutex the way production would: a thread panics
    /// while it holds the guard.
    fn poison(buffer: &Arc<Mutex<HybridBuffer>>) {
        let b = Arc::clone(buffer);
        let joined = std::thread::spawn(move || {
            let _guard = b.lock().unwrap();
            panic!("panic while holding the Iggy buffer (test)");
        })
        .join();
        assert!(joined.is_err());
        assert!(buffer.is_poisoned());
    }

    #[tokio::test]
    async fn scan_recovers_a_poisoned_buffer() {
        use datafusion::prelude::SessionContext;

        let def = make_def(vec![("reason", "string")], PayloadFormat::Json);
        let buffer = Arc::new(Mutex::new(HybridBuffer::new(10, None)));
        let row = serde_json::json!({"reason": "Pulling", "iggy_offset": 7, "iggy_partition": 1});
        buffer.lock().unwrap().push(row);
        poison(&buffer);

        // OLD code path: the former `lock().expect(..)` of scan() panics.
        let old = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            buffer.lock().expect("Iggy buffer poisoned").len()
        }));
        let payload = old.expect_err("plain lock().expect() must panic");
        let msg = payload
            .downcast_ref::<String>()
            .cloned()
            .unwrap_or_default();
        assert!(
            msg.starts_with("Iggy buffer poisoned: PoisonError"),
            "{msg}"
        );

        // NEW: the query still answers from the buffered data.
        let ctx = SessionContext::new();
        let provider = IggyTableProvider::new(Arc::clone(&buffer), &def);
        ctx.register_table("events", Arc::new(provider)).unwrap();
        let df = ctx
            .sql("SELECT reason, iggy_offset FROM events")
            .await
            .unwrap();
        let batches = df.collect().await.unwrap();
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 1, "the buffered row survives the poisoning");
    }

    #[test]
    fn table_def_deserialize_full() {
        let json = r#"{
            "name": "orders",
            "stream": "commerce",
            "topic": "orders",
            "partition": 2,
            "consumer_group": "rustrino-grp",
            "columns": [{"name":"amount","type":"float"}],
            "format": "utf8",
            "max_rows": 1000,
            "ttl_secs": 3600
        }"#;
        let def: TableDef = serde_json::from_str(json).unwrap();
        assert_eq!(def.partition, 2);
        assert_eq!(def.consumer_group.as_deref(), Some("rustrino-grp"));
        assert_eq!(def.format, PayloadFormat::Utf8);
        assert_eq!(def.max_rows, 1000);
    }
}
