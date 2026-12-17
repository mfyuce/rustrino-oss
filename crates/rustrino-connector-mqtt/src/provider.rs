//! MQTT snapshot `TableProvider`.
//!
//! `scan()` çağrıldığında buffer'ın o andaki içeriğini (`snapshot()`) döner.
//! Herhangi bir filter pushdown yok — SELECT WHERE DataFusion tarafında uygulanır
//! (streaming buffer'ın "WHERE→broker" pushdown'u anlamsız; broker tarafı zaten
//! topic filtresi kullanıyor).

use std::any::Any;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::datasource::{MemTable, TableType};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use serde::Deserialize;
use tracing::debug;

use rustrino_core::align_batch_to_schema;

use rustrino_core::sync::RwLockRecover;
use rustrino_core::HybridBuffer;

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

/// Payload format.
#[derive(Debug, Clone, Deserialize, Default, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum PayloadFormat {
    /// JSON parse (default).
    #[default]
    Json,
    /// CBOR decode (content-format 60, ciborium).
    Cbor,
    /// Ham UTF-8 metin → tek "payload" Utf8 kolonuna.
    Utf8,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TableDef {
    /// SQL tablo adı.
    pub name: String,
    /// MQTT subscription filtresi (wildcard +/# destekli).
    pub topic: String,
    /// Tablo kolonları (`format: utf8` ise atlanabilir → `[{payload, string}]`).
    #[serde(default)]
    pub columns: Vec<ColumnDef>,
    /// Payload decode formatı. Default: json.
    #[serde(default)]
    pub format: PayloadFormat,
    /// Buffer maksimum satır sayısı. Default: 10000.
    #[serde(default = "default_max_rows")]
    pub max_rows: usize,
    /// Buffer TTL (saniye). None → sonsuz (sadece max_rows tarafından sınırlanır).
    #[serde(default)]
    pub ttl_secs: Option<u64>,
}

fn default_max_rows() -> usize {
    10_000
}

impl TableDef {
    /// Bu config'den Arrow schema üret. `format: utf8` → tek "payload" kolonu.
    pub fn schema(&self) -> SchemaRef {
        if self.columns.is_empty() || self.format == PayloadFormat::Utf8 {
            Arc::new(Schema::new(vec![Field::new(
                "payload",
                DataType::Utf8,
                true,
            )]))
        } else {
            let fields: Vec<Field> = self
                .columns
                .iter()
                .map(|c| Field::new(&c.name, col_arrow_type(&c.col_type), true))
                .collect();
            Arc::new(Schema::new(fields))
        }
    }
}

// ─── Provider ─────────────────────────────────────────────────────────────────

#[derive(Debug)]
pub struct MqttTableProvider {
    buffer: Arc<RwLock<HybridBuffer>>,
    schema: SchemaRef,
    /// Tablo adı (log için).
    name: String,
}

impl MqttTableProvider {
    pub fn new(buffer: Arc<RwLock<HybridBuffer>>, def: &TableDef) -> Self {
        Self {
            buffer,
            schema: def.schema(),
            name: def.name.clone(),
        }
    }
}

#[async_trait]
impl TableProvider for MqttTableProvider {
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
        // Buffer snapshot'ı — broker-side pushdown anlamsız; hepsi Unsupported.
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
            let guard = self.buffer.read_recover();
            let rows = guard.snapshot_ref_read();
            debug!(table = %self.name, rows = rows.len(), "MQTT snapshot scan");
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

    #[test]
    fn schema_from_columns() {
        let def = TableDef {
            name: "t".into(),
            topic: "a".into(),
            columns: vec![
                ColumnDef {
                    name: "id".into(),
                    col_type: "int".into(),
                },
                ColumnDef {
                    name: "name".into(),
                    col_type: "string".into(),
                },
            ],
            format: PayloadFormat::Json,
            max_rows: 100,
            ttl_secs: None,
        };
        let schema = def.schema();
        assert_eq!(schema.fields().len(), 2);
        assert_eq!(schema.field(0).name(), "id");
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
        assert_eq!(schema.field(1).name(), "name");
    }

    #[test]
    fn schema_utf8_format_single_payload_column() {
        let def = TableDef {
            name: "raw".into(),
            topic: "t".into(),
            columns: vec![ColumnDef {
                name: "ignored".into(),
                col_type: "int".into(),
            }],
            format: PayloadFormat::Utf8,
            max_rows: 100,
            ttl_secs: None,
        };
        let schema = def.schema();
        assert_eq!(schema.fields().len(), 1);
        assert_eq!(schema.field(0).name(), "payload");
    }

    #[tokio::test]
    async fn scan_recovers_a_poisoned_buffer() {
        use datafusion::prelude::SessionContext;

        let def = TableDef {
            name: "sensors".into(),
            topic: "sensors/#".into(),
            columns: vec![ColumnDef {
                name: "room".into(),
                col_type: "string".into(),
            }],
            format: PayloadFormat::Json,
            max_rows: 10,
            ttl_secs: None,
        };
        let buffer = Arc::new(RwLock::new(HybridBuffer::new(10, None)));
        buffer
            .write()
            .unwrap()
            .push(serde_json::json!({"room": "kitchen"}));
        let b = Arc::clone(&buffer);
        let joined = std::thread::spawn(move || {
            let _guard = b.write().unwrap();
            panic!("panic while holding the MQTT buffer (test)");
        })
        .join();
        assert!(joined.is_err() && buffer.is_poisoned());

        // OLD code path: the former `read().expect(..)` of scan() panics.
        let old = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            buffer.read().expect("MQTT buffer poisoned").len()
        }));
        let payload = old.expect_err("plain read().expect() must panic");
        let msg = payload
            .downcast_ref::<String>()
            .cloned()
            .unwrap_or_default();
        assert!(
            msg.starts_with("MQTT buffer poisoned: PoisonError"),
            "{msg}"
        );

        // NEW: the query still answers from the buffered data.
        let ctx = SessionContext::new();
        let provider = MqttTableProvider::new(Arc::clone(&buffer), &def);
        ctx.register_table("sensors", Arc::new(provider)).unwrap();
        let df = ctx.sql("SELECT room FROM sensors").await.unwrap();
        let batches = df.collect().await.unwrap();
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 1, "the buffered row survives the poisoning");
    }

    #[test]
    fn schema_empty_columns_defaults_to_payload() {
        let def = TableDef {
            name: "t".into(),
            topic: "t".into(),
            columns: vec![],
            format: PayloadFormat::Json,
            max_rows: 100,
            ttl_secs: None,
        };
        let schema = def.schema();
        assert_eq!(schema.fields().len(), 1);
        assert_eq!(schema.field(0).name(), "payload");
    }
}
