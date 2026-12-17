//! CoAP-Observe client (RFC 7641) — background subscriber + snapshot TableProvider.
//!
//! `UdpCoAPClient::observe(path, handler)` ile kayıt olunur; sunucu kaynak
//! değiştiğinde handler çağrılır → `rustrino_core::HybridBuffer`'a push.
//! `CoapObserveTableProvider::scan()` → sorgu anındaki snapshot.
//!
//! Reconnect: kayıt başarısız olursa 10s bekle + tekrar dene.
//! Kayıt sonrası gelen bildirim durması tespit edilmez (MVP); TTL eviction
//! eski veriyi temizler. CoAP-rs issue #68 server-side limitation değil
//! client-side; client observe API çalışıyor.

use std::any::Any;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

/// Global CoAP-Observe bildirim sayacı — `/metrics`'te `rustrino_coap_observe_notifications_total`.
pub static COAP_OBSERVE_NOTIFICATIONS_TOTAL: AtomicU64 = AtomicU64::new(0);

/// `(notifications_total)` — metrics endpoint için.
pub fn coap_observe_stats() -> u64 {
    COAP_OBSERVE_NOTIFICATIONS_TOTAL.load(Ordering::Relaxed)
}

use anyhow::{anyhow, Result};
use async_trait::async_trait;
use coap::UdpCoAPClient;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::datasource::{MemTable, TableType};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use serde::Deserialize;
use serde_json::Value;
use tracing::{debug, error, info, warn};

use rustrino_core::supervise::catch_panic_sync;
use rustrino_core::sync::RwLockRecover;
use rustrino_core::{align_batch_to_schema, HybridBuffer};

use crate::client::cbor_to_json_value;

// ─── Config ───────────────────────────────────────────────────────────────────

/// CoAP payload formatı.
#[derive(Debug, Clone, Deserialize, Default, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum ObserveFormat {
    #[default]
    Json,
    Cbor,
    /// Ham UTF-8 → tek "payload" kolonu.
    Utf8,
}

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

/// Tek bir CoAP-Observe kaynağı.
#[derive(Debug, Clone, Deserialize)]
pub struct ObserveTableDef {
    /// SQL tablo adı.
    pub name: String,
    /// Tam CoAP kaynak URL'si: `coap://host:port/path`.
    pub url: String,
    /// Tablo kolonları (`format: utf8` veya boşsa `[{payload, string}]`).
    #[serde(default)]
    pub columns: Vec<ColumnDef>,
    /// Payload decode formatı. Default: json.
    #[serde(default)]
    pub format: ObserveFormat,
    /// Buffer max satır sayısı. Default: 1000.
    #[serde(default = "default_max_rows")]
    pub max_rows: usize,
    /// Buffer TTL (saniye). None → yalnızca max_rows.
    #[serde(default)]
    pub ttl_secs: Option<u64>,
}

fn default_max_rows() -> usize {
    1_000
}

impl ObserveTableDef {
    pub fn schema(&self) -> SchemaRef {
        if self.columns.is_empty() || self.format == ObserveFormat::Utf8 {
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

// ─── TableProvider ─────────────────────────────────────────────────────────────

/// Snapshot-at-query CoAP-Observe TableProvider.
#[derive(Debug)]
pub struct CoapObserveTableProvider {
    buffer: Arc<RwLock<HybridBuffer>>,
    schema: SchemaRef,
    name: String,
}

impl CoapObserveTableProvider {
    pub fn new(buffer: Arc<RwLock<HybridBuffer>>, def: &ObserveTableDef) -> Self {
        Self {
            buffer,
            schema: def.schema(),
            name: def.name.clone(),
        }
    }
}

#[async_trait]
impl TableProvider for CoapObserveTableProvider {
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
            // observe handler) must not turn every later query into a panic.
            let guard = self.buffer.read_recover();
            let rows = guard.snapshot_ref_read();
            debug!(table = %self.name, rows = rows.len(), "CoAP observe snapshot scan");
            rustrino_core::flatten::rows_to_record_batch(rows)
                .map_err(|e| DataFusionError::External(e.into()))?
        };
        let aligned = align_batch_to_schema(&batch, self.schema.clone(), false)
            .map_err(|e| DataFusionError::External(e.into()))?;
        let mem = MemTable::try_new(aligned.schema(), vec![vec![aligned]])?;
        mem.scan(state, projection, filters, limit).await
    }
}

// ─── Background observe task ───────────────────────────────────────────────────

/// CoAP-Observe background task. Başarısız kayıt → 10s sonra tekrar dene.
/// Başarılı kayıt → bildirimler handler ile buffer'a push edilir.
/// Task'ı durdurmak için abort handle kullanılabilir (MVP'de kullanılmıyor).
pub async fn start_observe(
    url: String,
    buffer: Arc<RwLock<HybridBuffer>>,
    format: ObserveFormat,
    catalog: String,
) {
    let mut retry_delay_secs = 5u64;
    loop {
        info!(catalog = %catalog, url = %url, "CoAP Observe: bağlanıyor");
        match observe_session(&url, Arc::clone(&buffer), &format).await {
            Ok(()) => {
                // Normalde burada olmaz (observe session sonsuza gider)
                retry_delay_secs = 5;
            }
            Err(e) => {
                warn!(catalog = %catalog, url = %url, err = %e,
                      delay_secs = retry_delay_secs,
                      "CoAP Observe kayıt başarısız — yeniden deneniyor");
                tokio::time::sleep(Duration::from_secs(retry_delay_secs)).await;
                retry_delay_secs = (retry_delay_secs * 2).min(60);
            }
        }
    }
}

async fn observe_session(
    url: &str,
    buffer: Arc<RwLock<HybridBuffer>>,
    format: &ObserveFormat,
) -> Result<()> {
    let (host_port, path) = parse_coap_resource_url(url)?;

    let client = UdpCoAPClient::new(host_port.as_str())
        .await
        .map_err(|e| anyhow!("CoAP Observe bağlantı {url}: {e}"))?;

    let buf = Arc::clone(&buffer);
    let fmt = format.clone();
    let resource = url.to_string();
    // The coap crate calls this handler from its own spawned task for every
    // notification after the registration response, out of reach of the
    // supervisor around `start_observe`: a panic there would end that task,
    // and with it the observation, silently. Contain it per notification.
    let handler = move |msg: coap_lite::Packet| {
        if let Err(panic) = catch_panic_sync(|| store_notification(&msg.payload, &fmt, &buf)) {
            error!(url = %resource, panic = %panic, "CoAP observe handler panicked; notification dropped");
        }
    };

    let _cancel = client
        .observe(&path, handler)
        .await
        .map_err(|e| anyhow!("CoAP Observe kayıt {url}: {e}"))?;

    info!(url = %url, "CoAP Observe: kayıt başarılı — bildirimler alınıyor");

    // `_cancel` dropped → observe API'ye göre sonsuza kadar devam eder.
    // Bu task'ı canlı tutalım — 1 saatte bir dönüyoruz (reconnect loop için).
    // Gerçek fail tespiti: client transport kapanırsa rx_observe kapanır,
    // spawned observe task sessizce bitiyor. MVPde kabul edilebilir.
    loop {
        tokio::time::sleep(Duration::from_secs(3600)).await;
    }
}

/// Decodes one observe notification and appends it to the table's buffer.
/// Poison-tolerant: a panic while the buffer was held (e.g. during a scan)
/// must not make every later notification panic.
fn store_notification(payload: &[u8], format: &ObserveFormat, buffer: &RwLock<HybridBuffer>) {
    match decode_observe_payload(payload, format) {
        Ok(val) => {
            buffer.write_recover().push(val);
            COAP_OBSERVE_NOTIFICATIONS_TOTAL.fetch_add(1, Ordering::Relaxed);
        }
        Err(e) => warn!("CoAP observe payload decode: {e}"),
    }
}

/// `coap://host:port/path?query` → `("host:port", "/path")`.
fn parse_coap_resource_url(url: &str) -> Result<(String, String)> {
    let rest = url
        .strip_prefix("coap://")
        .ok_or_else(|| anyhow!("CoAP URL 'coap://' ile başlamalı: {url}"))?;

    let (host_port, path_part) = rest
        .split_once('/')
        .map(|(h, p)| (h.to_string(), format!("/{p}")))
        .unwrap_or_else(|| (rest.to_string(), "/".to_string()));

    // Query string'i path'tan ayır (observe path'te query yok ama güvenlik için)
    let path = path_part
        .split_once('?')
        .map(|(p, _)| p.to_string())
        .unwrap_or(path_part);

    if host_port.is_empty() {
        return Err(anyhow!("CoAP URL host:port bulunamadı: {url}"));
    }

    Ok((host_port, path))
}

fn decode_observe_payload(payload: &[u8], format: &ObserveFormat) -> Result<Value> {
    match format {
        ObserveFormat::Json => {
            serde_json::from_slice(payload).map_err(|e| anyhow!("JSON decode: {e}"))
        }
        ObserveFormat::Cbor => cbor_to_json_value(payload),
        ObserveFormat::Utf8 => {
            let s = std::str::from_utf8(payload).map_err(|e| anyhow!("UTF-8: {e}"))?;
            let mut m = serde_json::Map::new();
            m.insert("payload".into(), Value::String(s.to_string()));
            Ok(Value::Object(m))
        }
    }
}

// ─── Tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_url_host_port_path() {
        let (hp, path) = parse_coap_resource_url("coap://192.168.1.1:5683/sensors/temp").unwrap();
        assert_eq!(hp, "192.168.1.1:5683");
        assert_eq!(path, "/sensors/temp");
    }

    #[test]
    fn parse_url_root_path() {
        let (hp, path) = parse_coap_resource_url("coap://broker:5683").unwrap();
        assert_eq!(hp, "broker:5683");
        assert_eq!(path, "/");
    }

    #[test]
    fn parse_url_strips_query() {
        let (_, path) = parse_coap_resource_url("coap://h:5683/path?x=1").unwrap();
        assert_eq!(path, "/path");
    }

    #[test]
    fn parse_url_bad_scheme_errors() {
        assert!(parse_coap_resource_url("http://h/path").is_err());
    }

    #[test]
    fn decode_json_payload() {
        let b = br#"{"temp":22.5}"#;
        let v = decode_observe_payload(b, &ObserveFormat::Json).unwrap();
        assert!(v["temp"].as_f64().is_some());
    }

    #[test]
    fn decode_utf8_payload_wraps() {
        let b = b"hello";
        let v = decode_observe_payload(b, &ObserveFormat::Utf8).unwrap();
        assert_eq!(v["payload"], Value::String("hello".into()));
    }

    #[test]
    fn schema_utf8_format_single_column() {
        let def = ObserveTableDef {
            name: "t".into(),
            url: "coap://h/p".into(),
            columns: vec![],
            format: ObserveFormat::Utf8,
            max_rows: 100,
            ttl_secs: None,
        };
        let schema = def.schema();
        assert_eq!(schema.fields().len(), 1);
        assert_eq!(schema.field(0).name(), "payload");
    }

    /// A buffer holding one row, poisoned the way production would poison it:
    /// a thread panics while it holds the write guard.
    fn poisoned_buffer() -> Arc<RwLock<HybridBuffer>> {
        let buffer = Arc::new(RwLock::new(HybridBuffer::new(10, None)));
        buffer
            .write()
            .unwrap()
            .push(serde_json::json!({"temp": 21.5}));
        let b = Arc::clone(&buffer);
        let joined = std::thread::spawn(move || {
            let _guard = b.write().unwrap();
            panic!("panic while holding the CoAP observe buffer (test)");
        })
        .join();
        assert!(joined.is_err() && buffer.is_poisoned());
        buffer
    }

    fn panic_text(payload: &(dyn std::any::Any + Send)) -> String {
        payload
            .downcast_ref::<String>()
            .cloned()
            .unwrap_or_default()
    }

    #[test]
    fn store_notification_recovers_a_poisoned_buffer() {
        let buffer = poisoned_buffer();

        // OLD code path: the former `write().expect(..)` in the observe handler.
        let old = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let val = decode_observe_payload(br#"{"temp":1}"#, &ObserveFormat::Json).unwrap();
            buffer
                .write()
                .expect("CoAP observe buffer poisoned")
                .push(val);
        }));
        let msg = panic_text(&*old.expect_err("plain write().expect() must panic"));
        assert!(
            msg.starts_with("CoAP observe buffer poisoned: PoisonError"),
            "{msg}"
        );

        // NEW: stored and counted.
        let before = coap_observe_stats();
        store_notification(br#"{"temp":22.0}"#, &ObserveFormat::Json, &buffer);
        assert_eq!(buffer.read_recover().len(), 2);
        assert!(coap_observe_stats() > before);
    }

    #[tokio::test]
    async fn scan_recovers_a_poisoned_buffer() {
        use datafusion::prelude::SessionContext;

        let buffer = poisoned_buffer();
        let def = ObserveTableDef {
            name: "temps".into(),
            url: "coap://h/p".into(),
            columns: vec![ColumnDef {
                name: "temp".into(),
                col_type: "float".into(),
            }],
            format: ObserveFormat::Json,
            max_rows: 10,
            ttl_secs: None,
        };

        // OLD code path: the former `read().expect(..)` of scan() panics.
        let old = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            buffer.read().expect("CoAP observe buffer poisoned").len()
        }));
        let msg = panic_text(&*old.expect_err("plain read().expect() must panic"));
        assert!(
            msg.starts_with("CoAP observe buffer poisoned: PoisonError"),
            "{msg}"
        );

        // NEW: the query still answers from the buffered data.
        let ctx = SessionContext::new();
        let provider = CoapObserveTableProvider::new(Arc::clone(&buffer), &def);
        ctx.register_table("temps", Arc::new(provider)).unwrap();
        let df = ctx.sql("SELECT temp FROM temps").await.unwrap();
        let batches = df.collect().await.unwrap();
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 1, "the buffered row survives the poisoning");
    }

    #[test]
    fn schema_json_format_uses_columns() {
        let def = ObserveTableDef {
            name: "t".into(),
            url: "coap://h/p".into(),
            columns: vec![ColumnDef {
                name: "temp".into(),
                col_type: "float".into(),
            }],
            format: ObserveFormat::Json,
            max_rows: 100,
            ttl_secs: None,
        };
        let schema = def.schema();
        assert_eq!(schema.field(0).name(), "temp");
        assert_eq!(schema.field(0).data_type(), &DataType::Float64);
    }
}
