#![allow(clippy::needless_lifetimes, clippy::type_complexity)]
use std::sync::Arc;

use chrono::Utc;
use datafusion::arrow::array::{Float64Builder, MapBuilder, RecordBatch, StringBuilder};
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
use datafusion::catalog::TableProvider;
use datafusion::common::{DataFusionError, ScalarValue};
use datafusion::error::Result as DfResult;
use datafusion::logical_expr::Expr;
use tracing::debug;

use crate::client::{PromData, PromMatrixEntry, PromVectorEntry, PrometheusClient};
use crate::provider::{PromInstantProvider, PromRangeProvider};

/// R09c: `labels_map Map<Utf8,Utf8>` için DataType. MapBuilder default
/// field isimleri ("entries"/"keys"/"values") ile üretilen MapArray tipiyle
/// birebir eşleşmeli — `RecordBatch::try_new` schema validasyonu sıkı.
fn labels_map_dtype() -> DataType {
    DataType::Map(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(Fields::from(vec![
                Field::new("keys", DataType::Utf8, false),
                Field::new("values", DataType::Utf8, true),
            ])),
            false,
        )),
        false,
    )
}

/// Schema'yı `prom_instant` ve `prom_query` arasında paylaş. `provider`
/// modülü de aynı schema'yı kullanır (`TableProvider::schema()`).
///
/// 6 kolon: metric_name, labels (JSON str), timestamp, value, value_str,
/// labels_map (Map<Utf8,Utf8>). `labels` korunuyor — LIKE pushdown
/// (`provider::augment_query`) ve mevcut production SQL'ler bozulmaz.
pub(crate) fn prom_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("metric_name", DataType::Utf8, true),
        Field::new("labels", DataType::Utf8, false),
        Field::new("timestamp", DataType::Float64, false),
        Field::new("value", DataType::Float64, true),
        Field::new("value_str", DataType::Utf8, true),
        Field::new("labels_map", labels_map_dtype(), true),
    ]))
}

fn extract_string(e: &Expr, name: &str) -> DfResult<String> {
    match e {
        Expr::Literal(ScalarValue::Utf8(Some(s)), _)
        | Expr::Literal(ScalarValue::LargeUtf8(Some(s)), _) => Ok(s.clone()),
        other => Err(DataFusionError::Plan(format!(
            "{name}: VARCHAR bekleniyor, got {other:?}"
        ))),
    }
}

fn extract_int(e: &Expr, name: &str) -> DfResult<i64> {
    match e {
        Expr::Literal(ScalarValue::Int64(Some(v)), _) => Ok(*v),
        Expr::Literal(ScalarValue::Int32(Some(v)), _) => Ok(*v as i64),
        Expr::Literal(ScalarValue::Int16(Some(v)), _) => Ok(*v as i64),
        Expr::Literal(ScalarValue::Int8(Some(v)), _) => Ok(*v as i64),
        Expr::Literal(ScalarValue::UInt64(Some(v)), _) => Ok(*v as i64),
        Expr::Literal(ScalarValue::UInt32(Some(v)), _) => Ok(*v as i64),
        Expr::Literal(ScalarValue::Float64(Some(v)), _) => Ok(*v as i64),
        Expr::Literal(ScalarValue::Utf8(Some(s)), _)
        | Expr::Literal(ScalarValue::LargeUtf8(Some(s)), _) => s
            .parse::<i64>()
            .map_err(|e| DataFusionError::Plan(format!("{name}: int parse: {e}"))),
        other => Err(DataFusionError::Plan(format!(
            "{name}: INT bekleniyor, got {other:?}"
        ))),
    }
}

/// SQL `NULL` literal → `None`; numerik literal → `Some(i64)`. Pozisyonel
/// TVF arg'ları için arg atlama yolu (`prom_instant('up', NULL)` gibi).
fn extract_optional_int(e: &Expr, name: &str) -> DfResult<Option<i64>> {
    match e {
        Expr::Literal(ScalarValue::Int64(None), _)
        | Expr::Literal(ScalarValue::Int32(None), _)
        | Expr::Literal(ScalarValue::Int16(None), _)
        | Expr::Literal(ScalarValue::Int8(None), _)
        | Expr::Literal(ScalarValue::UInt64(None), _)
        | Expr::Literal(ScalarValue::UInt32(None), _)
        | Expr::Literal(ScalarValue::Float64(None), _)
        | Expr::Literal(ScalarValue::Utf8(None), _)
        | Expr::Literal(ScalarValue::LargeUtf8(None), _)
        | Expr::Literal(ScalarValue::Null, _) => Ok(None),
        other => extract_int(other, name).map(Some),
    }
}

/// SQL `NULL` literal → `None`; string literal → `Some(s)`.
fn extract_optional_string(e: &Expr, name: &str) -> DfResult<Option<String>> {
    match e {
        Expr::Literal(ScalarValue::Utf8(None), _)
        | Expr::Literal(ScalarValue::LargeUtf8(None), _)
        | Expr::Literal(ScalarValue::Null, _) => Ok(None),
        other => extract_string(other, name).map(Some),
    }
}

/// Vector / Matrix yanıtlarını ortak `prom_schema()` RecordBatch'ine çevir.
pub(crate) fn to_record_batch(data: PromData) -> DfResult<RecordBatch> {
    let schema = prom_schema();
    let mut metric_name_b = StringBuilder::new();
    let mut labels_b = StringBuilder::new();
    let mut ts_b = Float64Builder::new();
    let mut val_b = Float64Builder::new();
    let mut val_str_b = StringBuilder::new();
    let mut labels_map_b: MapBuilder<StringBuilder, StringBuilder> =
        MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());

    fn prepare_metric<'a>(
        metric: &'a std::collections::HashMap<String, String>,
    ) -> DfResult<(Option<&'a str>, String, Vec<(&'a str, &'a str)>)> {
        let name = metric.get("__name__").map(|s| s.as_str());
        let other_labels: std::collections::BTreeMap<&str, &str> = metric
            .iter()
            .filter(|(k, _)| k.as_str() != "__name__")
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        let labels_json = serde_json::to_string(&other_labels)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let sorted_labels: Vec<(&str, &str)> = other_labels.into_iter().collect();
        Ok((name, labels_json, sorted_labels))
    }

    /// Tek bir `(metric, sample)` çiftini beş skaler + bir map builder'a yaz.
    #[allow(clippy::too_many_arguments)]
    fn push_sample(
        metric_name_b: &mut StringBuilder,
        labels_b: &mut StringBuilder,
        ts_b: &mut Float64Builder,
        val_b: &mut Float64Builder,
        val_str_b: &mut StringBuilder,
        labels_map_b: &mut MapBuilder<StringBuilder, StringBuilder>,
        name: Option<&str>,
        labels_json: &str,
        sorted_labels: &[(&str, &str)],
        sample: &[serde_json::Value; 2],
    ) -> DfResult<()> {
        let ts = match &sample[0] {
            serde_json::Value::Number(n) => n.as_f64().unwrap_or(0.0),
            _ => 0.0,
        };
        let val: Option<f64> = match &sample[1] {
            serde_json::Value::String(s) => s.parse::<f64>().ok(),
            serde_json::Value::Number(n) => n.as_f64(),
            _ => None,
        };
        match name {
            Some(n) => metric_name_b.append_value(n),
            None => metric_name_b.append_null(),
        }
        labels_b.append_value(labels_json);
        ts_b.append_value(ts);
        match val {
            Some(v) => val_b.append_value(v),
            None => val_b.append_null(),
        }
        val_str_b.append_null();
        // R09c: labels_map — BTreeMap순 (JSON과 동일 order)으로 키-값 삽입
        for (k, v) in sorted_labels {
            labels_map_b.keys().append_value(*k);
            labels_map_b.values().append_value(*v);
        }
        labels_map_b
            .append(true)
            .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
        Ok(())
    }

    match data {
        PromData::Vector(entries) => {
            for PromVectorEntry { metric, value } in &entries {
                let (name, labels_json, sorted_labels) = prepare_metric(metric)?;
                push_sample(
                    &mut metric_name_b,
                    &mut labels_b,
                    &mut ts_b,
                    &mut val_b,
                    &mut val_str_b,
                    &mut labels_map_b,
                    name,
                    &labels_json,
                    &sorted_labels,
                    value,
                )?;
            }
        }
        PromData::Matrix(entries) => {
            for PromMatrixEntry { metric, values } in &entries {
                let (name, labels_json, sorted_labels) = prepare_metric(metric)?;
                for sample in values {
                    push_sample(
                        &mut metric_name_b,
                        &mut labels_b,
                        &mut ts_b,
                        &mut val_b,
                        &mut val_str_b,
                        &mut labels_map_b,
                        name,
                        &labels_json,
                        &sorted_labels,
                        sample,
                    )?;
                }
            }
        }
        PromData::Scalar([ts_v, value_v]) => {
            let ts = match &ts_v {
                serde_json::Value::Number(n) => n.as_f64().unwrap_or(0.0),
                _ => 0.0,
            };
            let val: Option<f64> = match &value_v {
                serde_json::Value::String(s) => s.parse::<f64>().ok(),
                serde_json::Value::Number(n) => n.as_f64(),
                _ => None,
            };
            metric_name_b.append_null();
            labels_b.append_value("{}");
            ts_b.append_value(ts);
            match val {
                Some(v) => val_b.append_value(v),
                None => val_b.append_null(),
            }
            val_str_b.append_null();
            labels_map_b
                .append(true)
                .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
        }
        PromData::String([ts_v, str_v]) => {
            let ts = match &ts_v {
                serde_json::Value::Number(n) => n.as_f64().unwrap_or(0.0),
                _ => 0.0,
            };
            let s = match &str_v {
                serde_json::Value::String(s) => Some(s.as_str()),
                _ => None,
            };
            metric_name_b.append_null();
            labels_b.append_value("{}");
            ts_b.append_value(ts);
            val_b.append_null();
            match s {
                Some(sv) => val_str_b.append_value(sv),
                None => val_str_b.append_null(),
            }
            labels_map_b
                .append(true)
                .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
        }
    }

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(metric_name_b.finish()),
            Arc::new(labels_b.finish()),
            Arc::new(ts_b.finish()),
            Arc::new(val_b.finish()),
            Arc::new(val_str_b.finish()),
            Arc::new(labels_map_b.finish()),
        ],
    )
    .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
}

#[derive(Debug)]
pub struct PromInstantTvf {
    client: Arc<PrometheusClient>,
}

impl PromInstantTvf {
    pub fn new(client: Arc<PrometheusClient>) -> Self {
        Self { client }
    }
}

impl datafusion::catalog::TableFunctionImpl for PromInstantTvf {
    fn call(&self, args: &[Expr]) -> DfResult<Arc<dyn TableProvider>> {
        let mut iter = args.iter();
        let query = match iter.next() {
            Some(e) => extract_string(e, "prom_instant: 1. argüman query")?,
            None => return Err(DataFusionError::Plan("prom_instant: query zorunlu".into())),
        };
        let time_secs: Option<f64> = match iter.next() {
            Some(e) => extract_optional_int(e, "prom_instant: 2. argüman time")?.map(|v| v as f64),
            None => None,
        };

        debug!(?query, ?time_secs, "prom_instant call");
        // R09a: lazy provider — fetch async `scan()` yolunda; metric_name
        // Eq filter PromQL'e enjekte edilir.
        Ok(Arc::new(PromInstantProvider::new(
            self.client.clone(),
            query,
            time_secs,
        )))
    }
}

#[derive(Debug)]
pub struct PromRangeTvf {
    client: Arc<PrometheusClient>,
}

impl PromRangeTvf {
    pub fn new(client: Arc<PrometheusClient>) -> Self {
        Self { client }
    }
}

impl datafusion::catalog::TableFunctionImpl for PromRangeTvf {
    fn call(&self, args: &[Expr]) -> DfResult<Arc<dyn TableProvider>> {
        let mut iter = args.iter();
        let query = match iter.next() {
            Some(e) => extract_string(e, "prom_query: 1. argüman query")?,
            None => return Err(DataFusionError::Plan("prom_query: query zorunlu".into())),
        };
        let now_secs = Utc::now().timestamp();
        let start_secs = match iter.next() {
            Some(e) => extract_optional_int(e, "prom_query: 2. argüman start")?
                .map(|v| v as f64)
                .unwrap_or((now_secs - 60 * 60) as f64),
            None => (now_secs - 60 * 60) as f64,
        };
        let end_secs = match iter.next() {
            Some(e) => extract_optional_int(e, "prom_query: 3. argüman end")?
                .map(|v| v as f64)
                .unwrap_or(now_secs as f64),
            None => now_secs as f64,
        };
        let step = match iter.next() {
            Some(e) => extract_optional_string(e, "prom_query: 4. argüman step")?
                .unwrap_or_else(|| "15s".to_string()),
            None => "15s".to_string(),
        };

        debug!(?query, start_secs, end_secs, %step, "prom_query call");
        Ok(Arc::new(PromRangeProvider::new(
            self.client.clone(),
            query,
            start_secs,
            end_secs,
            step,
        )))
    }
}
