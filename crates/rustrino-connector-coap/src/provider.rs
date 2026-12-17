//! CoAP `TableProvider` — config-tanımlı tablo, query-param pushdown.
//!
//! Her tablo bir CoAP path'e map'lenir. `WHERE col=val` → `?col=val` query
//! string'ine dönüştürülür (Exact pushdown — server değeri filtreler).
//! `IN (v1, v2, ...)` → `col=v1&col=v2` (tekrarlı param, Exact).
//! Projection pushdown: DataFusion `scan()` sonrası `align_batch_to_schema`
//! istenen kolonlara daraltır.

use std::any::Any;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::ScalarValue;
use datafusion::datasource::{MemTable, TableType};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::{Expr, Operator, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use serde::Deserialize;
use tracing::debug;

use rustrino_core::{align_batch_to_schema, rows_from_value};

use crate::client::CoapClient;

// ─── Config types ─────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Deserialize)]
pub struct ColumnDef {
    pub name: String,
    /// `string` | `int` | `float` | `bool` (default `string`).
    #[serde(default = "default_col_type", rename = "type")]
    pub col_type: String,
}

fn default_col_type() -> String {
    "string".to_string()
}

fn col_arrow_type(t: &str) -> DataType {
    match t.to_ascii_lowercase().as_str() {
        "int" | "integer" | "int64" => DataType::Int64,
        "float" | "double" | "number" | "float64" => DataType::Float64,
        "bool" | "boolean" => DataType::Boolean,
        _ => DataType::Utf8,
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct TableDef {
    /// SQL tablo adı.
    pub name: String,
    /// CoAP path. Ör. `/sensors/temperature`.
    pub path: String,
    /// Tablo kolonları.
    pub columns: Vec<ColumnDef>,
    /// WHERE pushdown'ı destekleyen kolon adları (→ query string param).
    /// `WHERE room='kitchen'` → `?room=kitchen`.
    #[serde(default)]
    pub query_params: Vec<String>,
    /// Response içindeki satır kökü (RFC 6901 pointer). Default: auto-detect
    /// (`rustrino_core::rows_from_value` — data/items/results ya da dizi).
    #[serde(default)]
    pub json_pointer: Option<String>,
}

// ─── Provider ─────────────────────────────────────────────────────────────────

#[derive(Debug)]
pub struct CoapTableProvider {
    client: Arc<CoapClient>,
    path: String,
    json_pointer: Option<String>,
    schema: SchemaRef,
    /// WHERE pushdown destekleyen kolon adları.
    query_params: Vec<String>,
}

impl CoapTableProvider {
    pub fn new(client: Arc<CoapClient>, def: &TableDef) -> Self {
        let fields: Vec<Field> = def
            .columns
            .iter()
            .map(|c| Field::new(&c.name, col_arrow_type(&c.col_type), true))
            .collect();
        Self {
            client,
            path: def.path.clone(),
            json_pointer: def.json_pointer.clone(),
            schema: Arc::new(Schema::new(fields)),
            query_params: def.query_params.clone(),
        }
    }

    /// Eq + IN filtreleri → `param=val` çiftleri.
    fn query_string(&self, filters: &[Expr]) -> String {
        let mut pairs: Vec<String> = vec![];
        for f in filters {
            if let Some((col, val)) = match_eq(f) {
                if self.query_params.iter().any(|p| p == &col) {
                    pairs.push(format!("{}={}", col, url_encode(&scalar_to_str(&val))));
                    continue;
                }
            }
            if let Some((col, vals)) = match_in_list(f) {
                if self.query_params.iter().any(|p| p == &col) {
                    for v in &vals {
                        pairs.push(format!("{}={}", col, url_encode(&scalar_to_str(v))));
                    }
                }
            }
        }
        pairs.join("&")
    }
}

#[async_trait]
impl TableProvider for CoapTableProvider {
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
        Ok(filters
            .iter()
            .map(|f| {
                if let Some((col, _)) = match_eq(f) {
                    if self.query_params.iter().any(|p| p == &col) {
                        return TableProviderFilterPushDown::Exact;
                    }
                }
                if let Some((col, _)) = match_in_list(f) {
                    if self.query_params.iter().any(|p| p == &col) {
                        return TableProviderFilterPushDown::Exact;
                    }
                }
                TableProviderFilterPushDown::Unsupported
            })
            .collect())
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let qs = self.query_string(filters);
        let query = if qs.is_empty() {
            None
        } else {
            Some(qs.as_str())
        };

        debug!(path = %self.path, query = ?query, "CoAP table scan");

        let raw = self
            .client
            .get(&self.path, query)
            .await
            .map_err(|e| DataFusionError::External(e.into()))?;

        let rows = match &self.json_pointer {
            Some(ptr) => {
                let target = raw.pointer(ptr).ok_or_else(|| {
                    DataFusionError::Plan(format!(
                        "coap tablo '{}': json_pointer '{ptr}' response'ta yok",
                        self.path
                    ))
                })?;
                rows_from_value(target).map_err(|e| DataFusionError::External(e.into()))?
            }
            None => rows_from_value(&raw).map_err(|e| DataFusionError::External(e.into()))?,
        };

        let batch = rustrino_core::flatten::rows_to_record_batch(rows)
            .map_err(|e| DataFusionError::External(e.into()))?;
        let aligned = align_batch_to_schema(&batch, self.schema.clone(), false)
            .map_err(|e| DataFusionError::External(e.into()))?;
        let mem = MemTable::try_new(aligned.schema(), vec![vec![aligned]])?;
        mem.scan(state, projection, filters, limit).await
    }
}

// ─── Filter helpers ───────────────────────────────────────────────────────────

fn match_eq(expr: &Expr) -> Option<(String, ScalarValue)> {
    let Expr::BinaryExpr(be) = expr else {
        return None;
    };
    if be.op != Operator::Eq {
        return None;
    }
    match (be.left.as_ref(), be.right.as_ref()) {
        (Expr::Column(c), Expr::Literal(v, _)) => Some((c.name.clone(), v.clone())),
        (Expr::Literal(v, _), Expr::Column(c)) => Some((c.name.clone(), v.clone())),
        _ => None,
    }
}

/// `col IN (v1, v2)` や DataFusion'ın `OR(Eq, Eq)` rewrite'ı.
fn match_in_list(expr: &Expr) -> Option<(String, Vec<ScalarValue>)> {
    if let Expr::InList(il) = expr {
        if !il.negated {
            if let Expr::Column(c) = il.expr.as_ref() {
                let vals: Option<Vec<ScalarValue>> = il
                    .list
                    .iter()
                    .map(|e| {
                        if let Expr::Literal(v, _) = e {
                            Some(v.clone())
                        } else {
                            None
                        }
                    })
                    .collect();
                if let Some(vals) = vals {
                    return Some((c.name.clone(), vals));
                }
            }
        }
        return None;
    }
    // OR(Eq, Eq) — DataFusion small-InList rewrite
    if let Expr::BinaryExpr(be) = expr {
        if be.op == Operator::Or {
            let mut col: Option<String> = None;
            let mut vals: Vec<ScalarValue> = vec![];
            if collect_or_eqs(expr, &mut col, &mut vals) && vals.len() >= 2 {
                return col.map(|c| (c, vals));
            }
        }
    }
    None
}

fn collect_or_eqs(expr: &Expr, col: &mut Option<String>, vals: &mut Vec<ScalarValue>) -> bool {
    match expr {
        Expr::BinaryExpr(be) if be.op == Operator::Or => {
            collect_or_eqs(&be.left, col, vals) && collect_or_eqs(&be.right, col, vals)
        }
        _ => {
            if let Some((c, v)) = match_eq(expr) {
                match col {
                    None => {
                        *col = Some(c);
                        vals.push(v);
                        true
                    }
                    Some(existing) if *existing == c => {
                        vals.push(v);
                        true
                    }
                    _ => false,
                }
            } else {
                false
            }
        }
    }
}

fn scalar_to_str(v: &ScalarValue) -> String {
    match v {
        ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) => s.clone(),
        ScalarValue::Int64(Some(n)) => n.to_string(),
        ScalarValue::Int32(Some(n)) => n.to_string(),
        ScalarValue::Float64(Some(n)) => n.to_string(),
        ScalarValue::Float32(Some(n)) => n.to_string(),
        ScalarValue::Boolean(Some(b)) => b.to_string(),
        other => other.to_string(),
    }
}

/// Minimal URL percent-encode (path separators ve & ? = boşluk).
fn url_encode(s: &str) -> String {
    s.chars()
        .flat_map(|c| match c {
            'A'..='Z' | 'a'..='z' | '0'..='9' | '-' | '_' | '.' | '~' => {
                vec![c]
            }
            ' ' => vec!['+'],
            other => {
                let mut buf = [0u8; 4];
                let encoded = other.encode_utf8(&mut buf);
                encoded
                    .bytes()
                    .flat_map(|b| {
                        let hi = b >> 4;
                        let lo = b & 0xF;
                        let to_hex = |n: u8| {
                            if n < 10 {
                                (b'0' + n) as char
                            } else {
                                (b'A' + n - 10) as char
                            }
                        };
                        vec!['%', to_hex(hi), to_hex(lo)]
                    })
                    .collect()
            }
        })
        .collect()
}

// ─── Tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    fn make_client() -> Arc<CoapClient> {
        Arc::new(CoapClient::new("coap://localhost:5683", 5000))
    }

    fn flat_def() -> TableDef {
        TableDef {
            name: "sensors".to_string(),
            path: "/sensors".to_string(),
            columns: vec![
                ColumnDef {
                    name: "room".to_string(),
                    col_type: "string".to_string(),
                },
                ColumnDef {
                    name: "temp".to_string(),
                    col_type: "float".to_string(),
                },
            ],
            query_params: vec!["room".to_string()],
            json_pointer: None,
        }
    }

    fn col_eq_str(col: &str, val: &str) -> Expr {
        Expr::BinaryExpr(datafusion::logical_expr::BinaryExpr {
            left: Box::new(Expr::Column(datafusion::common::Column::from_name(col))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::Utf8(Some(val.to_string())),
                None,
            )),
        })
    }

    #[test]
    fn query_string_from_eq_filter() {
        let p = CoapTableProvider::new(make_client(), &flat_def());
        let qs = p.query_string(&[col_eq_str("room", "kitchen")]);
        assert_eq!(qs, "room=kitchen");
    }

    #[test]
    fn non_query_param_not_included() {
        let p = CoapTableProvider::new(make_client(), &flat_def());
        let qs = p.query_string(&[col_eq_str("temp", "22.5")]);
        assert!(qs.is_empty());
    }

    #[test]
    fn pushdown_classification_eq() {
        let p = CoapTableProvider::new(make_client(), &flat_def());
        let room = col_eq_str("room", "k");
        let temp = col_eq_str("temp", "22");
        let refs = vec![&room, &temp];
        let pd = p.supports_filters_pushdown(&refs).unwrap();
        assert_eq!(pd[0], TableProviderFilterPushDown::Exact);
        assert_eq!(pd[1], TableProviderFilterPushDown::Unsupported);
    }

    #[test]
    fn url_encode_special_chars() {
        assert_eq!(url_encode("hello world"), "hello+world");
        assert_eq!(url_encode("a=b&c"), "a%3Db%26c");
        assert_eq!(url_encode("plain"), "plain");
    }

    #[test]
    fn query_string_encodes_spaces() {
        let mut def = flat_def();
        def.query_params = vec!["room".to_string()];
        let p = CoapTableProvider::new(make_client(), &def);
        let qs = p.query_string(&[col_eq_str("room", "living room")]);
        assert_eq!(qs, "room=living+room");
    }
}
