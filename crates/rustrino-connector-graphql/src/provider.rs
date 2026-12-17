//! V06 Faz 1 stretch: config-tanımlı GraphQL tabloları + pushdown
//! `TableProvider`.
//!
//! Pushdown'lar:
//! - **Argument pushdown (Exact):** `WHERE col = literal` veya `col IN (...)` →
//!   `field(col: literal)` / `field(col: [v1, v2])`. Yalnızca `arguments` listesi.
//! - **Projection pushdown:** `SELECT a, b` → GraphQL selection `{ a b }`.
//! - **Range arg pushdown (Inexact):** `col > x` → `range_args` config'teki arg adı.
//!   Downstream FilterExec de çalışır (Inexact).
//! - **Nested field desteği:** `ColumnDef.path = "address.city"` → selection'da
//!   `address { city }`, response'ta `row["address"]["city"]` → `row["address_city"]`.
//! - **Relay cursor pagination:** `pagination` config → `edges { node { … } }
//!   pageInfo { hasNextPage endCursor }` + otomatik cursor takibi (max_pages tavanı).

use std::any::Any;
use std::collections::HashMap;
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
use serde_json::Value;
use tracing::{debug, warn};

use rustrino_core::align_batch_to_schema;

use crate::client::GraphQlClient;

// ─── Config types ─────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Deserialize)]
pub struct ColumnDef {
    pub name: String,
    /// `string` | `int` | `float` | `bool` (default `string`).
    #[serde(default = "default_col_type", rename = "type")]
    pub col_type: String,
    /// `true` → filtre-only sözde kolon: Arrow şemasında var (WHERE + pushdown),
    /// GraphQL selection'a girmez → çıktıda null.
    #[serde(default)]
    pub filter_only: bool,
    /// Nokta-ayrılmış JSON extraction path. Ör. `"address.city"` →
    /// `row["address"]["city"]` → kolon `name`.  None → `name`'i JSON anahtarı
    /// olarak kullan (mevcut davranış).
    #[serde(default)]
    pub path: Option<String>,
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

/// Relay cursor pagination config.
#[derive(Debug, Clone, Deserialize)]
pub struct PaginationConfig {
    /// GraphQL arg adı (cursor). Default `"after"`.
    #[serde(default = "default_cursor_arg")]
    pub cursor_arg: String,
    /// GraphQL arg adı (page size). Opsiyonel.
    #[serde(default)]
    pub page_size_arg: Option<String>,
    /// Page size değeri. Default 100.
    #[serde(default = "default_page_size")]
    pub page_size: u32,
    /// Maksimum sayfa tavanı (warn, hata değil). Default 50.
    #[serde(default = "default_max_pages")]
    pub max_pages: u32,
}

fn default_cursor_arg() -> String {
    "after".to_string()
}
fn default_page_size() -> u32 {
    100
}
fn default_max_pages() -> u32 {
    50
}

/// Range operatör → GraphQL argument adı mapping (bir kolon için).
/// Ör. `{ "gte": "created_from", "lte": "created_to" }`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct RangeArgMapping {
    #[serde(default)]
    pub gt: Option<String>,
    #[serde(default)]
    pub gte: Option<String>,
    #[serde(default)]
    pub lt: Option<String>,
    #[serde(default)]
    pub lte: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TableDef {
    /// SQL tablo adı.
    pub name: String,
    /// GraphQL root Query field adı (default: `name`).
    #[serde(default)]
    pub field: Option<String>,
    /// Response içindeki satır kökü (RFC 6901). Default `/data/<field>`.
    /// Relay pagination etkinken kullanılmaz.
    #[serde(default)]
    pub json_pointer: Option<String>,
    /// Tablo kolonları.
    pub columns: Vec<ColumnDef>,
    /// GraphQL field argument'ına map'lenen kolon adları (Eq/IN → Exact pushdown).
    #[serde(default)]
    pub arguments: Vec<String>,
    /// Relay cursor pagination. None = tek istek (default).
    #[serde(default)]
    pub pagination: Option<PaginationConfig>,
    /// Range operatör → GraphQL arg adı. Ör.
    /// `{ "age": { "gte": "min_age", "lte": "max_age" } }` →
    /// `WHERE age >= 18` → `field(min_age: 18)` (Inexact).
    #[serde(default)]
    pub range_args: HashMap<String, RangeArgMapping>,
}

// ─── Provider ─────────────────────────────────────────────────────────────────

#[derive(Debug)]
pub struct GraphQlTableProvider {
    client: Arc<GraphQlClient>,
    field: String,
    /// `/data/<field>` — yalnızca non-Relay için kullanılır.
    json_pointer: String,
    schema: SchemaRef,
    /// Arrow schema kolon sırası (tüm kolonlar, filter_only dahil).
    column_names: Vec<String>,
    /// Yalnızca GraphQL selection'a girebilen kolon adları (filter_only hariç).
    field_columns: Vec<String>,
    /// Tüm `ColumnDef`'ler — nested path extraction + selection building için.
    columns: Vec<ColumnDef>,
    arguments: Vec<String>,
    pagination: Option<PaginationConfig>,
    range_args: HashMap<String, RangeArgMapping>,
}

impl GraphQlTableProvider {
    pub fn new(client: Arc<GraphQlClient>, def: &TableDef) -> Self {
        let field = def.field.clone().unwrap_or_else(|| def.name.clone());
        let json_pointer = def
            .json_pointer
            .clone()
            .unwrap_or_else(|| format!("/data/{field}"));
        let fields: Vec<Field> = def
            .columns
            .iter()
            .map(|c| Field::new(&c.name, col_arrow_type(&c.col_type), true))
            .collect();
        let column_names = def.columns.iter().map(|c| c.name.clone()).collect();
        let field_columns = def
            .columns
            .iter()
            .filter(|c| !c.filter_only)
            .map(|c| c.name.clone())
            .collect();
        Self {
            client,
            field,
            json_pointer,
            schema: Arc::new(Schema::new(fields)),
            column_names,
            field_columns,
            columns: def.columns.clone(),
            arguments: def.arguments.clone(),
            pagination: def.pagination.clone(),
            range_args: def.range_args.clone(),
        }
    }

    /// projection → GraphQL-selectable kolon adları (filter_only elendi).
    fn selection(&self, projection: Option<&Vec<usize>>) -> Vec<String> {
        let sel: Vec<String> = match projection {
            Some(idx) if !idx.is_empty() => idx
                .iter()
                .filter_map(|&i| self.column_names.get(i).cloned())
                .filter(|n| self.field_columns.iter().any(|f| f == n))
                .collect(),
            _ => self.field_columns.clone(),
        };
        if sel.is_empty() {
            self.field_columns.clone()
        } else {
            sel
        }
    }

    /// Eq + IN filtreleri → `(argname, gql_literal)` (Exact pushdown).
    fn eq_arg_pairs(&self, filters: &[Expr]) -> Vec<(String, String)> {
        let mut pairs = vec![];
        for f in filters {
            if let Some((col, val)) = match_eq(f) {
                if self.arguments.iter().any(|a| a == &col) {
                    pairs.push((col, scalar_to_gql_literal(&val)));
                    continue;
                }
            }
            if let Some((col, vals)) = match_in_list(f) {
                if self.arguments.iter().any(|a| a == &col) {
                    let list = vals
                        .iter()
                        .map(scalar_to_gql_literal)
                        .collect::<Vec<_>>()
                        .join(", ");
                    pairs.push((col, format!("[{list}]")));
                }
            }
        }
        pairs
    }

    /// Range filtreleri → `(argname, gql_literal)` (Inexact — range_args config).
    fn range_arg_pairs(&self, filters: &[Expr]) -> Vec<(String, String)> {
        if self.range_args.is_empty() {
            return vec![];
        }
        filters
            .iter()
            .filter_map(|f| {
                let (col, op, val) = match_comparison(f)?;
                let mapping = self.range_args.get(&col)?;
                let arg_name = match op {
                    Operator::Gt => mapping.gt.as_deref(),
                    Operator::GtEq => mapping.gte.as_deref(),
                    Operator::Lt => mapping.lt.as_deref(),
                    Operator::LtEq => mapping.lte.as_deref(),
                    _ => None,
                }?;
                Some((arg_name.to_string(), scalar_to_gql_literal(&val)))
            })
            .collect()
    }

    fn build_query(
        &self,
        selection: &[String],
        args: &[(String, String)],
        cursor: Option<&str>,
    ) -> String {
        let sel_body = build_selection_set(selection, &self.columns);
        let mut all_args: Vec<(String, String)> = args.to_vec();

        if let Some(cfg) = &self.pagination {
            // Relay: cursor + optional page_size argümanları ekle, selection'ı sar.
            if let Some(c) = cursor {
                all_args.push((cfg.cursor_arg.clone(), format!("\"{c}\"")));
            }
            if let Some(size_arg) = &cfg.page_size_arg {
                all_args.push((size_arg.clone(), cfg.page_size.to_string()));
            }
            let relay_sel =
                format!("edges {{ node {{ {sel_body} }} }} pageInfo {{ hasNextPage endCursor }}");
            return format!(
                "query {{ {}{} {{ {relay_sel} }} }}",
                self.field,
                args_str(&all_args)
            );
        }

        format!(
            "query {{ {}{} {{ {sel_body} }} }}",
            self.field,
            args_str(&all_args)
        )
    }

    async fn http_execute(&self, query: &str) -> DfResult<Value> {
        self.client
            .execute(query, None)
            .await
            .map_err(|e| DataFusionError::External(e.into()))
    }
}

#[async_trait]
impl TableProvider for GraphQlTableProvider {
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
                // Eq veya IN, argument kolonunda → Exact
                if let Some((col, _)) = match_eq(f) {
                    if self.arguments.iter().any(|a| a == &col) {
                        return TableProviderFilterPushDown::Exact;
                    }
                }
                if let Some((col, _)) = match_in_list(f) {
                    if self.arguments.iter().any(|a| a == &col) {
                        return TableProviderFilterPushDown::Exact;
                    }
                }
                // Range, range_args'ta tanımlı → Inexact (server + downstream)
                if let Some((col, op, _)) = match_comparison(f) {
                    if let Some(mapping) = self.range_args.get(&col) {
                        let has_mapping = match op {
                            Operator::Gt => mapping.gt.is_some(),
                            Operator::GtEq => mapping.gte.is_some(),
                            Operator::Lt => mapping.lt.is_some(),
                            Operator::LtEq => mapping.lte.is_some(),
                            _ => false,
                        };
                        if has_mapping {
                            return TableProviderFilterPushDown::Inexact;
                        }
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
        let selection = self.selection(projection);
        let mut args = self.eq_arg_pairs(filters);
        args.extend(self.range_arg_pairs(filters));

        let batch = if let Some(cfg) = &self.pagination {
            // ── Relay cursor pagination loop ────────────────────────────────
            let mut all_rows: Vec<Value> = vec![];
            let mut cursor: Option<String> = None;
            let mut pages = 0u32;

            loop {
                let query = self.build_query(&selection, &args, cursor.as_deref());
                debug!(field = %self.field, page = pages, %query, "graphql relay page");
                let mut resp = self.http_execute(&query).await?;

                let has_next = resp
                    .pointer(&format!("/data/{}/pageInfo/hasNextPage", self.field))
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
                let end_cursor = resp
                    .pointer(&format!("/data/{}/pageInfo/endCursor", self.field))
                    .and_then(|v| v.as_str())
                    .map(str::to_string);

                let field_val = resp
                    .pointer_mut(&format!("/data/{}", self.field))
                    .ok_or_else(|| {
                        DataFusionError::Plan(format!(
                            "graphql relay: /data/{} response'ta bulunamadı",
                            self.field
                        ))
                    })?;

                if let Some(edges) = field_val
                    .pointer_mut("/edges")
                    .and_then(|v| v.as_array_mut())
                {
                    for edge in edges.iter_mut() {
                        if let Some(node) = edge.as_object_mut().and_then(|m| m.remove("node")) {
                            all_rows.push(node);
                        }
                    }
                }
                pages += 1;

                if !has_next || end_cursor.is_none() || pages >= cfg.max_pages {
                    if pages >= cfg.max_pages && has_next {
                        warn!(
                            field = %self.field,
                            max = cfg.max_pages,
                            "graphql relay: max_pages aşıldı, truncate"
                        );
                    }
                    break;
                }
                cursor = end_cursor;
            }

            let flattened = flatten_nested_rows(all_rows, &self.columns);
            rustrino_core::flatten::rows_to_record_batch(flattened.iter().collect())
                .map_err(|e| DataFusionError::External(e.into()))?
        } else {
            // ── Tek istek ───────────────────────────────────────────────────
            let query = self.build_query(&selection, &args, None);
            debug!(field = %self.field, %query, "graphql table scan");
            let mut resp = self.http_execute(&query).await?;

            let target = resp.pointer_mut(&self.json_pointer).ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "graphql tablo '{}': json_pointer '{}' response'ta bulunamadı",
                    self.field, self.json_pointer
                ))
            })?;

            let rows: Vec<Value> = match target.take() {
                Value::Array(arr) => arr,
                Value::Object(map) => vec![Value::Object(map)],
                other => vec![other],
            };

            let flattened = flatten_nested_rows(rows, &self.columns);
            rustrino_core::flatten::rows_to_record_batch(flattened.iter().collect())
                .map_err(|e| DataFusionError::External(e.into()))?
        };

        let aligned = align_batch_to_schema(&batch, self.schema.clone(), false)
            .map_err(|e| DataFusionError::External(e.into()))?;
        let mem = MemTable::try_new(aligned.schema(), vec![vec![aligned]])?;
        mem.scan(state, projection, filters, limit).await
    }
}

// ─── Selection building ────────────────────────────────────────────────────────

/// GraphQL selection set string üret. Kolon adları + `ColumnDef.path` bilgisinden
/// nested bloklar oluşturur:
///   `[id, city(path=address.city), country(path=address.country)]`
///   → `"id address { city country }"`
fn build_selection_set(field_cols: &[String], columns: &[ColumnDef]) -> String {
    // Kolon adı → path segmentleri (path=None ise boş, yani adın kendisi top-level).
    let path_map: HashMap<&str, Vec<&str>> = columns
        .iter()
        .map(|c| {
            let segs: Vec<&str> = c
                .path
                .as_deref()
                .map(|p| p.split('.').collect())
                .unwrap_or_default();
            (c.name.as_str(), segs)
        })
        .collect();

    // Görünme sırası korunan top-level grup listesi.
    let mut order: Vec<&str> = vec![];
    let mut groups: HashMap<&str, Vec<&str>> = HashMap::new();

    for name in field_cols {
        let segs = path_map
            .get(name.as_str())
            .map(|s| s.as_slice())
            .unwrap_or(&[]);
        let top = if segs.is_empty() {
            name.as_str()
        } else {
            segs[0]
        };
        if !groups.contains_key(top) {
            order.push(top);
            groups.insert(top, vec![]);
        }
        if segs.len() >= 2 {
            let v = groups.get_mut(top).unwrap();
            if !v.contains(&segs[1]) {
                v.push(segs[1]);
            }
        }
    }

    order
        .iter()
        .map(|&top| {
            let children = &groups[top];
            if children.is_empty() {
                top.to_string()
            } else {
                format!("{top} {{ {} }}", children.join(" "))
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

fn args_str(args: &[(String, String)]) -> String {
    if args.is_empty() {
        String::new()
    } else {
        let inner = args
            .iter()
            .map(|(k, v)| format!("{k}: {v}"))
            .collect::<Vec<_>>()
            .join(", ");
        format!("({inner})")
    }
}

// ─── Nested value extraction ───────────────────────────────────────────────────

/// `path` alanı olan kolonlar için nested JSON değerlerini top-level'e taşır.
/// Ör. `path="address.city"`, `name="city"` → `row["address"]["city"]` →
/// `row["city"]`. Path olmayan kolonlar dokunulmaz.
fn flatten_nested_rows(rows: Vec<Value>, columns: &[ColumnDef]) -> Vec<Value> {
    let nested: Vec<&ColumnDef> = columns.iter().filter(|c| c.path.is_some()).collect();
    if nested.is_empty() {
        return rows;
    }
    rows.into_iter()
        .map(|mut row| {
            if !row.is_object() {
                return row;
            }
            let mut inserts = Vec::new();
            for col in &nested {
                if let Some(path) = &col.path {
                    if let Some(val) = extract_path_mut(&mut row, path) {
                        inserts.push((col.name.clone(), val));
                    }
                }
            }
            if let Value::Object(map) = &mut row {
                for (k, v) in inserts {
                    map.insert(k, v);
                }
            }
            row
        })
        .collect()
}

fn extract_path_mut(v: &mut Value, path: &str) -> Option<Value> {
    let mut cur = v;
    for seg in path.split('.') {
        cur = cur.get_mut(seg)?;
    }
    Some(cur.take())
}

// ─── Filter matching ───────────────────────────────────────────────────────────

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

/// `col IN (v1, v2, …)` — yalnızca literal listeler, negated değil.
/// DataFusion küçük IN listelerini `OR(Eq, Eq)` zincirine dönüştürebilir;
/// her iki form da desteklenir.
fn match_in_list(expr: &Expr) -> Option<(String, Vec<ScalarValue>)> {
    // Case 1: doğrudan InList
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

    // Case 2: OR(Eq, Eq) — DataFusion small-InList rewrite
    if let Expr::BinaryExpr(be) = expr {
        if be.op == Operator::Or {
            let mut vals: Vec<ScalarValue> = vec![];
            let mut col: Option<String> = None;
            if collect_or_eq_vals(expr, &mut col, &mut vals) && vals.len() >= 2 {
                return col.map(|c| (c, vals));
            }
        }
    }
    None
}

/// Yardımcı: `OR(Eq(col, v), OR(Eq(col, v2), ...))` → tüm değerleri topla.
/// Farklı kolon veya literal-olmayan ifade görüldüğünde `false` döner.
fn collect_or_eq_vals(expr: &Expr, col: &mut Option<String>, vals: &mut Vec<ScalarValue>) -> bool {
    match expr {
        Expr::BinaryExpr(be) if be.op == Operator::Or => {
            collect_or_eq_vals(&be.left, col, vals) && collect_or_eq_vals(&be.right, col, vals)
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

/// `col > literal` / `literal < col` tarzı karşılaştırmalar (Gt/GtEq/Lt/LtEq).
/// Literal-on-left → operatör ters çevrilir (`5 < col` → `col > 5`).
fn match_comparison(expr: &Expr) -> Option<(String, Operator, ScalarValue)> {
    let Expr::BinaryExpr(be) = expr else {
        return None;
    };
    match be.op {
        Operator::Gt | Operator::GtEq | Operator::Lt | Operator::LtEq => {}
        _ => return None,
    }
    match (be.left.as_ref(), be.right.as_ref()) {
        (Expr::Column(c), Expr::Literal(v, _)) => Some((c.name.clone(), be.op, v.clone())),
        (Expr::Literal(v, _), Expr::Column(c)) => {
            let flipped = match be.op {
                Operator::Gt => Operator::Lt,
                Operator::Lt => Operator::Gt,
                Operator::GtEq => Operator::LtEq,
                Operator::LtEq => Operator::GtEq,
                _ => be.op,
            };
            Some((c.name.clone(), flipped, v.clone()))
        }
        _ => None,
    }
}

fn scalar_to_gql_literal(v: &ScalarValue) -> String {
    match v {
        ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) => {
            serde_json::to_string(s).unwrap_or_else(|_| format!("{s:?}"))
        }
        ScalarValue::Int64(Some(n)) => n.to_string(),
        ScalarValue::Int32(Some(n)) => n.to_string(),
        ScalarValue::Int16(Some(n)) => n.to_string(),
        ScalarValue::Int8(Some(n)) => n.to_string(),
        ScalarValue::UInt64(Some(n)) => n.to_string(),
        ScalarValue::UInt32(Some(n)) => n.to_string(),
        ScalarValue::Float64(Some(n)) => n.to_string(),
        ScalarValue::Float32(Some(n)) => n.to_string(),
        ScalarValue::Boolean(Some(b)) => b.to_string(),
        ScalarValue::Null => "null".to_string(),
        other => serde_json::to_string(&other.to_string()).unwrap_or_else(|_| "null".to_string()),
    }
}

// ─── Tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    fn make_client() -> Arc<GraphQlClient> {
        Arc::new(
            GraphQlClient::new(
                "http://localhost/graphql",
                std::time::Duration::from_secs(1),
                std::time::Duration::from_secs(1),
                None,
                vec![],
            )
            .unwrap(),
        )
    }

    fn flat_def() -> TableDef {
        TableDef {
            name: "users".to_string(),
            field: None,
            json_pointer: None,
            columns: vec![
                ColumnDef {
                    name: "id".to_string(),
                    col_type: "int".to_string(),
                    filter_only: false,
                    path: None,
                },
                ColumnDef {
                    name: "name".to_string(),
                    col_type: "string".to_string(),
                    filter_only: false,
                    path: None,
                },
                ColumnDef {
                    name: "role".to_string(),
                    col_type: "string".to_string(),
                    filter_only: false,
                    path: None,
                },
            ],
            arguments: vec!["role".to_string()],
            pagination: None,
            range_args: HashMap::new(),
        }
    }

    fn provider() -> GraphQlTableProvider {
        GraphQlTableProvider::new(make_client(), &flat_def())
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

    fn col_in_ints(col: &str, vals: &[i64]) -> Expr {
        Expr::InList(datafusion::logical_expr::expr::InList {
            expr: Box::new(Expr::Column(datafusion::common::Column::from_name(col))),
            list: vals
                .iter()
                .map(|&n| Expr::Literal(ScalarValue::Int64(Some(n)), None))
                .collect(),
            negated: false,
        })
    }

    fn col_gt_int(col: &str, val: i64) -> Expr {
        Expr::BinaryExpr(datafusion::logical_expr::BinaryExpr {
            left: Box::new(Expr::Column(datafusion::common::Column::from_name(col))),
            op: Operator::Gt,
            right: Box::new(Expr::Literal(ScalarValue::Int64(Some(val)), None)),
        })
    }

    // ── Mevcut davranış (geriye dönük uyum) ─────────────────────────────────

    #[test]
    fn defaults_field_and_pointer() {
        let p = provider();
        assert_eq!(p.field, "users");
        assert_eq!(p.json_pointer, "/data/users");
        assert_eq!(p.schema.fields().len(), 3);
    }

    #[test]
    fn build_query_no_args_all_columns() {
        let p = provider();
        let q = p.build_query(&p.selection(None), &[], None);
        assert_eq!(q, "query { users { id name role } }");
    }

    #[test]
    fn build_query_with_arg_and_projection() {
        let p = provider();
        let sel = p.selection(Some(&vec![0, 1]));
        let args = p.eq_arg_pairs(&[col_eq_str("role", "admin")]);
        let q = p.build_query(&sel, &args, None);
        assert_eq!(q, "query { users(role: \"admin\") { id name } }");
    }

    #[test]
    fn non_argument_filter_not_pushed() {
        let p = provider();
        let args = p.eq_arg_pairs(&[col_eq_str("name", "alice")]);
        assert!(args.is_empty());
    }

    #[test]
    fn pushdown_classification_eq() {
        let p = provider();
        let role = col_eq_str("role", "admin");
        let name = col_eq_str("name", "alice");
        let refs: Vec<&Expr> = vec![&role, &name];
        let pd = p.supports_filters_pushdown(&refs).unwrap();
        assert_eq!(pd[0], TableProviderFilterPushDown::Exact);
        assert_eq!(pd[1], TableProviderFilterPushDown::Unsupported);
    }

    #[test]
    fn scalar_literal_encoding() {
        assert_eq!(
            scalar_to_gql_literal(&ScalarValue::Utf8(Some("a\"b".into()))),
            "\"a\\\"b\""
        );
        assert_eq!(scalar_to_gql_literal(&ScalarValue::Int64(Some(42))), "42");
        assert_eq!(
            scalar_to_gql_literal(&ScalarValue::Boolean(Some(true))),
            "true"
        );
    }

    #[test]
    fn filter_only_column_excluded_from_selection() {
        let def = TableDef {
            name: "users".to_string(),
            field: None,
            json_pointer: None,
            columns: vec![
                ColumnDef {
                    name: "id".to_string(),
                    col_type: "int".to_string(),
                    filter_only: false,
                    path: None,
                },
                ColumnDef {
                    name: "name".to_string(),
                    col_type: "string".to_string(),
                    filter_only: false,
                    path: None,
                },
                ColumnDef {
                    name: "role".to_string(),
                    col_type: "string".to_string(),
                    filter_only: true,
                    path: None,
                },
            ],
            arguments: vec!["role".to_string()],
            pagination: None,
            range_args: HashMap::new(),
        };
        let p = GraphQlTableProvider::new(make_client(), &def);
        assert_eq!(p.schema.fields().len(), 3);
        let q = p.build_query(&p.selection(None), &[], None);
        assert_eq!(q, "query { users { id name } }");
        let args = p.eq_arg_pairs(&[col_eq_str("role", "admin")]);
        assert_eq!(args, vec![("role".to_string(), "\"admin\"".to_string())]);
    }

    // ── IN operator ─────────────────────────────────────────────────────────

    #[test]
    fn in_list_pushed_as_gql_list() {
        let p = GraphQlTableProvider::new(
            make_client(),
            &TableDef {
                name: "posts".to_string(),
                field: None,
                json_pointer: None,
                columns: vec![
                    ColumnDef {
                        name: "id".to_string(),
                        col_type: "int".to_string(),
                        filter_only: false,
                        path: None,
                    },
                    ColumnDef {
                        name: "title".to_string(),
                        col_type: "string".to_string(),
                        filter_only: false,
                        path: None,
                    },
                ],
                arguments: vec!["id".to_string()],
                pagination: None,
                range_args: HashMap::new(),
            },
        );
        let filter = col_in_ints("id", &[1, 2, 3]);
        let args = p.eq_arg_pairs(std::slice::from_ref(&filter));
        assert_eq!(args.len(), 1);
        assert_eq!(args[0].0, "id");
        assert_eq!(args[0].1, "[1, 2, 3]");

        let refs = vec![&filter];
        let pd = p.supports_filters_pushdown(&refs).unwrap();
        assert_eq!(pd[0], TableProviderFilterPushDown::Exact);

        let q = p.build_query(&p.selection(None), &args, None);
        assert_eq!(q, "query { posts(id: [1, 2, 3]) { id title } }");
    }

    #[test]
    fn in_list_not_pushed_when_not_argument() {
        let p = provider(); // arguments = ["role"]
        let filter = col_in_ints("id", &[1, 2]);
        let args = p.eq_arg_pairs(std::slice::from_ref(&filter));
        assert!(args.is_empty());
        let refs = vec![&filter];
        let pd = p.supports_filters_pushdown(&refs).unwrap();
        assert_eq!(pd[0], TableProviderFilterPushDown::Unsupported);
    }

    // ── Range operator ──────────────────────────────────────────────────────

    #[test]
    fn range_arg_pushed_as_inexact() {
        let mut range_args = HashMap::new();
        range_args.insert(
            "age".to_string(),
            RangeArgMapping {
                gte: Some("min_age".to_string()),
                lte: Some("max_age".to_string()),
                gt: None,
                lt: None,
            },
        );
        let def = TableDef {
            name: "users".to_string(),
            field: None,
            json_pointer: None,
            columns: vec![ColumnDef {
                name: "age".to_string(),
                col_type: "int".to_string(),
                filter_only: false,
                path: None,
            }],
            arguments: vec![],
            pagination: None,
            range_args,
        };
        let p = GraphQlTableProvider::new(make_client(), &def);
        let filter = col_gt_int("age", 18);
        // Gt → mapped to gt.is_some()? No — it's mapped to Operator::Gt → mapping.gt → None.
        // Use GtEq for "gte" mapping.
        let filter_gte = Expr::BinaryExpr(datafusion::logical_expr::BinaryExpr {
            left: Box::new(Expr::Column(datafusion::common::Column::from_name("age"))),
            op: Operator::GtEq,
            right: Box::new(Expr::Literal(ScalarValue::Int64(Some(18)), None)),
        });
        let refs = vec![&filter_gte];
        let pd = p.supports_filters_pushdown(&refs).unwrap();
        assert_eq!(pd[0], TableProviderFilterPushDown::Inexact);

        let pairs = p.range_arg_pairs(&[filter_gte]);
        assert_eq!(pairs.len(), 1);
        assert_eq!(pairs[0], ("min_age".to_string(), "18".to_string()));

        // Gt → mapping.gt is None → Unsupported
        let refs2 = vec![&filter];
        let pd2 = p.supports_filters_pushdown(&refs2).unwrap();
        assert_eq!(pd2[0], TableProviderFilterPushDown::Unsupported);
    }

    // ── Nested field selection set ──────────────────────────────────────────

    #[test]
    fn build_selection_set_flat() {
        let cols = ["id", "name"].map(|n| n.to_string()).to_vec();
        let defs = vec![
            ColumnDef {
                name: "id".to_string(),
                col_type: "int".to_string(),
                filter_only: false,
                path: None,
            },
            ColumnDef {
                name: "name".to_string(),
                col_type: "string".to_string(),
                filter_only: false,
                path: None,
            },
        ];
        assert_eq!(build_selection_set(&cols, &defs), "id name");
    }

    #[test]
    fn build_selection_set_nested_groups_siblings() {
        // city + country dönüyor → address { city country }
        let cols = ["id", "city", "country"].map(|n| n.to_string()).to_vec();
        let defs = vec![
            ColumnDef {
                name: "id".to_string(),
                col_type: "int".to_string(),
                filter_only: false,
                path: None,
            },
            ColumnDef {
                name: "city".to_string(),
                col_type: "string".to_string(),
                filter_only: false,
                path: Some("address.city".to_string()),
            },
            ColumnDef {
                name: "country".to_string(),
                col_type: "string".to_string(),
                filter_only: false,
                path: Some("address.country".to_string()),
            },
        ];
        assert_eq!(
            build_selection_set(&cols, &defs),
            "id address { city country }"
        );
    }

    #[test]
    fn build_query_nested_selection() {
        let def = TableDef {
            name: "users".to_string(),
            field: None,
            json_pointer: None,
            columns: vec![
                ColumnDef {
                    name: "id".to_string(),
                    col_type: "int".to_string(),
                    filter_only: false,
                    path: None,
                },
                ColumnDef {
                    name: "city".to_string(),
                    col_type: "string".to_string(),
                    filter_only: false,
                    path: Some("address.city".to_string()),
                },
            ],
            arguments: vec![],
            pagination: None,
            range_args: HashMap::new(),
        };
        let p = GraphQlTableProvider::new(make_client(), &def);
        let q = p.build_query(&p.selection(None), &[], None);
        assert_eq!(q, "query { users { id address { city } } }");
    }

    // ── Nested row flattening ───────────────────────────────────────────────

    #[test]
    fn flatten_nested_rows_extracts_path() {
        let rows = vec![serde_json::json!({
            "id": 1,
            "address": { "city": "Paris", "country": "France" }
        })];
        let columns = vec![
            ColumnDef {
                name: "id".to_string(),
                col_type: "int".to_string(),
                filter_only: false,
                path: None,
            },
            ColumnDef {
                name: "city".to_string(),
                col_type: "string".to_string(),
                filter_only: false,
                path: Some("address.city".to_string()),
            },
            ColumnDef {
                name: "country".to_string(),
                col_type: "string".to_string(),
                filter_only: false,
                path: Some("address.country".to_string()),
            },
        ];
        let result = flatten_nested_rows(rows, &columns);
        assert_eq!(result.len(), 1);
        assert_eq!(
            result[0]["city"],
            serde_json::Value::String("Paris".to_string())
        );
        assert_eq!(
            result[0]["country"],
            serde_json::Value::String("France".to_string())
        );
        assert_eq!(result[0]["id"], serde_json::Value::Number(1.into()));
    }

    #[test]
    fn flatten_nested_rows_noop_when_no_paths() {
        let rows = vec![serde_json::json!({"id": 1, "name": "alice"})];
        let columns = vec![ColumnDef {
            name: "id".to_string(),
            col_type: "int".to_string(),
            filter_only: false,
            path: None,
        }];
        let result = flatten_nested_rows(rows.clone(), &columns);
        assert_eq!(result, rows);
    }

    // ── Relay pagination query building ────────────────────────────────────

    #[test]
    fn build_query_relay_wraps_selection() {
        let def = TableDef {
            name: "posts".to_string(),
            field: None,
            json_pointer: None,
            columns: vec![
                ColumnDef {
                    name: "id".to_string(),
                    col_type: "int".to_string(),
                    filter_only: false,
                    path: None,
                },
                ColumnDef {
                    name: "title".to_string(),
                    col_type: "string".to_string(),
                    filter_only: false,
                    path: None,
                },
            ],
            arguments: vec![],
            pagination: Some(PaginationConfig {
                cursor_arg: "after".to_string(),
                page_size_arg: Some("first".to_string()),
                page_size: 10,
                max_pages: 50,
            }),
            range_args: HashMap::new(),
        };
        let p = GraphQlTableProvider::new(make_client(), &def);
        // İlk sayfa (cursor yok)
        let q = p.build_query(&p.selection(None), &[], None);
        assert_eq!(
            q,
            "query { posts(first: 10) { edges { node { id title } } pageInfo { hasNextPage endCursor } } }"
        );
        // Sonraki sayfa (cursor var)
        let q2 = p.build_query(&p.selection(None), &[], Some("abc123"));
        assert!(q2.contains("after: \"abc123\""), "cursor arg bulunmalı");
        assert!(q2.contains("first: 10"), "page_size arg bulunmalı");
    }
}
