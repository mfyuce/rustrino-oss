//! Lazy `TableProvider` — `qw_raw` TVF için async `scan()` yolunda
//! Quickwit search'ü tetikler.
//!
//! Eski `QwRawTvf::call()` `tokio::task::block_in_place` ile data
//! fetch'i sync TVF call yolunda yapıyordu — server'ın HTTP `/query`
//! `tokio::time::timeout` ile collect future'ını drop etse bile aynı
//! task'ta `block_in_place` worker thread'i bloke ediyor; timeout
//! future poll edilemiyordu. Bu provider:
//!
//! - **Schema discovery** (small, cached): TVF call'da doc-mapping
//!   eager fetch (block_in_place). Bu hâlâ planning'i bağlar fakat
//!   yalnızca `read_timeout_ms` ile sınırlı küçük bir HTTP çağrısı.
//! - **Data fetch** (slow, unbounded): `scan()` içinde `await` —
//!   server timeout future drop edince reqwest call iptal olur.
//! - **Schema align**: hits-inferred batch declared (discovery)
//!   schema'ya `rustrino_core::align_batch_to_schema` ile hizalanır
//!   (eksik → null, fazla → drop, tip → safe cast).

use std::any::Any;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{DataFusionError, ScalarValue};
use datafusion::datasource::{MemTable, TableType};
use datafusion::error::Result as DfResult;
use datafusion::logical_expr::{Expr, Operator, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use rustrino_core::align_batch_to_schema;
use serde_json::json;

use crate::client::{QuickwitClient, ScanPath};
use crate::doc_mapping::empty_batch;
use crate::schema::{apply_scan_limit, hits_to_record_batch_for_schema};
use crate::udf::QW_TERMS_NAME;

#[derive(Debug)]
pub struct QwRawProvider {
    client: Arc<QuickwitClient>,
    qwindex: String,
    query: String,
    max_hits: u64,
    start_ts: i64,
    end_ts: i64,
    compat: bool,
    cache: bool,
    schema: SchemaRef,
    /// Optional `columns` hint — `(parent, child, alias)` for each extra
    /// nested key to flatten from hit JSON into top-level columns.
    /// M-rust-01: Trino quickwit-connector `--columns=` paritesi.
    columns: Vec<(String, String, String)>,
    /// Quickwit aggregation DSL JSON (arg 9, 3c-v). Some → inject into search body.
    aggs: Option<String>,
    ts_field: Option<String>,
}

impl QwRawProvider {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        client: Arc<QuickwitClient>,
        qwindex: String,
        query: String,
        max_hits: u64,
        start_ts: i64,
        end_ts: i64,
        compat: bool,
        cache: bool,
        schema: SchemaRef,
        columns: Vec<(String, String, String)>,
        aggs: Option<String>,
        ts_field: Option<String>,
    ) -> Self {
        Self {
            client,
            qwindex,
            query,
            max_hits,
            start_ts,
            end_ts,
            compat,
            cache,
            schema,
            columns,
            aggs,
            ts_field,
        }
    }

    /// TBD-31 #6: SQL column name -> real Quickwit field path, for the
    /// columns whose name is NOT already the real path.
    fn field_paths(&self) -> std::collections::HashMap<String, String> {
        let mut m = std::collections::HashMap::new();
        for (parent, child, alias) in &self.columns {
            let path = if parent.is_empty() {
                child.clone()
            } else {
                format!("{parent}.{child}")
            };
            if &path != alias {
                m.insert(alias.clone(), path);
            }
        }
        if let Some(ts) = &self.ts_field {
            if ts != "timestamp" && !self.columns.iter().any(|(_, _, a)| a == "timestamp") {
                m.insert("timestamp".to_string(), ts.clone());
            }
        }
        m
    }
}

/// TBD-31 #5: every projected, declared `parent.child` column that is not
/// already produced by an explicit hint -> `(parent, child, "parent.child")` flatten entry.
pub(crate) fn dotted_flatten_spec(
    schema: &datafusion::arrow::datatypes::Schema,
    projection: Option<&Vec<usize>>,
    skip: &[(String, String, String)],
) -> Vec<(String, String, String)> {
    let idxs: Vec<usize> = match projection {
        Some(p) => p.clone(),
        None => (0..schema.fields().len()).collect(),
    };
    let mut out = Vec::new();
    for i in idxs {
        let name = schema.field(i).name();
        if skip.iter().any(|(_, _, a)| a == name) {
            continue;
        }
        if let Some((parent, child)) = name.split_once('.') {
            if !parent.is_empty() && !child.is_empty() {
                out.push((parent.to_string(), child.to_string(), name.clone()));
            }
        }
    }
    out
}

/// TBD-31 #6: rename filter columns to real Quickwit paths; refuse (None =
/// "don't push, DataFusion re-applies anyway") a LIKE whose real field is not known
/// to be text — a prefix query on a numeric JSON value silently matches nothing.
pub(crate) fn rewrite_filter_for_quickwit(
    f: &Expr,
    paths: &std::collections::HashMap<String, String>,
    schema: &datafusion::arrow::datatypes::Schema,
) -> Option<Expr> {
    use datafusion::arrow::datatypes::DataType;
    use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
    let is_text = |path: &str| {
        schema
            .field_with_name(path)
            .map(|fl| {
                matches!(
                    fl.data_type(),
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                )
            })
            .unwrap_or(false)
    };
    let mut unsafe_like = false;
    f.apply(|e| {
        if let Expr::Like(l) = e {
            if let Some(c) = peel_column(&l.expr) {
                let path = paths.get(c).map(String::as_str).unwrap_or(c);
                if !is_text(path) {
                    unsafe_like = true;
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .ok()?;
    if unsafe_like {
        return None;
    }
    let out = f
        .clone()
        .transform(|e| {
            if let Expr::Column(c) = &e {
                if let Some(p) = paths.get(&c.name) {
                    return Ok(Transformed::yes(Expr::Column(
                        datafusion::common::Column::new_unqualified(p),
                    )));
                }
            }
            Ok(Transformed::no(e))
        })
        .ok()?
        .data;
    Some(out)
}

/// Walk each hit, lift `<parent>.<child>` values into top-level `<alias>` keys.
/// Mutates the hits in place. Missing keys become `null` (kept absent — Arrow
/// builders will null-fill via `align_batch_to_schema`).
pub(crate) fn flatten_hit_columns(
    hits: &mut [serde_json::Value],
    columns: &[(String, String, String)],
) {
    use serde_json::Value;
    let mut parsed_parents = std::collections::HashMap::new();
    for hit in hits.iter_mut() {
        parsed_parents.clear();
        let Value::Object(map) = hit else { continue };
        for (parent, child, alias) in columns {
            let extracted = if parent.is_empty() {
                // TBD-11: top-level field (dynamic-mode index). Pull directly
                // from hit root.
                map.get(child).cloned()
            } else {
                let mut v = None;
                if let Some(parent_val) = map.get(parent) {
                    match parent_val {
                        Value::Object(inner) => {
                            v = inner.get(child).cloned();
                        }
                        Value::String(s) => {
                            let parsed = parsed_parents
                                .entry(parent.clone())
                                .or_insert_with(|| serde_json::from_str::<Value>(s).ok());
                            if let Some(Value::Object(inner)) = parsed {
                                v = inner.get(child).cloned();
                            }
                        }
                        _ => {}
                    }
                }
                v
            };
            if let Some(v) = extracted {
                // A dotted child that resolved to JSON `null` (as opposed to
                // being absent) must stay unset, not stringify to the
                // literal "null" — otherwise a real SQL NULL becomes an
                // indistinguishable-looking text value downstream.
                if v.is_null() {
                    continue;
                }
                let stringified = match v {
                    Value::String(s) => s,
                    other => other.to_string(),
                };
                map.insert(alias.clone(), Value::String(stringified));
            }
        }
    }
}

#[async_trait]
impl TableProvider for QwRawProvider {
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
            .map(|_| TableProviderFilterPushDown::Inexact)
            .collect())
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        // Pushdown: `WHERE col = '<lit>'` → Tantivy `col:"<lit>"` query
        // fragment, kullanıcı sorgusuna AND ile birleştir. supports_
        // filters_pushdown Inexact döner — DataFusion sonra re-apply
        // eder (correctness garanti). Quickwit'e gönderilen veri
        // azalır → network/IO kazancı.
        // TBD-31 #6: translate filters against REAL Quickwit field paths
        // (hint alias `i` -> `span_attributes.i`, synthetic `timestamp` -> ts field),
        // skipping text-only operators on non-text real fields.
        let pushable: Vec<Expr> = filters
            .iter()
            .filter_map(|f| rewrite_filter_for_quickwit(f, &self.field_paths(), &self.schema))
            .collect();
        let augmented_query = augment_query_with_filters(&self.query, &pushable);
        let mut body = json!({
            "query": augmented_query,
            "max_hits": self.max_hits,
            "start_timestamp": self.start_ts,
            "end_timestamp": self.end_ts,
        });
        if let Some(aggs_str) = &self.aggs {
            // grok #22: never send the search without the aggs it was asked
            // for (`RawArgs::from_exprs` already rejects this at planning).
            let aggs_json = serde_json::from_str::<serde_json::Value>(aggs_str)
                .map_err(|e| DataFusionError::Plan(format!("qw_raw: aggs JSON parse: {e}")))?;
            body["aggs"] = aggs_json;
        }
        // TBD-31 #5: also materialize projected dotted base-schema columns.
        let mut flatten = self.columns.clone();
        flatten.extend(dotted_flatten_spec(&self.schema, projection, &self.columns));
        let columns_hint = serde_json::to_string(&flatten).unwrap_or_default();
        let resp = self
            .client
            .search(
                &self.qwindex,
                &body,
                self.cache,
                self.compat,
                &columns_hint,
                &flatten,
                self.ts_field.as_deref(),
            )
            .await
            .map_err(|e| DataFusionError::External(e.into()))?;
        crate::client::note_truncation(ScanPath::Raw, &self.qwindex, &resp, self.max_hits, limit);

        let batch = if resp.hits.is_empty() {
            empty_batch(self.schema.clone()).map_err(|e| DataFusionError::External(e.into()))?
        } else {
            let inferred = hits_to_record_batch_for_schema(&resp.hits, self.compat, &self.schema)
                .map_err(|e| DataFusionError::External(e.into()))?;
            // strict=false: parse fail null (declared schema canonical).
            align_batch_to_schema(&inferred, self.schema.clone(), false)
                .map_err(|e| DataFusionError::External(e.into()))?
        };
        // N1: `max_hits` stays the user's argument; only the batch is cut.
        let batch = apply_scan_limit(batch, limit);

        let mem = MemTable::try_new(self.schema.clone(), vec![vec![batch]])?;
        mem.scan(state, projection, filters, limit).await
    }
}

pub(crate) fn populate_timestamp_column(hits: &mut [serde_json::Value], ts_field: &str) {
    for hit in hits.iter_mut() {
        if let serde_json::Value::Object(map) = hit {
            if !map.contains_key("timestamp") {
                if let Some(v) = map.get(ts_field) {
                    map.insert("timestamp".to_string(), v.clone());
                }
            }
        }
    }
}

/// `Alias`/`Cast` katmanlarını soyarak alttaki kolon adını bulur.
fn peel_column(e: &Expr) -> Option<&str> {
    match e {
        Expr::Column(c) => Some(c.name.as_str()),
        Expr::Alias(a) => peel_column(&a.expr),
        Expr::Cast(c) => peel_column(&c.expr),
        _ => None,
    }
}

/// `Alias`/`Cast` katmanlarını soyarak alttaki scalar literal'i bulur.
fn peel_scalar(e: &Expr) -> Option<&ScalarValue> {
    match e {
        Expr::Literal(s, _) => Some(s),
        Expr::Alias(a) => peel_scalar(&a.expr),
        Expr::Cast(c) => peel_scalar(&c.expr),
        _ => None,
    }
}

/// `field` + `lit` → tek term (`field:"x"` veya `field:42`). String
/// literal phrase quote'lı + escape; Int/UInt/Bool/Float/Decimal bare. Desteklenmeyen
/// literal tipi `None`.
fn scalar_to_tantivy_term(field: &str, lit: &ScalarValue) -> Option<String> {
    match lit {
        ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) => {
            Some(format!("{field}:\"{}\"", escape_tantivy_phrase(s)))
        }
        ScalarValue::Int8(Some(v)) => Some(format!("{field}:{v}")),
        ScalarValue::Int16(Some(v)) => Some(format!("{field}:{v}")),
        ScalarValue::Int32(Some(v)) => Some(format!("{field}:{v}")),
        ScalarValue::Int64(Some(v)) => Some(format!("{field}:{v}")),
        ScalarValue::UInt8(Some(v)) => Some(format!("{field}:{v}")),
        ScalarValue::UInt16(Some(v)) => Some(format!("{field}:{v}")),
        ScalarValue::UInt32(Some(v)) => Some(format!("{field}:{v}")),
        ScalarValue::UInt64(Some(v)) => Some(format!("{field}:{v}")),
        ScalarValue::Boolean(Some(b)) => Some(format!("{field}:{b}")),
        ScalarValue::Float32(Some(v)) => Some(format!("{field}:{v}")),
        ScalarValue::Float64(Some(v)) => Some(format!("{field}:{v}")),
        ScalarValue::Decimal128(Some(v), _p, s) => {
            let scale_factor = 10f64.powi(*s as i32);
            let val = *v as f64 / scale_factor;
            Some(format!("{field}:{val}"))
        }
        ScalarValue::Decimal256(Some(v), _p, s) => {
            let v_str = v.to_string();
            if let Ok(val) = v_str.parse::<f64>() {
                let scale_factor = 10f64.powi(*s as i32);
                let float_val = val / scale_factor;
                Some(format!("{field}:{float_val}"))
            } else {
                None
            }
        }
        _ => None,
    }
}

/// `Expr::BinaryExpr(Column = Literal)` pattern'ini Tantivy term'e çevir.
/// Sol/sağ literal toleranslı (`col = lit` veya `lit = col`), Cast ve Alias toleranslı.
fn match_eq_filter(expr: &Expr) -> Option<String> {
    let bin = match expr {
        Expr::BinaryExpr(b) => b,
        _ => return None,
    };
    if bin.op != Operator::Eq {
        return None;
    }
    let (col, lit) = match (peel_column(&bin.left), peel_scalar(&bin.right)) {
        (Some(c), Some(l)) => (c, l),
        _ => match (peel_scalar(&bin.left), peel_column(&bin.right)) {
            (Some(l), Some(c)) => (c, l),
            _ => return None,
        },
    };
    scalar_to_tantivy_term(col, lit)
}

/// `col != 'value'` → `NOT field:"value"` Tantivy negation, Cast ve Alias toleranslı.
fn match_neq_filter(expr: &Expr) -> Option<String> {
    let bin = match expr {
        Expr::BinaryExpr(b) => b,
        _ => return None,
    };
    if bin.op != Operator::NotEq {
        return None;
    }
    let (col, lit) = match (peel_column(&bin.left), peel_scalar(&bin.right)) {
        (Some(c), Some(l)) => (c, l),
        _ => match (peel_scalar(&bin.left), peel_column(&bin.right)) {
            (Some(l), Some(c)) => (c, l),
            _ => return None,
        },
    };
    let term = scalar_to_tantivy_term(col, lit)?;
    Some(format!("NOT {term}"))
}

/// `Expr::InList(col, [lit, ...])` (negated değil) → Tantivy
/// `(field:"a" OR field:"b" OR ...)` group. Boş liste / negated /
/// karışık desteklenmeyen literal → `None`. Cast ve Alias toleranslı.
fn match_in_list_filter(expr: &Expr) -> Option<String> {
    let in_list = match expr {
        Expr::InList(i) => i,
        _ => return None,
    };
    if in_list.negated || in_list.list.is_empty() {
        return None;
    }
    let col = match peel_column(in_list.expr.as_ref()) {
        Some(c) => c,
        _ => return None,
    };
    let mut terms = Vec::with_capacity(in_list.list.len());
    for item in &in_list.list {
        let lit = match peel_scalar(item) {
            Some(s) => s,
            _ => return None,
        };
        terms.push(scalar_to_tantivy_term(col, lit)?);
    }
    Some(format!("({})", terms.join(" OR ")))
}

/// `a OR b [OR c …]` → Tantivy `(<a> OR <b> …)`. OR ağacı yapraklara düzleştirilir
/// ve her yaprak [`match_filter`] ile çevrilir; OR yalnızca **HER** yaprak
/// çevrilebiliyorsa pushable (kısmî OR pushlamak, çevrilemeyen dala uyan satırları
/// yanlışlıkla eler). Yapraklar farklı kolon olabilir — Tantivy `(a:1 OR b:2)`
/// destekler ve her dal kendi exactness'ini korur (raw path Inexact'leri re-apply
/// eder). Çıktı düz tek grup: `(t1 OR t2 OR t3)`.
///
/// Bu, eski "aynı kolonda OR-of-Eq" davranışını kapsar (DataFusion 53 küçük
/// `IN`'leri OR zincirine rewrite eder) ve OR-of-prefix-`LIKE`'ı da ekler
/// (ör. `pi LIKE 'bond%' OR pi LIKE 'eth%'`).
fn match_or_chain(expr: &Expr) -> Option<String> {
    if !matches!(expr, Expr::BinaryExpr(b) if b.op == Operator::Or) {
        return None;
    }
    let mut leaves = Vec::new();
    collect_or_leaves(expr, &mut leaves);
    let mut terms = Vec::with_capacity(leaves.len());
    for leaf in leaves {
        terms.push(match_filter(leaf)?);
    }
    Some(format!("({})", terms.join(" OR ")))
}

/// `OR` ağacını yaprak (non-`OR`) ifadelere düzleştirir, soldan sağa sırayla.
fn collect_or_leaves<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    if let Expr::BinaryExpr(b) = expr {
        if b.op == Operator::Or {
            collect_or_leaves(&b.left, out);
            collect_or_leaves(&b.right, out);
            return;
        }
    }
    out.push(expr);
}

/// Sayısal literal → bare token (range bound için). Non-numeric → `None`.
fn scalar_to_number_token(lit: &ScalarValue) -> Option<String> {
    match lit {
        ScalarValue::Int8(Some(v)) => Some(v.to_string()),
        ScalarValue::Int16(Some(v)) => Some(v.to_string()),
        ScalarValue::Int32(Some(v)) => Some(v.to_string()),
        ScalarValue::Int64(Some(v)) => Some(v.to_string()),
        ScalarValue::UInt8(Some(v)) => Some(v.to_string()),
        ScalarValue::UInt16(Some(v)) => Some(v.to_string()),
        ScalarValue::UInt32(Some(v)) => Some(v.to_string()),
        ScalarValue::UInt64(Some(v)) => Some(v.to_string()),
        ScalarValue::Float32(Some(v)) => Some(v.to_string()),
        ScalarValue::Float64(Some(v)) => Some(v.to_string()),
        ScalarValue::Decimal128(Some(v), _p, s) => {
            let scale_factor = 10f64.powi(*s as i32);
            Some((*v as f64 / scale_factor).to_string())
        }
        ScalarValue::Decimal256(Some(v), _p, s) => {
            let v_str = v.to_string();
            if let Ok(val) = v_str.parse::<f64>() {
                let scale_factor = 10f64.powi(*s as i32);
                Some((val / scale_factor).to_string())
            } else {
                None
            }
        }
        _ => None,
    }
}

/// `Gt`/`GtEq`/`Lt`/`LtEq` → ters operator (literal-sol normalizasyonu için).
fn flip_comparison(op: Operator) -> Option<Operator> {
    match op {
        Operator::Gt => Some(Operator::Lt),
        Operator::GtEq => Some(Operator::LtEq),
        Operator::Lt => Some(Operator::Gt),
        Operator::LtEq => Some(Operator::GtEq),
        _ => None,
    }
}

/// Sayısal **veya** timestamp bound → range token. Timestamp epoch **saniyeye**
/// normalize edilir (ana-ts start/end ile aynı: Grafana zaman aralıkları saniye
/// granülaritesinde). Quickwit datetime-field range sorgusunda unix-epoch bound
/// kabul eder (prod'a karşı doğrulandı: `field:[<secs> TO *]` ↔ RFC3339 ile aynı).
fn scalar_to_range_token(lit: &ScalarValue) -> Option<String> {
    if let Some(n) = scalar_to_number_token(lit) {
        return Some(n);
    }
    let secs = match lit {
        ScalarValue::TimestampSecond(Some(v), _) => *v,
        ScalarValue::TimestampMillisecond(Some(v), _) => v.div_euclid(1000),
        ScalarValue::TimestampMicrosecond(Some(v), _) => v.div_euclid(1_000_000),
        ScalarValue::TimestampNanosecond(Some(v), _) => v.div_euclid(1_000_000_000),
        _ => return None,
    };
    Some(secs.to_string())
}

/// `col <op> numeric|timestamp lit` (op ∈ {>,>=,<,<=}) → Tantivy range query.
/// Tantivy bracket semantiği: `[`/`]` inclusive, `{`/`}` exclusive; `*` unbounded.
/// Timestamp bound da desteklenir (ikincil datetime fast field'lar; ana ts
/// alanı zaten start/end_timestamp'a çıkarılır). String range → `None`. Cast ve Alias toleranslı.
fn match_range_filter(expr: &Expr) -> Option<String> {
    let bin = match expr {
        Expr::BinaryExpr(b) => b,
        _ => return None,
    };
    let (col, op, lit) = match (peel_column(&bin.left), peel_scalar(&bin.right)) {
        (Some(c), Some(l)) => (c, bin.op, l),
        _ => match (peel_scalar(&bin.left), peel_column(&bin.right)) {
            (Some(l), Some(c)) => (c, flip_comparison(bin.op)?, l),
            _ => return None,
        },
    };
    let tok = scalar_to_range_token(lit)?;
    let range = match op {
        Operator::Gt => format!("{{{tok} TO *}}"),
        Operator::GtEq => format!("[{tok} TO *}}"),
        Operator::Lt => format!("{{* TO {tok}}}"),
        Operator::LtEq => format!("{{* TO {tok}]"),
        _ => return None,
    };
    Some(format!("{col}:{range}"))
}

/// `col LIKE 'prefix%'` (sadece tek trailing `%`, başka `%`/`_` yok) →
/// Tantivy wildcard `col:prefix*`. Tokenized alanda token-prefix semantiği
/// (Inexact — raw path re-apply eder); leading/iç wildcard → `None`. Cast ve Alias toleranslı.
fn match_like_filter(expr: &Expr) -> Option<String> {
    let like = match expr {
        Expr::Like(l) => l,
        _ => return None,
    };
    if like.negated || like.case_insensitive {
        return None;
    }
    let col = match peel_column(like.expr.as_ref()) {
        Some(c) => c,
        _ => return None,
    };
    let pat = match peel_scalar(like.pattern.as_ref()) {
        Some(ScalarValue::Utf8(Some(s))) | Some(ScalarValue::LargeUtf8(Some(s))) => s,
        _ => return None,
    };
    let prefix = pat.strip_suffix('%')?;
    if prefix.is_empty() || prefix.contains('%') || prefix.contains('_') {
        return None;
    }
    // Yalnızca güvenli (özel-karaktersiz) prefix'ler — wildcard escape karmaşası
    // yerine konservatif: tipik host/path token'ları.
    if !prefix
        .chars()
        .all(|c| c.is_alphanumeric() || matches!(c, '-' | '.' | '/' | ':' | '_'))
    {
        return None;
    }
    Some(format!("{col}:{prefix}*"))
}

/// Tüm desteklenen filter pattern'larını sırayla dener: tek `Eq`,
/// `InList`, OR-of-Eq zinciri, sayısal range, prefix `LIKE`, IS NULL/IS NOT NULL.
/// `pub(crate)`: R07 pushdown kuralı her predicate'i tek tek çevirip
/// "çevrilemeyen kalırsa Unsupported" kapısı için kullanır.
pub(crate) fn match_filter(expr: &Expr) -> Option<String> {
    match_eq_filter(expr)
        .or_else(|| match_neq_filter(expr))
        .or_else(|| match_in_list_filter(expr))
        .or_else(|| match_range_filter(expr))
        .or_else(|| match_like_filter(expr))
        .or_else(|| match_null_filter(expr))
        .or_else(|| match_bool_filter(expr))
        .or_else(|| match_or_chain(expr))
}

/// Çıplak boolean kolon predikatı → Tantivy. WHERE bağlamında üst-seviye bir
/// `Expr::Column` (ve OR/AND operandları) yalnızca boolean olabilir; ayrıca
/// `col = true`/`col = false` optimizer `SimplifyExpressions` ile `col`/`NOT col`'a
/// katlanır → bunlar [`match_eq_filter`]'ın `Boolean` literal dalına hiç ulaşmaz
/// (o dal boolean kolonlar için pratikte ölü). Karşılıklar (NULL = alan-yok):
///   `col` / `col IS TRUE`        → `col:true`   (yalnız true)
///   `NOT col` / `col IS FALSE`   → `col:false`  (yalnız false; NULL hariç)
///   `col IS NOT TRUE`            → `NOT col:true`   (false veya NULL)
///   `col IS NOT FALSE`           → `NOT col:false`  (true veya NULL)
/// Orijinal Trino Quickwit DSL `alerted:true` ile birebir. `qw_terms(col, …)`
/// sarımı da [`filter_field_name`] üzerinden çözülür.
fn match_bool_filter(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Column(_) | Expr::Cast(_) | Expr::Alias(_) | Expr::ScalarFunction(_) => {
            filter_field_name(expr).map(|f| format!("{f}:true"))
        }
        Expr::IsTrue(inner) => filter_field_name(inner).map(|f| format!("{f}:true")),
        Expr::IsFalse(inner) => filter_field_name(inner).map(|f| format!("{f}:false")),
        Expr::IsNotTrue(inner) => filter_field_name(inner).map(|f| format!("NOT {f}:true")),
        Expr::IsNotFalse(inner) => filter_field_name(inner).map(|f| format!("NOT {f}:false")),
        Expr::Not(inner) => match inner.as_ref() {
            Expr::Column(_) | Expr::Cast(_) | Expr::Alias(_) => {
                filter_field_name(inner).map(|f| format!("{f}:false"))
            }
            _ => None,
        },
        _ => None,
    }
}

/// `col IS NOT NULL` → `field:*`  |  `col IS NULL` → `NOT field:*`.
/// `col`, `qw_terms(col, …)` ile sarılı olabilir (GROUP BY hint UDF, passthrough)
/// — ikisi de aynı alana çözülür.
fn match_null_filter(expr: &Expr) -> Option<String> {
    match expr {
        Expr::IsNotNull(inner) => filter_field_name(inner).map(|f| format!("{f}:*")),
        Expr::IsNull(inner) => filter_field_name(inner).map(|f| format!("NOT {f}:*")),
        _ => None,
    }
}

/// Bir ifadeyi filtre çevirisi için temel Quickwit alan adına çözer. Çıplak
/// `col` kendine; `qw_terms(col, '<hints>')` (R07a-5 GROUP-BY size-hint UDF)
/// ilk argümanı üzerinde passthrough olduğu için o kolona çözülür — ör.
/// `qw_terms(host, 'size=5') IS NOT NULL` ≡ `host IS NOT NULL`.
fn filter_field_name(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Column(_) | Expr::Cast(_) | Expr::Alias(_) => peel_column(expr),
        // TBD-31 #7: with `missing=M` the aggregated key is coalesce(col, M),
        // not `col` — a predicate on it is not a predicate on the raw field.
        Expr::ScalarFunction(sf) if sf.func.name() == QW_TERMS_NAME && qw_terms_has_missing(sf) => {
            None
        }
        Expr::ScalarFunction(sf) if sf.func.name() == QW_TERMS_NAME => match sf.args.first() {
            Some(arg) => peel_column(arg),
            _ => None,
        },
        _ => None,
    }
}

/// TBD-31 #7: does this `qw_terms(col, '<hints>')` call carry a `missing=` hint?
pub(crate) fn qw_terms_has_missing(sf: &datafusion::logical_expr::expr::ScalarFunction) -> bool {
    match sf.args.get(1) {
        Some(Expr::Literal(ScalarValue::Utf8(Some(s)), _))
        | Some(Expr::Literal(ScalarValue::LargeUtf8(Some(s)), _))
        | Some(Expr::Literal(ScalarValue::Utf8View(Some(s)), _)) => {
            crate::udf::parse_qw_terms_hints(s).2.is_some()
        }
        _ => false,
    }
}

/// Tantivy phrase query içindeki `\` ve `"` kaçışlanır. Diğer karakterler
/// olduğu gibi (Tantivy phrase'i tek satırlık string, control char yoksa
/// güvenli).
fn escape_tantivy_phrase(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\\' | '"' => {
                out.push('\\');
                out.push(c);
            }
            _ => out.push(c),
        }
    }
    out
}

/// The condition text of a `{% if <cond> %}` / `{% elseif <cond> %}` tag
/// (`keyword` is `"if"` or `"elseif"`), or `""` when the tag has none.
///
/// Strips the delimiters and keyword instead of slicing at fixed byte
/// offsets: `{%elseif%}` or `{%ifö%}` made the old offsets an inverted range
/// or a mid-character cut, and the resulting panic aborts the whole process
/// (`panic = "abort"`) from a single `qw_raw(...)` query string.
fn jinja_tag_condition<'a>(tag: &'a str, keyword: &str) -> &'a str {
    tag.strip_prefix("{%")
        .and_then(|t| t.strip_suffix("%}"))
        .map(str::trim_start)
        .and_then(|t| t.strip_prefix(keyword))
        .unwrap_or("")
}

pub(crate) fn evaluate_jinja_conditionals(q: &str) -> std::borrow::Cow<'_, str> {
    if !q.contains("{% if ") {
        return std::borrow::Cow::Borrowed(q);
    }

    let mut out = String::with_capacity(q.len());
    let mut current = q;

    while let Some(if_start) = current.find("{% if ") {
        out.push_str(&current[..if_start]);
        let rest = &current[if_start..];

        if let Some(endif_idx) = rest.find("{% endif %}") {
            let block = &rest[..endif_idx + 11];
            current = &rest[endif_idx + 11..];

            let mut parts = Vec::new();
            let mut start = 0;
            while let Some(p_start) = block[start..].find("{%") {
                let actual_p_start = start + p_start;
                if let Some(p_end) = block[actual_p_start..].find("%}") {
                    let actual_p_end = actual_p_start + p_end;
                    parts.push((actual_p_start, actual_p_end + 2));
                    start = actual_p_end + 2;
                } else {
                    break;
                }
            }

            let mut branches = Vec::new();
            for i in 0..parts.len() {
                let tag = &block[parts[i].0..parts[i].1];
                let body_start = parts[i].1;
                let body_end = if i + 1 < parts.len() {
                    parts[i + 1].0
                } else {
                    block.len()
                };
                let body = &block[body_start..body_end];
                branches.push((tag, body));
            }

            let mut selected_body = "";
            for (tag, body) in branches {
                let clean_tag = tag.replace(" ", "");
                if clean_tag.starts_with("{%if") || clean_tag.starts_with("{%elseif") {
                    let cond_str = if clean_tag.starts_with("{%if") {
                        jinja_tag_condition(tag, "if")
                    } else {
                        jinja_tag_condition(tag, "elseif")
                    };

                    let cond_str = cond_str.trim();
                    let (is_true, has_operator) = if let Some(eq_idx) = cond_str.find("==") {
                        let op1 = cond_str[..eq_idx]
                            .trim()
                            .trim_matches(|c| c == '\'' || c == '"');
                        let op2 = cond_str[eq_idx + 2..]
                            .trim()
                            .trim_matches(|c| c == '\'' || c == '"');
                        (op1 == op2, true)
                    } else if let Some(ne_idx) = cond_str.find("!=") {
                        let op1 = cond_str[..ne_idx]
                            .trim()
                            .trim_matches(|c| c == '\'' || c == '"');
                        let op2 = cond_str[ne_idx + 2..]
                            .trim()
                            .trim_matches(|c| c == '\'' || c == '"');
                        (op1 != op2, true)
                    } else {
                        (false, false)
                    };

                    if has_operator && is_true {
                        selected_body = body;
                        break;
                    }
                } else if clean_tag.starts_with("{%else%") {
                    selected_body = body;
                    break;
                }
            }

            out.push_str(selected_body.trim());
        } else {
            out.push_str(rest);
            current = "";
            break;
        }
    }

    out.push_str(current);
    std::borrow::Cow::Owned(out)
}

pub(crate) fn rewrite_in_clauses(q: &str) -> std::borrow::Cow<'_, str> {
    if !q.contains(" IN [") {
        return std::borrow::Cow::Borrowed(q);
    }

    let bytes = q.as_bytes();
    let mut out: Option<String> = None;
    let mut i = 0;
    let mut last_copied = 0;

    while i < bytes.len() {
        if bytes[i] == b' '
            && i + 4 < bytes.len()
            && bytes[i + 1..i + 5].eq_ignore_ascii_case(b"IN [")
        {
            let mut j = i;
            while j > 0
                && (bytes[j - 1].is_ascii_alphanumeric()
                    || bytes[j - 1] == b'.'
                    || bytes[j - 1] == b'_'
                    || bytes[j - 1] == b'-')
            {
                j -= 1;
            }
            if j < i {
                let field = &q[j..i];
                let mut k = i + 5;
                while k < bytes.len() && bytes[k] != b']' {
                    k += 1;
                }
                if k < bytes.len() {
                    let vals_str = q[i + 5..k].trim();
                    let replacement = if vals_str.is_empty()
                        || vals_str == "*"
                        || vals_str == "-"
                        || vals_str == "\"\""
                        || vals_str == "''"
                    {
                        format!("{}:*", field)
                    } else {
                        let tokens: Vec<&str> = vals_str
                            .split(|c: char| c == '|' || c.is_whitespace() || c == ',')
                            .map(|s| s.trim())
                            .filter(|s| !s.is_empty())
                            .collect();
                        if tokens.is_empty() {
                            format!("{}:*", field)
                        } else if tokens.len() == 1 {
                            format!("{}:{}", field, tokens[0])
                        } else {
                            let or_expr = tokens
                                .iter()
                                .map(|t| format!("{}:{}", field, t))
                                .collect::<Vec<String>>()
                                .join(" OR ");
                            format!("({})", or_expr)
                        }
                    };

                    let o = out.get_or_insert_with(|| String::with_capacity(q.len() + 32));
                    o.push_str(&q[last_copied..j]);
                    o.push_str(&replacement);
                    i = k + 1;
                    last_copied = i;
                    continue;
                }
            }
        }
        i += 1;
    }

    match out {
        Some(mut v) => {
            v.push_str(&q[last_copied..]);
            std::borrow::Cow::Owned(v)
        }
        None => std::borrow::Cow::Borrowed(q),
    }
}

pub(crate) fn clean_empty_query_fields(q: &str) -> std::borrow::Cow<'_, str> {
    let q1 = evaluate_jinja_conditionals(q);
    let q2 = rewrite_in_clauses(&q1);

    let bytes = q2.as_bytes();
    let mut out: Option<String> = None;
    let mut i = 0;
    let mut last_copied = 0;

    while i < bytes.len() {
        if bytes[i] == b':' {
            let mut j = i;
            while j > 0
                && (bytes[j - 1].is_ascii_alphanumeric()
                    || bytes[j - 1] == b'.'
                    || bytes[j - 1] == b'_'
                    || bytes[j - 1] == b'-')
            {
                j -= 1;
            }
            if j < i {
                let mut k = i + 1;
                while k < bytes.len() && bytes[k].is_ascii_whitespace() {
                    k += 1;
                }
                let mut is_empty = false;
                if k == bytes.len() {
                    is_empty = true;
                } else if k + 3 <= bytes.len() && bytes[k..k + 3].eq_ignore_ascii_case(b"AND") {
                    let next = bytes.get(k + 3);
                    if next.is_none()
                        || next.unwrap().is_ascii_whitespace()
                        || *next.unwrap() == b'('
                    {
                        is_empty = true;
                    }
                } else if k + 2 <= bytes.len() && bytes[k..k + 2].eq_ignore_ascii_case(b"OR") {
                    let next = bytes.get(k + 2);
                    if next.is_none()
                        || next.unwrap().is_ascii_whitespace()
                        || *next.unwrap() == b'('
                    {
                        is_empty = true;
                    }
                } else if bytes[k] == b')' {
                    is_empty = true;
                }

                if is_empty {
                    let o = out.get_or_insert_with(|| String::with_capacity(q2.len()));
                    o.push_str(&q2[last_copied..i + 1]);
                    o.push('*');
                    o.push_str(&q2[i + 1..k]);
                    i = k;
                    last_copied = i;
                    continue;
                }
            }
        }
        i += 1;
    }

    let res = match out {
        Some(mut v) => {
            v.push_str(&q2[last_copied..]);
            std::borrow::Cow::Owned(v)
        }
        None => q2,
    };

    // We must return Cow<'_, str> with lifetime bound to q.
    // If res is Owned, we return Owned. If res is Borrowed, it might be borrowing from q1 or q2.
    // However, if we just convert Cow to Owned, we satisfy lifetimes but allocate.
    // Since we know q1 and q2 are intermediate, if they are borrowed, they borrow q.
    match res {
        std::borrow::Cow::Owned(s) => std::borrow::Cow::Owned(s),
        std::borrow::Cow::Borrowed(_) => {
            // Nothing changed in step 3.
            // Was anything changed in step 1 or 2?
            // If neither changed, we can return Borrowed(q).
            // But if q1 or q2 changed, we must return Owned.
            // But wait, res points to q2. If q2 is Borrowed, it points to q1. If q1 is borrowed, it points to q.
            // Since we don't have access to the original references here directly inside match without re-evaluating,
            // we can just return Cow::Owned(res.into_owned()) if it's not ptr_eq to q.
            if res.as_ref().as_ptr() == q.as_ptr() {
                std::borrow::Cow::Borrowed(q)
            } else {
                std::borrow::Cow::Owned(res.into_owned())
            }
        }
    }
}

pub(crate) fn augment_query_with_filters(base: &str, filters: &[Expr]) -> String {
    let extra: Vec<String> = filters.iter().filter_map(match_filter).collect();
    let raw_query = if extra.is_empty() {
        base.to_string()
    } else {
        let extra_joined = extra.join(" AND ");
        let trimmed = base.trim();
        if trimmed.is_empty() || trimmed == "*" {
            extra_joined
        } else {
            format!("({trimmed}) AND {extra_joined}")
        }
    };
    clean_empty_query_fields(&raw_query).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::common::Column;
    use datafusion::logical_expr::BinaryExpr;

    fn col_eq_lit(col: &str, lit: ScalarValue) -> Expr {
        Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::new_unqualified(col))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(lit, None)),
        })
    }

    #[test]
    fn match_string_literal_emits_quoted_phrase() {
        let f = col_eq_lit("proto", ScalarValue::Utf8(Some("tcp".into())));
        assert_eq!(match_eq_filter(&f).as_deref(), Some("proto:\"tcp\""));
    }

    #[test]
    fn neq_filter_emits_not_phrase() {
        let f = col_op_lit(
            "span_attributes.m_overlay",
            Operator::NotEq,
            ScalarValue::Utf8(Some("None".into())),
        );
        assert_eq!(
            match_neq_filter(&f).as_deref(),
            Some("NOT span_attributes.m_overlay:\"None\"")
        );
    }

    #[test]
    fn null_filter_is_not_null_emits_wildcard() {
        use datafusion::common::Column;
        let col = Box::new(Expr::Column(Column::new_unqualified("span_attributes.p")));
        let expr = Expr::IsNotNull(col);
        assert_eq!(
            match_null_filter(&expr).as_deref(),
            Some("span_attributes.p:*")
        );
    }

    #[test]
    fn null_filter_is_null_emits_not_wildcard() {
        use datafusion::common::Column;
        let col = Box::new(Expr::Column(Column::new_unqualified("span_attributes.p")));
        let expr = Expr::IsNull(col);
        assert_eq!(
            match_null_filter(&expr).as_deref(),
            Some("NOT span_attributes.p:*")
        );
    }

    #[test]
    fn match_int_literal_emits_bare_number() {
        let f = col_eq_lit("dport", ScalarValue::Int64(Some(443)));
        assert_eq!(match_eq_filter(&f).as_deref(), Some("dport:443"));
    }

    #[test]
    fn match_phrase_with_quotes_and_backslash_escaped() {
        let f = col_eq_lit("msg", ScalarValue::Utf8(Some(r#"a\b"c"#.into())));
        // Backslash → \\, double-quote → \"
        assert_eq!(match_eq_filter(&f).as_deref(), Some(r#"msg:"a\\b\"c""#));
    }

    fn col_op_lit(col: &str, op: Operator, lit: ScalarValue) -> Expr {
        Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::new_unqualified(col))),
            op,
            right: Box::new(Expr::Literal(lit, None)),
        })
    }

    #[test]
    fn eq_filter_ignores_range_op() {
        // match_eq sadece Eq; range match_range_filter'ın işi.
        let f = col_op_lit("x", Operator::Gt, ScalarValue::Int64(Some(5)));
        assert!(match_eq_filter(&f).is_none());
    }

    #[test]
    fn range_filter_numeric_bounds() {
        assert_eq!(
            match_range_filter(&col_op_lit(
                "dport",
                Operator::Gt,
                ScalarValue::Int64(Some(1024))
            ))
            .as_deref(),
            Some("dport:{1024 TO *}")
        );
        assert_eq!(
            match_range_filter(&col_op_lit(
                "dport",
                Operator::GtEq,
                ScalarValue::Int64(Some(80))
            ))
            .as_deref(),
            Some("dport:[80 TO *}")
        );
        assert_eq!(
            match_range_filter(&col_op_lit(
                "bytes",
                Operator::LtEq,
                ScalarValue::Int64(Some(100))
            ))
            .as_deref(),
            Some("bytes:{* TO 100]")
        );
    }

    #[test]
    fn range_filter_literal_on_left_flips() {
        // 1024 < dport  ≡  dport > 1024
        let f = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Literal(ScalarValue::Int64(Some(1024)), None)),
            op: Operator::Lt,
            right: Box::new(Expr::Column(Column::new_unqualified("dport"))),
        });
        assert_eq!(match_range_filter(&f).as_deref(), Some("dport:{1024 TO *}"));
    }

    #[test]
    fn range_filter_string_bound_rejected() {
        let f = col_op_lit("host", Operator::Gt, ScalarValue::Utf8(Some("a".into())));
        assert!(match_range_filter(&f).is_none());
    }

    #[test]
    fn range_filter_timestamp_bound_emits_epoch_secs() {
        // D-18: ikincil datetime fast field (ör. window_start, ana ts değil) range'i.
        // to_timestamp(1781362429) → TimestampNanosecond; ns → epoch saniye normalize.
        let ns = 1_781_362_429_i64 * 1_000_000_000;
        let f = col_op_lit(
            "window_start",
            Operator::GtEq,
            ScalarValue::TimestampNanosecond(Some(ns), None),
        );
        assert_eq!(
            match_range_filter(&f).as_deref(),
            Some("window_start:[1781362429 TO *}")
        );
        // Lt + Microsecond variant (sub-second saniyeye truncate edilir).
        let us = 1_781_362_430_i64 * 1_000_000;
        let f2 = col_op_lit(
            "window_start",
            Operator::Lt,
            ScalarValue::TimestampMicrosecond(Some(us), None),
        );
        assert_eq!(
            match_range_filter(&f2).as_deref(),
            Some("window_start:{* TO 1781362430}")
        );
    }

    #[test]
    fn like_prefix_emits_wildcard() {
        let f = Expr::Like(datafusion::logical_expr::expr::Like {
            negated: false,
            expr: Box::new(Expr::Column(Column::new_unqualified("host"))),
            pattern: Box::new(Expr::Literal(ScalarValue::Utf8(Some("web%".into())), None)),
            escape_char: None,
            case_insensitive: false,
        });
        assert_eq!(match_like_filter(&f).as_deref(), Some("host:web*"));
    }

    #[test]
    fn like_infix_and_negated_rejected() {
        let infix = Expr::Like(datafusion::logical_expr::expr::Like {
            negated: false,
            expr: Box::new(Expr::Column(Column::new_unqualified("host"))),
            pattern: Box::new(Expr::Literal(ScalarValue::Utf8(Some("%web%".into())), None)),
            escape_char: None,
            case_insensitive: false,
        });
        assert!(match_like_filter(&infix).is_none());
    }

    #[test]
    fn augment_combines_filters_with_existing_query() {
        let filters = vec![
            col_eq_lit("proto", ScalarValue::Utf8(Some("tcp".into()))),
            col_eq_lit("dport", ScalarValue::Int64(Some(443))),
        ];
        assert_eq!(
            augment_query_with_filters("dst:1.2.3.4", &filters),
            r#"(dst:1.2.3.4) AND proto:"tcp" AND dport:443"#
        );
    }

    #[test]
    fn augment_drops_star_wildcard() {
        let filters = vec![col_eq_lit("proto", ScalarValue::Utf8(Some("tcp".into())))];
        assert_eq!(augment_query_with_filters("*", &filters), r#"proto:"tcp""#);
    }

    #[test]
    fn augment_returns_base_unchanged_when_no_pushdown() {
        // Column > Column — çevrilecek literal yok → pushdown yapılmaz.
        let filters = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::new_unqualified("x"))),
            op: Operator::Gt,
            right: Box::new(Expr::Column(Column::new_unqualified("y"))),
        })];
        assert_eq!(
            augment_query_with_filters("dst:1.2.3.4", &filters),
            "dst:1.2.3.4"
        );
    }

    fn col_in_list(col: &str, lits: Vec<ScalarValue>) -> Expr {
        use datafusion::logical_expr::expr::InList;
        Expr::InList(InList {
            expr: Box::new(Expr::Column(Column::new_unqualified(col))),
            list: lits.into_iter().map(|v| Expr::Literal(v, None)).collect(),
            negated: false,
        })
    }

    #[test]
    fn match_in_list_string_emits_or_group() {
        let f = col_in_list(
            "host",
            vec![
                ScalarValue::Utf8(Some("a".into())),
                ScalarValue::Utf8(Some("b".into())),
            ],
        );
        assert_eq!(
            match_filter(&f).as_deref(),
            Some(r#"(host:"a" OR host:"b")"#)
        );
    }

    #[test]
    fn match_in_list_int_emits_or_group() {
        let f = col_in_list(
            "dport",
            vec![ScalarValue::Int64(Some(80)), ScalarValue::Int64(Some(443))],
        );
        assert_eq!(match_filter(&f).as_deref(), Some("(dport:80 OR dport:443)"));
    }

    #[test]
    fn match_negated_in_list_returns_none() {
        use datafusion::logical_expr::expr::InList;
        let f = Expr::InList(InList {
            expr: Box::new(Expr::Column(Column::new_unqualified("host"))),
            list: vec![Expr::Literal(ScalarValue::Utf8(Some("a".into())), None)],
            negated: true,
        });
        assert!(match_filter(&f).is_none());
    }

    #[test]
    fn match_or_chain_of_eq_emits_or_group() {
        // DataFusion 53 küçük IN listelerini OR zincirine dönüştürür:
        // proto IN ('tcp', 'udp') → proto = 'tcp' OR proto = 'udp'.
        let or_chain = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(col_eq_lit("proto", ScalarValue::Utf8(Some("tcp".into())))),
            op: Operator::Or,
            right: Box::new(col_eq_lit("proto", ScalarValue::Utf8(Some("udp".into())))),
        });
        assert_eq!(
            match_filter(&or_chain).as_deref(),
            Some(r#"(proto:"tcp" OR proto:"udp")"#)
        );
    }

    #[test]
    fn match_or_chain_different_columns_now_pushes() {
        // proto = 'tcp' OR dport = 443 → her dal çevrilebildiği için OR pushable
        // (önceden konservatif None idi). Tantivy farklı-kolon OR'u destekler;
        // her dal Inexact kalır, raw path re-apply eder → superset güvenli.
        let or_mixed = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(col_eq_lit("proto", ScalarValue::Utf8(Some("tcp".into())))),
            op: Operator::Or,
            right: Box::new(col_eq_lit("dport", ScalarValue::Int64(Some(443)))),
        });
        assert_eq!(
            match_filter(&or_mixed).as_deref(),
            Some(r#"(proto:"tcp" OR dport:443)"#)
        );
    }

    fn col_like_prefix(col: &str, pat: &str) -> Expr {
        Expr::Like(datafusion::logical_expr::expr::Like {
            negated: false,
            expr: Box::new(Expr::Column(Column::new_unqualified(col))),
            pattern: Box::new(Expr::Literal(ScalarValue::Utf8(Some(pat.into())), None)),
            escape_char: None,
            case_insensitive: false,
        })
    }

    #[test]
    fn match_or_chain_of_prefix_like_pushes() {
        // D-17: (pi LIKE 'bond%' OR pi LIKE 'eth%' OR pi LIKE 'wwan%') — eskiden
        // hard-throw. Her prefix-LIKE tek tek pushable, OR'u da Tantivy'de.
        let or3 = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::BinaryExpr(BinaryExpr {
                left: Box::new(col_like_prefix("pi", "bond%")),
                op: Operator::Or,
                right: Box::new(col_like_prefix("pi", "eth%")),
            })),
            op: Operator::Or,
            right: Box::new(col_like_prefix("pi", "wwan%")),
        });
        assert_eq!(
            match_filter(&or3).as_deref(),
            Some("(pi:bond* OR pi:eth* OR pi:wwan*)")
        );
    }

    #[test]
    fn match_or_chain_partial_translatable_returns_none() {
        // Bir dal çevrilemezse (infix LIKE) tüm OR pushlanmamalı — aksi halde
        // çevrilemeyen dala uyan satırlar yanlışlıkla elenirdi.
        let or_partial = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(col_like_prefix("pi", "bond%")),
            op: Operator::Or,
            right: Box::new(col_like_prefix("pi", "%eth%")), // infix → çevrilemez
        });
        assert!(match_filter(&or_partial).is_none());
    }

    fn qw_terms_call(col: &str, hints: &str) -> Expr {
        use crate::udf::QwTermsUdf;
        use datafusion::logical_expr::expr::ScalarFunction;
        use datafusion::logical_expr::ScalarUDF;
        Expr::ScalarFunction(ScalarFunction::new_udf(
            Arc::new(ScalarUDF::from(QwTermsUdf::default())),
            vec![
                Expr::Column(Column::new_unqualified(col)),
                Expr::Literal(ScalarValue::Utf8(Some(hints.into())), None),
            ],
        ))
    }

    #[test]
    fn qw_terms_is_not_null_unwraps_to_wildcard() {
        // D-17: qw_terms(host_uuid, 'size=5,min=1') IS NOT NULL ≡ host_uuid IS NOT NULL
        let expr = Expr::IsNotNull(Box::new(qw_terms_call("host_uuid", "size=5,min=1")));
        assert_eq!(match_filter(&expr).as_deref(), Some("host_uuid:*"));
    }

    #[test]
    fn qw_terms_is_null_unwraps_to_not_wildcard() {
        let expr = Expr::IsNull(Box::new(qw_terms_call("host_uuid", "size=5,min=1")));
        assert_eq!(match_filter(&expr).as_deref(), Some("NOT host_uuid:*"));
    }

    // ---- D-21: bare boolean column pushdown ----
    // `alerted = true` is folded by SimplifyExpressions to a bare `alerted`
    // column before the agg-pushdown rule sees it, so the Boolean-literal
    // branch of match_eq_filter never fires for boolean dashboard filters.

    fn bare_col(name: &str) -> Expr {
        Expr::Column(Column::new_unqualified(name))
    }

    #[test]
    fn bare_boolean_column_emits_true_term() {
        // WHERE "alerted"  (≡ alerted = true after simplification)
        assert_eq!(
            match_filter(&bare_col("alerted")).as_deref(),
            Some("alerted:true")
        );
    }

    #[test]
    fn not_boolean_column_emits_false_term() {
        // WHERE NOT "alerted"  (≡ alerted = false; NULL excluded)
        let expr = Expr::Not(Box::new(bare_col("alerted")));
        assert_eq!(match_filter(&expr).as_deref(), Some("alerted:false"));
    }

    #[test]
    fn is_true_and_is_false_emit_terms() {
        assert_eq!(
            match_filter(&Expr::IsTrue(Box::new(bare_col("is_known_bad")))).as_deref(),
            Some("is_known_bad:true")
        );
        assert_eq!(
            match_filter(&Expr::IsFalse(Box::new(bare_col("is_known_bad")))).as_deref(),
            Some("is_known_bad:false")
        );
    }

    #[test]
    fn is_not_true_and_is_not_false_negate() {
        // IS NOT TRUE → false OR NULL; IS NOT FALSE → true OR NULL.
        assert_eq!(
            match_filter(&Expr::IsNotTrue(Box::new(bare_col("alerted")))).as_deref(),
            Some("NOT alerted:true")
        );
        assert_eq!(
            match_filter(&Expr::IsNotFalse(Box::new(bare_col("alerted")))).as_deref(),
            Some("NOT alerted:false")
        );
    }

    #[test]
    fn bool_column_in_or_chain_pushable() {
        // (alerted OR is_known_bad) — both leaves boolean columns.
        let expr = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(bare_col("alerted")),
            op: Operator::Or,
            right: Box::new(bare_col("is_known_bad")),
        });
        assert_eq!(
            match_filter(&expr).as_deref(),
            Some("(alerted:true OR is_known_bad:true)")
        );
    }

    #[test]
    fn qw_terms_bare_bool_unwraps() {
        // qw_terms(alerted, 'size=2') as a bare predicate → alerted:true.
        assert_eq!(
            match_filter(&qw_terms_call("alerted", "size=2")).as_deref(),
            Some("alerted:true")
        );
    }

    #[test]
    fn augment_combines_in_list_and_eq() {
        let filters = vec![
            col_in_list(
                "host",
                vec![
                    ScalarValue::Utf8(Some("a".into())),
                    ScalarValue::Utf8(Some("b".into())),
                ],
            ),
            col_eq_lit("dport", ScalarValue::Int64(Some(443))),
        ];
        assert_eq!(
            augment_query_with_filters("*", &filters),
            r#"(host:"a" OR host:"b") AND dport:443"#
        );
    }

    // ---- M-rust-01 flatten_hit_columns tests ----
    use serde_json::json;

    #[test]
    fn flatten_nested_object_lifts_child_to_top_level() {
        let mut hits = vec![json!({
            "timestamp_nanos": 1700000000,
            "attributes": {"src_ip": "10.0.0.1", "dst_ip": "10.0.0.2"}
        })];
        let cols = vec![
            (
                "attributes".to_string(),
                "src_ip".to_string(),
                "src_ip".to_string(),
            ),
            (
                "attributes".to_string(),
                "dst_ip".to_string(),
                "dst_ip".to_string(),
            ),
        ];
        flatten_hit_columns(&mut hits, &cols);
        assert_eq!(hits[0].get("src_ip"), Some(&json!("10.0.0.1")));
        assert_eq!(hits[0].get("dst_ip"), Some(&json!("10.0.0.2")));
        // original nested still there
        assert!(hits[0].get("attributes").is_some());
    }

    #[test]
    fn flatten_handles_stringified_parent_json() {
        // When the parent comes back as a Utf8 JSON string (e.g., `json` type
        // surfaced as Utf8), flatten still parses and extracts.
        let mut hits = vec![json!({
            "attributes": r#"{"src_ip":"10.0.0.5"}"#,
        })];
        let cols = vec![(
            "attributes".to_string(),
            "src_ip".to_string(),
            "src_ip".to_string(),
        )];
        flatten_hit_columns(&mut hits, &cols);
        assert_eq!(hits[0].get("src_ip"), Some(&json!("10.0.0.5")));
    }

    #[test]
    fn flatten_missing_key_leaves_hit_unchanged() {
        let mut hits = vec![json!({"attributes": {"other": "v"}})];
        let cols = vec![(
            "attributes".to_string(),
            "src_ip".to_string(),
            "src_ip".to_string(),
        )];
        flatten_hit_columns(&mut hits, &cols);
        // No src_ip key inserted (so RecordBatch will null-fill the column).
        assert!(hits[0].get("src_ip").is_none());
    }

    #[test]
    fn flatten_dotted_null_child_left_unset() {
        // 2026-09-30 TBD-31 #5 follow-up finding: a JSON `null` child
        // (present key, null value) must null-fill like a missing key,
        // not stringify to the literal 4-char text "null".
        let mut hits = vec![json!({"attributes": {"src_ip": null}})];
        let cols = vec![(
            "attributes".to_string(),
            "src_ip".to_string(),
            "src_ip".to_string(),
        )];
        flatten_hit_columns(&mut hits, &cols);
        assert!(hits[0].get("src_ip").is_none());
    }

    #[test]
    fn flatten_top_level_null_stays_null() {
        // TBD-45 / Q18: a top-level JSON `null` (dynamic-mode index) must
        // not become the literal text "null"; the key stays JSON null so
        // Arrow null-fills it.
        let mut hits = vec![json!({"src_ip": null})];
        let cols = vec![(String::new(), "src_ip".to_string(), "src_ip".to_string())];
        flatten_hit_columns(&mut hits, &cols);
        assert_eq!(hits[0].get("src_ip"), Some(&serde_json::Value::Null));
    }

    #[test]
    fn flatten_number_child_stringified() {
        let mut hits = vec![json!({"attributes": {"dst_port": 443}})];
        let cols = vec![(
            "attributes".to_string(),
            "dst_port".to_string(),
            "dst_port".to_string(),
        )];
        flatten_hit_columns(&mut hits, &cols);
        // Numeric children → Utf8 ("443") so the augmented schema (Utf8) matches.
        assert_eq!(hits[0].get("dst_port"), Some(&json!("443")));
    }

    #[test]
    fn flatten_top_level_field_from_dynamic_index() {
        // TBD-11: dynamic-mode Quickwit indexes (mode=dynamic) expose
        // arbitrary top-level fields. columns hint with empty parent
        // ("","eventid","eventid") should pull from hit root.
        let mut hits = vec![json!({
            "systemtime": 1700000000,
            "eventid": 4768,
            "targetusername": "alice",
            "ipaddress": "10.0.0.1"
        })];
        let cols = vec![
            ("".to_string(), "eventid".to_string(), "eventid".to_string()),
            (
                "".to_string(),
                "targetusername".to_string(),
                "targetusername".to_string(),
            ),
            (
                "".to_string(),
                "ipaddress".to_string(),
                "ipaddress".to_string(),
            ),
        ];
        flatten_hit_columns(&mut hits, &cols);
        // Top-level fields stringified to Utf8 (matches augmented Utf8 schema).
        assert_eq!(hits[0].get("eventid"), Some(&json!("4768")));
        assert_eq!(hits[0].get("targetusername"), Some(&json!("alice")));
        assert_eq!(hits[0].get("ipaddress"), Some(&json!("10.0.0.1")));
    }

    #[test]
    fn flatten_top_level_missing_field_leaves_unchanged() {
        let mut hits = vec![json!({"systemtime": 1700000000})];
        let cols = vec![("".to_string(), "eventid".to_string(), "eventid".to_string())];
        flatten_hit_columns(&mut hits, &cols);
        assert!(hits[0].get("eventid").is_none());
    }

    #[test]
    fn pushdown_casted_and_decimal_filters() {
        use datafusion::arrow::datatypes::DataType;
        use datafusion::logical_expr::Cast;
        // 1. Casted column: CAST(score_rule AS Double) > 0.0
        let score_rule_col = Expr::Column(Column::new_unqualified("score_rule"));
        let cast_expr = Expr::Cast(Cast {
            expr: Box::new(score_rule_col),
            data_type: DataType::Float64,
        });

        // Literal: 0.0 as Decimal128(Some(0), 10, 1)
        let dec_lit = Expr::Literal(ScalarValue::Decimal128(Some(0), 10, 1), None);

        let range_expr = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(cast_expr),
            op: Operator::Gt,
            right: Box::new(dec_lit),
        });

        assert_eq!(
            match_filter(&range_expr).as_deref(),
            Some("score_rule:{0 TO *}")
        );

        // 2. Casted literal: col = CAST('10.0.0.1' as varchar)
        let host_col = Expr::Column(Column::new_unqualified("host"));
        let cast_lit = Expr::Cast(Cast {
            expr: Box::new(Expr::Literal(
                ScalarValue::Utf8(Some("10.0.0.1".into())),
                None,
            )),
            data_type: DataType::Utf8,
        });
        let eq_expr = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(host_col),
            op: Operator::Eq,
            right: Box::new(cast_lit),
        });
        assert_eq!(match_filter(&eq_expr).as_deref(), Some("host:\"10.0.0.1\""));

        // 3. Decimal range bounds formatting: col >= 1.25
        let val_col = Expr::Column(Column::new_unqualified("val"));
        let dec_lit_2 = Expr::Literal(ScalarValue::Decimal128(Some(125), 10, 2), None);
        let range_expr_2 = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(val_col),
            op: Operator::GtEq,
            right: Box::new(dec_lit_2),
        });
        assert_eq!(
            match_filter(&range_expr_2).as_deref(),
            Some("val:[1.25 TO *}")
        );
    }

    // ---- TBD-31 #5 / #6 helper contracts ----
    // The end-to-end regression tests (mock Quickwit, real SQL, request-body
    // and row assertions) are `index_provider::tests::tbd31_*` and
    // `tests/raw_pushdown.rs`'s `tbd31_*`; these pin the helpers' own rules.

    /// A `qw_raw` provider schema over a `flows_idx`-shaped index: sampled dotted
    /// columns (real Quickwit paths, typed from sampled values), hint columns
    /// named after the leaf (`i`, `t`; always Utf8), and the synthetic
    /// `timestamp` column.
    fn flows_idx_like_schema() -> datafusion::arrow::datatypes::Schema {
        use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
        let ts = DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()));
        Schema::new(vec![
            Field::new("span_start_timestamp_nanos", ts.clone(), true),
            Field::new("span_attributes", DataType::Utf8, true),
            Field::new("span_attributes.i", DataType::Utf8, true),
            Field::new("span_attributes.t", DataType::Int64, true),
            Field::new("i", DataType::Utf8, true),
            Field::new("t", DataType::Utf8, true),
            Field::new("timestamp", ts, true),
        ])
    }

    fn flows_idx_paths() -> std::collections::HashMap<String, String> {
        [
            ("i", "span_attributes.i"),
            ("t", "span_attributes.t"),
            ("timestamp", "span_start_timestamp_nanos"),
        ]
        .into_iter()
        .map(|(a, p)| (a.to_string(), p.to_string()))
        .collect()
    }

    /// Rewrites one filter the way both scans do, then renders the Quickwit
    /// query; `None` = the filter is not pushed at all.
    fn pushed(filter: &Expr) -> Option<String> {
        rewrite_filter_for_quickwit(filter, &flows_idx_paths(), &flows_idx_like_schema())
            .map(|f| augment_query_with_filters("*", &[f]))
    }

    #[test]
    fn tbd31_6_rewrite_maps_hint_aliases_and_timestamp_to_real_paths() {
        assert_eq!(
            pushed(&col_eq_lit("i", ScalarValue::Utf8(Some("10.0.0.1".into())))).as_deref(),
            Some(r#"span_attributes.i:"10.0.0.1""#)
        );
        assert_eq!(
            pushed(&col_like_prefix("i", "10.3%")).as_deref(),
            Some("span_attributes.i:10.3*")
        );
        assert_eq!(
            pushed(&col_op_lit(
                "timestamp",
                Operator::GtEq,
                ScalarValue::TimestampNanosecond(
                    Some(1_790_762_880_000_000_000),
                    Some("UTC".into())
                ),
            ))
            .as_deref(),
            Some("span_start_timestamp_nanos:[1790762880 TO *}")
        );
        // Columns already named after their real path are left alone.
        assert_eq!(
            pushed(&col_like_prefix("span_attributes.i", "10.3%")).as_deref(),
            Some("span_attributes.i:10.3*")
        );
    }

    #[test]
    fn tbd31_6_rewrite_refuses_like_on_non_text_or_unknown_real_field() {
        // Hint column `t` is Utf8 in SQL, but its real field is numeric.
        assert_eq!(pushed(&col_like_prefix("t", "44%")), None);
        // Directly on the numeric dotted column.
        assert_eq!(pushed(&col_like_prefix("span_attributes.t", "44%")), None);
        // Real field type unknown (not in the schema): stay conservative.
        assert_eq!(pushed(&col_like_prefix("span_attributes.zz", "a%")), None);
        // A LIKE inside an OR taints the whole OR, which is then not pushed.
        let or_expr = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(col_eq_lit("i", ScalarValue::Utf8(Some("10.0.0.1".into())))),
            op: Operator::Or,
            right: Box::new(col_like_prefix("t", "44%")),
        });
        assert_eq!(pushed(&or_expr), None);
        // Non-LIKE comparisons on the numeric field are still pushed.
        assert_eq!(
            pushed(&col_op_lit(
                "span_attributes.t",
                Operator::Gt,
                ScalarValue::Int64(Some(400))
            ))
            .as_deref(),
            Some("span_attributes.t:{400 TO *}")
        );
    }

    #[test]
    fn tbd31_5_dotted_flatten_spec_covers_projected_dotted_columns_only() {
        let schema = flows_idx_like_schema();
        let spec =
            |projection: Option<Vec<usize>>| dotted_flatten_spec(&schema, projection.as_ref(), &[]);
        let entry = |c: &str| {
            (
                "span_attributes".to_string(),
                c.to_string(),
                format!("span_attributes.{c}"),
            )
        };

        // No projection: every dotted column; non-dotted columns (including
        // the `span_attributes` parent, hint columns, `timestamp`) are skipped.
        assert_eq!(spec(None), vec![entry("i"), entry("t")]);
        // Only projected dotted columns, in projection order.
        assert_eq!(spec(Some(vec![3, 0, 4])), vec![entry("t")]);
        assert_eq!(
            spec(Some(vec![4, 5, 6])),
            Vec::<(String, String, String)>::new()
        );
    }

    // ── Jinja-style `{% if %}` conditionals in Quickwit query strings ─────
    //
    // `evaluate_jinja_conditionals` had no tests. The first block pins its
    // canonical behaviour; the second guards a TBD-39-class crash: the tag
    // condition was cut out with fixed byte offsets (`tag[9..tag.len() - 2]`),
    // which panics (inverted range, or inside a multi-byte char) on a
    // malformed tag such as `{%elseif%}`. The release profile is
    // `panic = "abort"`, so one `qw_raw(...)` query string killed the process.

    #[test]
    fn jinja_true_if_branch_is_selected() {
        let q = "proto:tcp {% if a == a %}x:1{% else %}y:2{% endif %}";
        assert_eq!(evaluate_jinja_conditionals(q), "proto:tcp x:1");
    }

    #[test]
    fn jinja_false_if_falls_through_to_else() {
        let q = "{% if a == b %}x{% else %}y{% endif %}";
        assert_eq!(evaluate_jinja_conditionals(q), "y");
    }

    #[test]
    fn jinja_elseif_chain_picks_first_true_branch() {
        let q = "{% if a == b %}f:1{% elseif a == a %}g:2{% else %}h:3{% endif %}";
        assert_eq!(evaluate_jinja_conditionals(q), "g:2");
        let q = "{% if a != b %}f:1{% elseif a == a %}g:2{% else %}h:3{% endif %}";
        assert_eq!(evaluate_jinja_conditionals(q), "f:1");
    }

    #[test]
    fn jinja_quotes_around_operands_are_ignored() {
        let q = "{% if 'ingress' == \"ingress\" %}ok{% endif %}";
        assert_eq!(evaluate_jinja_conditionals(q), "ok");
    }

    #[test]
    fn jinja_condition_without_operator_selects_nothing() {
        assert_eq!(evaluate_jinja_conditionals("{% if flag %}x{% endif %}"), "");
    }

    #[test]
    fn jinja_text_without_conditionals_is_borrowed_unchanged() {
        let q = "a:b AND c:d";
        assert!(matches!(
            evaluate_jinja_conditionals(q),
            std::borrow::Cow::Borrowed("a:b AND c:d")
        ));
    }

    /// `{%elseif%}`: `tag[9..tag.len() - 2]` was the inverted range `9..8`.
    #[test]
    fn jinja_elseif_tag_without_condition_does_not_panic() {
        let q = "{% if a == a %}x{%elseif%}y{% endif %}";
        assert_eq!(evaluate_jinja_conditionals(q), "x");
        let q = "{% if a != a %}x{%elseif%}y{% endif %}";
        assert_eq!(evaluate_jinja_conditionals(q), "");
    }

    // Branch conditions are evaluated in order and evaluation stops at the
    // first true one, so a malformed tag only gets parsed when every branch
    // before it is false: the first branch below is deliberately false.

    /// `{%if%}`: `tag[5..tag.len() - 2]` was the inverted range `5..4`.
    #[test]
    fn jinja_if_tag_without_condition_does_not_panic() {
        let q = "{% if a != a %}x{%if%}y{% endif %}";
        assert_eq!(evaluate_jinja_conditionals(q), "");
    }

    /// `{%ifö%}`: the fixed offset 5 lands inside the 2-byte `ö`.
    #[test]
    fn jinja_tag_with_multibyte_char_after_keyword_does_not_panic() {
        let q = "{% if a != a %}x{%ifö%}y{% endif %}";
        assert_eq!(evaluate_jinja_conditionals(q), "");
    }

    /// Property sweep over the query-string cleaners: inserting a multi-byte
    /// character, or deleting a short span (which breaks tags and brackets in
    /// every way), anywhere in a seed must never panic.
    #[test]
    fn query_cleaners_never_panic_on_mutated_inputs() {
        const SEEDS: &[&str] = &[
            "proto:tcp {% if a == a %}x:1{% else %}y:2{% endif %}",
            // False first branch + compact later tags: deleting " a == a"
            // leaves `{%elseif%}`, which is only parsed past a false branch.
            "{% if a == b %}f:1{%elseif a == a%}g:2{%else%}h:3{% endif %} AND z:",
            "host IN [a|b] AND c: AND (d:)",
            "span_attributes.h:x OR span_attributes.p: AND (q:  )",
            "{% if '${direction}' == 'ingress' %}span_attributes.m_site_id:abc{% elseif '${direction}' == 'egress' %}span_attributes.h:abc{% endif %}",
        ];
        let mut panicked: Vec<String> = Vec::new();
        for seed in SEEDS {
            let boundaries: Vec<usize> = seed
                .char_indices()
                .map(|(i, _)| i)
                .chain(std::iter::once(seed.len()))
                .collect();
            let mut mutants = vec![(*seed).to_string()];
            for &at in &boundaries {
                for ins in ["ö", "日", "😀"] {
                    mutants.push(format!("{}{}{}", &seed[..at], ins, &seed[at..]));
                }
            }
            for (n, &from) in boundaries.iter().enumerate() {
                for &to in boundaries.iter().skip(n + 1).take(12) {
                    mutants.push(format!("{}{}", &seed[..from], &seed[to..]));
                }
            }
            for m in mutants {
                let outcome = std::panic::catch_unwind(|| {
                    let _ = clean_empty_query_fields(&m).len();
                    let _ = augment_query_with_filters(&m, &[]).len();
                });
                if outcome.is_err() {
                    panicked.push(m);
                }
            }
        }
        assert!(
            panicked.is_empty(),
            "{} inputs panicked, first few: {:#?}",
            panicked.len(),
            &panicked[..panicked.len().min(5)]
        );
    }

    // ── TBD-38 #1/#18, Q01: truncation signal on the `qw_raw` path ──

    fn raw_client(url: &str) -> Arc<QuickwitClient> {
        Arc::new(
            QuickwitClient::new(
                url,
                std::time::Duration::from_secs(5),
                std::time::Duration::from_secs(10),
                None,
                0,
                crate::client::CacheBackendKind::Moka,
            )
            .unwrap(),
        )
    }

    /// `qw_raw('raw_idx', '*', max_hits, 0, 2000000000)` provider over `(ts, host)`.
    fn raw_provider(client: Arc<QuickwitClient>, index: &str, max_hits: u64) -> QwRawProvider {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        let schema = Arc::new(Schema::new(vec![
            Field::new("ts", DataType::Utf8, true),
            Field::new("host", DataType::Utf8, true),
        ]));
        QwRawProvider::new(
            client,
            index.to_string(),
            "*".to_string(),
            max_hits,
            0,
            2_000_000_000,
            false,
            false,
            schema,
            Vec::new(),
            None,
            None,
        )
    }

    fn raw_hits_body(num_hits: u64, n_hits: usize) -> String {
        let hits: Vec<serde_json::Value> = (0..n_hits)
            .map(|i| serde_json::json!({"ts": format!("t{i}"), "host": format!("h{i}")}))
            .collect();
        serde_json::json!({"num_hits": num_hits, "elapsed_time_micros": 1, "hits": hits})
            .to_string()
    }

    #[tokio::test]
    async fn q01_raw_truncation_warns_and_counts() {
        let mut server = mockito::Server::new_async().await;
        let _search = server
            .mock("POST", "/api/v1/raw_idx/search")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(raw_hits_body(50_000, 3))
            .create_async()
            .await;
        let provider = raw_provider(raw_client(&server.url()), "raw_idx", 3);
        let ctx = datafusion::prelude::SessionContext::new();
        let before = crate::client::quality_counters().truncated_raw_scans;

        let capture = crate::test_support::WarnCapture::start();
        provider.scan(&ctx.state(), None, &[], None).await.unwrap();
        let warns = capture.matching("truncated");
        drop(capture);

        assert_eq!(warns.len(), 1, "{warns:?}");
        for needle in [
            "index=\"raw_idx\"",
            "path=\"qw_raw\"",
            "num_hits=50000",
            "returned=3",
            "max_hits=3",
        ] {
            assert!(
                warns[0].contains(needle),
                "missing `{needle}` in {}",
                warns[0]
            );
        }
        let after = crate::client::quality_counters().truncated_raw_scans;
        assert!(after > before, "counter: before={before} after={after}");
    }

    #[tokio::test]
    async fn q01_raw_no_warn_when_every_hit_is_returned_or_limit_satisfied() {
        let mut server = mockito::Server::new_async().await;
        let _full = server
            .mock("POST", "/api/v1/raw_full/search")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(raw_hits_body(3, 3))
            .create_async()
            .await;
        let _capped = server
            .mock("POST", "/api/v1/raw_lim/search")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(raw_hits_body(50_000, 3))
            .create_async()
            .await;
        let client = raw_client(&server.url());
        let ctx = datafusion::prelude::SessionContext::new();

        let capture = crate::test_support::WarnCapture::start();
        raw_provider(client.clone(), "raw_full", 1000)
            .scan(&ctx.state(), None, &[], None)
            .await
            .unwrap();
        raw_provider(client, "raw_lim", 3)
            .scan(&ctx.state(), None, &[], Some(2))
            .await
            .unwrap();
        assert!(capture.matching("truncated").is_empty());
    }

    /// grok #22 (provider level): a provider built with an aggs string that
    /// is not JSON errors instead of silently sending no aggs (no request).
    #[tokio::test]
    async fn grok22_scan_with_unparseable_aggs_errors() {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        let mut server = mockito::Server::new_async().await;
        let search = server
            .mock("POST", "/api/v1/agg_bad/search")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(raw_hits_body(1, 1))
            .expect(0)
            .create_async()
            .await;
        let schema = Arc::new(Schema::new(vec![Field::new("host", DataType::Utf8, true)]));
        let provider = QwRawProvider::new(
            raw_client(&server.url()),
            "agg_bad".into(),
            "*".into(),
            10,
            0,
            100,
            false,
            false,
            schema,
            Vec::new(),
            Some(r#"{"h":{"terms":{"field":*"host"}}}"#.to_string()),
            None,
        );
        let ctx = datafusion::prelude::SessionContext::new();
        let err = provider
            .scan(&ctx.state(), None, &[], None)
            .await
            .expect_err("bad aggs");
        assert!(err.to_string().contains("aggs"), "{err}");
        search.assert_async().await;
    }
}
