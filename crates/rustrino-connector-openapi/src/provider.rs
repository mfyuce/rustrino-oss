//! V2-b/c: path-param ve query-param'lı GET endpoint için lazy
//! [`TableProvider`].
//!
//! - Schema: [`schema_parser::parse_response_fields`]'tan türetilir
//!   (register sırasında bir kez). Path-param'lı endpoint'lerde
//!   register-time probe fetch yapılamadığı için spec şart.
//! - `supports_filters_pushdown`:
//!   - Path-param + `Eq` → `Exact` (URL'e tüketilir; downstream görmesin).
//!   - Query-param + `Eq` veya `IN (...)` → `Inexact` (server best-effort,
//!     downstream re-apply güvenli kalsın). `IN` OpenAPI 3 `style=form,
//!     explode=true` paritesinde repeated-key encoding ile gönderilir
//!     (`?status=open&status=closed`).
//!   - Diğer filter'lar `Inexact` (downstream'de uygulanır).
//! - `scan`:
//!   - Tüm required path-param'lar filter'lardan eşleşmiş mi → eksikse
//!     `Plan` error. URL template `{name}` doldurulur.
//!   - Tüm required query-param'lar eşleşmiş mi → eksikse `Plan` error.
//!   - Optional query-param eşleşmiş ise query string'e eklenir; yoksa
//!     atlanır.
//!   - HTTP GET → `json_to_record_batch` → `MemTable` üzerinden
//!     `ExecutionPlan`.

use std::any::Any;
use std::sync::Arc;

use std::collections::BTreeMap;

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::json::ArrayWriter;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{ScalarValue, SchemaExt};
use datafusion::datasource::sink::{DataSink, DataSinkExec};
use datafusion::datasource::{MemTable, TableType};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{Expr, Operator, TableProviderFilterPushDown};
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, SendableRecordBatchStream,
};
use futures::StreamExt;
use serde::Deserialize;
use serde_json::Value;

use rustrino_core::align_batch_to_schema;

use crate::client::{OpenApiClient, WriteMethod};
use crate::flatten::json_to_record_batch_multi;
use crate::pagination::{fetch_all_pages, PaginationConfig};
use crate::spec::EndpointParam;

/// R08g: range pushdown — bir kolonun karşılaştırma sınırlarını (`>=` `<=`
/// `>` `<`) hangi query-param adına map'leyeceğini söyleyen config.
///
/// OpenAPI'da range için standart yok (örn `?created_from=…&created_to=…`
/// vs `?min_price=…`), bu yüzden eşleme **explicit** verilir. Sadece
/// map'lenen sınırlar gönderilir; map'lenmeyen op'lar downstream'de
/// uygulanır (Inexact pushdown).
///
/// ```json
/// "range_params": {
///   "created": { "gte": "created_from", "lte": "created_to" },
///   "price":   { "gt":  "min_price",    "lt":  "max_price" }
/// }
/// ```
#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
pub struct RangeParams(pub BTreeMap<String, RangeBounds>);

impl RangeParams {
    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// Bir kolon için sınır→param-adı eşlemesi. Verilmeyen sınır `None` →
/// o op için pushdown yapılmaz.
#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
pub struct RangeBounds {
    #[serde(default)]
    pub gte: Option<String>,
    #[serde(default)]
    pub lte: Option<String>,
    #[serde(default)]
    pub gt: Option<String>,
    #[serde(default)]
    pub lt: Option<String>,
}

impl RangeBounds {
    fn param_for(&self, op: RangeOp) -> Option<&str> {
        match op {
            RangeOp::Gt => self.gt.as_deref(),
            RangeOp::GtEq => self.gte.as_deref(),
            RangeOp::Lt => self.lt.as_deref(),
            RangeOp::LtEq => self.lte.as_deref(),
        }
    }
}

/// Range karşılaştırma operatörü (kolon-perspektifinden normalize edilmiş).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RangeOp {
    Gt,
    GtEq,
    Lt,
    LtEq,
}

#[derive(Debug)]
pub struct OpenApiTableProvider {
    client: Arc<OpenApiClient>,
    /// HTTP path template (`/users/{id}`). Base_url'a göre rölatif.
    http_path: String,
    /// Spec'ten türetilmiş Arrow schema — `TableProvider::schema()` bunu döndürür.
    schema: SchemaRef,
    path_params: Vec<EndpointParam>,
    query_params: Vec<EndpointParam>,
    /// V2 hardening: declared schema'ya cast sırasında parse fail değerin
    /// null'a düşmesi (false, default) yerine error olarak bubble up
    /// etmesi (true). API drift fail-fast.
    strict_cast: bool,
    /// R08f: tanımlıysa `scan` tüm sayfaları getirip birleştirir; yoksa
    /// tek istek.
    pagination: Option<PaginationConfig>,
    /// R08g: kolon range sınırlarını query-param'a map'leyen config (boş
    /// olabilir). `WHERE col >= x` → `?<mapped>=x`.
    range_params: RangeParams,
    /// R08h: bu tablo yazmaya izin veriyor mu (default false). false iken
    /// tüm yazma metodları (`insert_into`/`delete_from`/`update`) plan-time
    /// hata verir (salt-okunur).
    writable: bool,
    /// R08h-2: izin verilen HTTP yazma metodları allowlist'i (default
    /// `[Post]`). `INSERT`→POST, `DELETE`→DELETE, `UPDATE`→PUT yalnızca
    /// karşılığı listede ise çalışır; değilse plan-time hata (her verb ayrı
    /// opt-in). `writable=false` ise allowlist'in önemi yok (hepsi reddedilir).
    write_methods: Vec<WriteMethod>,
}

impl OpenApiTableProvider {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        client: Arc<OpenApiClient>,
        http_path: String,
        schema: SchemaRef,
        path_params: Vec<EndpointParam>,
        query_params: Vec<EndpointParam>,
        strict_cast: bool,
        pagination: Option<PaginationConfig>,
        range_params: RangeParams,
        writable: bool,
        write_methods: Vec<WriteMethod>,
    ) -> Self {
        Self {
            client,
            http_path,
            schema,
            path_params,
            query_params,
            strict_cast,
            pagination,
            range_params,
            writable,
            write_methods,
        }
    }

    /// R08h/R08h-2 ortak yazma guard'ı: salt-okunur değil mi, metod
    /// allowlist'te mi, global kill-switch açık mı, path-param'sız mı.
    /// Geçerse `Ok(())`, değilse uygun plan-time hata.
    fn write_guard(&self, method: WriteMethod, op_label: &str) -> DfResult<()> {
        if !self.writable {
            return Err(DataFusionError::Plan(format!(
                "openapi `{}`: tablo salt-okunur (connector config'de `writable: true` değil)",
                self.http_path
            )));
        }
        if !self.write_methods.contains(&method) {
            return Err(DataFusionError::Plan(format!(
                "openapi `{}`: {op_label} için {method:?} `write_methods` allowlist'inde yok",
                self.http_path
            )));
        }
        if !writes_globally_enabled() {
            return Err(DataFusionError::Plan(format!(
                "openapi `{}`: yazma global olarak kapalı — `RUSTRINO_ALLOW_WRITES=1` set edilmeli",
                self.http_path
            )));
        }
        if !self.path_params.is_empty() {
            return Err(DataFusionError::NotImplemented(format!(
                "openapi `{}`: path-param'lı endpoint'e {op_label} desteklenmiyor",
                self.http_path
            )));
        }
        Ok(())
    }

    /// R08h-2: tek satırlık `count: UInt64` sonuç planı (DELETE/UPDATE
    /// rows-affected için). MemTable scan yoluyla — DataFusion DML
    /// `DmlResultExec` muadili, ekstra ExecutionPlan port'u olmadan.
    async fn count_plan(
        &self,
        state: &dyn Session,
        count: u64,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        use datafusion::arrow::array::UInt64Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::record_batch::RecordBatch;

        let schema = Arc::new(Schema::new(vec![Field::new(
            "count",
            DataType::UInt64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(UInt64Array::from(vec![count]))],
        )?;
        let mem = MemTable::try_new(schema, vec![vec![batch]])?;
        mem.scan(state, None, &[], None).await
    }

    /// Filter listesinden path-param eq değerlerini çıkar; tüm required
    /// path-param'lar dolmuş mu kontrol et. `IN` path-param'a uygulanmaz
    /// (path tek değer alır).
    fn fill_path(&self, filters: &[Expr]) -> DfResult<String> {
        let mut bindings: Vec<(String, String)> = Vec::with_capacity(self.path_params.len());
        for f in filters {
            if let Some((col, lit)) = match_eq_literal(f) {
                if self.path_params.iter().any(|p| p.name == col) {
                    bindings.push((col, scalar_to_url_segment(&lit)));
                }
            }
        }
        let mut url = self.http_path.clone();
        for p in &self.path_params {
            let v = bindings
                .iter()
                .find(|(k, _)| k == &p.name)
                .map(|(_, v)| v.clone())
                .ok_or_else(|| {
                    DataFusionError::Plan(format!(
                        "openapi `{}`: required path param `{}` için WHERE eq filtresi yok",
                        self.http_path, p.name
                    ))
                })?;
            url = url.replace(&format!("{{{}}}", p.name), &v);
        }
        Ok(url)
    }

    /// Filter listesinden query-param eq + `IN` değerlerini çıkar, query
    /// string inşa et. Required query-param eksikse `Plan` error.
    /// `IN (...)` OpenAPI 3 `form/explode=true` paritesinde repeated-key
    /// encoding ile gönderilir.
    fn build_query_string(&self, filters: &[Expr]) -> DfResult<Option<String>> {
        if self.query_params.is_empty() && self.range_params.is_empty() {
            return Ok(None);
        }
        let mut bindings: Vec<(String, Vec<String>)> = Vec::new();
        for f in filters {
            match match_filter(f) {
                Some(FilterMatch::Eq(col, lit)) => {
                    if self.query_params.iter().any(|p| p.name == col) {
                        bindings.push((col, vec![scalar_to_url_segment(&lit)]));
                    }
                }
                Some(FilterMatch::InList(col, lits)) => {
                    if self.query_params.iter().any(|p| p.name == col) {
                        bindings.push((col, lits.iter().map(scalar_to_url_segment).collect()));
                    }
                }
                // Range'ler ayrı ele alınır (aşağıda); query_params loop'una girmez.
                Some(FilterMatch::Range(..)) | None => {}
            }
        }
        let mut parts: Vec<String> = Vec::new();
        for p in &self.query_params {
            match bindings.iter().find(|(k, _)| k == &p.name) {
                Some((_, vs)) => {
                    for v in vs {
                        parts.push(format!("{}={}", p.name, v));
                    }
                }
                None if p.required => {
                    return Err(DataFusionError::Plan(format!(
                        "openapi `{}`: required query param `{}` için WHERE eq filtresi yok",
                        self.http_path, p.name
                    )));
                }
                None => {} // optional + missing → atla
            }
        }
        // R08g: range filtreleri (`col >=/<=/>/< lit`) → map'lenmiş query
        // param'lar. Map'te olmayan kolon ya da op atlanır (downstream
        // re-apply güvenli).
        for f in filters {
            if let Some(FilterMatch::Range(col, op, lit)) = match_filter(f) {
                if let Some(bounds) = self.range_params.0.get(&col) {
                    if let Some(param) = bounds.param_for(op) {
                        parts.push(format!("{}={}", param, scalar_to_url_segment(&lit)));
                    }
                }
            }
        }
        Ok(if parts.is_empty() {
            None
        } else {
            Some(parts.join("&"))
        })
    }
}

/// `<col> = <literal>` pattern'i tanınır (literal sol/sağ yer değiştirmiş
/// hali de OK).
fn match_eq_literal(expr: &Expr) -> Option<(String, ScalarValue)> {
    match expr {
        Expr::BinaryExpr(b) if b.op == Operator::Eq => match (&*b.left, &*b.right) {
            (Expr::Column(c), Expr::Literal(s, _)) => Some((c.name.clone(), s.clone())),
            (Expr::Literal(s, _), Expr::Column(c)) => Some((c.name.clone(), s.clone())),
            _ => None,
        },
        _ => None,
    }
}

#[derive(Debug)]
enum FilterMatch {
    Eq(String, ScalarValue),
    InList(String, Vec<ScalarValue>),
    /// R08g: `<col> >=/<=/>/< <lit>` (kolon-perspektifinden normalize).
    Range(String, RangeOp, ScalarValue),
}

/// `<col> >= <lit>` vb. range pattern'i tanı. Literal sol tarafta ise
/// operatör ters çevrilir (`5 < col` → `col > 5`).
fn match_range_literal(expr: &Expr) -> Option<(String, RangeOp, ScalarValue)> {
    let Expr::BinaryExpr(b) = expr else {
        return None;
    };
    // (kolon solda op, kolon sağda — yani literal solda — op).
    let (normal, flipped) = match b.op {
        Operator::Gt => (RangeOp::Gt, RangeOp::Lt),
        Operator::GtEq => (RangeOp::GtEq, RangeOp::LtEq),
        Operator::Lt => (RangeOp::Lt, RangeOp::Gt),
        Operator::LtEq => (RangeOp::LtEq, RangeOp::GtEq),
        _ => return None,
    };
    match (&*b.left, &*b.right) {
        (Expr::Column(c), Expr::Literal(s, _)) => Some((c.name.clone(), normal, s.clone())),
        (Expr::Literal(s, _), Expr::Column(c)) => Some((c.name.clone(), flipped, s.clone())),
        _ => None,
    }
}

/// `<col> = <lit>`, `<col> IN (<lit>, ...)` (negated olmayan) veya
/// `<col> >=/<=/>/< <lit>` pattern'lerini ortak bir enum'a çıkarır.
/// DataFusion küçük `IN` listelerini `Or` zincirine dönüştürdüğü için
/// aynı kolon üzerinde `OR`-of-`Eq` deseni de `InList` olarak yakalanır.
fn match_filter(expr: &Expr) -> Option<FilterMatch> {
    if let Some((col, lit)) = match_eq_literal(expr) {
        return Some(FilterMatch::Eq(col, lit));
    }
    if let Some((col, op, lit)) = match_range_literal(expr) {
        return Some(FilterMatch::Range(col, op, lit));
    }
    if let Expr::InList(in_list) = expr {
        if in_list.negated || in_list.list.is_empty() {
            return None;
        }
        let col = match in_list.expr.as_ref() {
            Expr::Column(c) => c.name.clone(),
            _ => return None,
        };
        let mut values = Vec::with_capacity(in_list.list.len());
        for item in &in_list.list {
            match item {
                Expr::Literal(s, _) => values.push(s.clone()),
                _ => return None,
            }
        }
        return Some(FilterMatch::InList(col, values));
    }
    if let Some((col, values)) = match_or_chain_of_eq(expr) {
        return Some(FilterMatch::InList(col, values));
    }
    None
}

/// Aynı kolon üzerinde `OR`-of-`Eq` zincirini `(col, [lit, lit, ...])`
/// olarak topla. Farklı kolon ya da non-eq alt-ifade görürse `None`.
fn match_or_chain_of_eq(expr: &Expr) -> Option<(String, Vec<ScalarValue>)> {
    fn walk(e: &Expr, col: &mut Option<String>, vs: &mut Vec<ScalarValue>) -> bool {
        if let Expr::BinaryExpr(b) = e {
            if b.op == Operator::Or {
                return walk(&b.left, col, vs) && walk(&b.right, col, vs);
            }
        }
        match match_eq_literal(e) {
            Some((c, lit)) => match col {
                Some(existing) if existing == &c => {
                    vs.push(lit);
                    true
                }
                Some(_) => false,
                None => {
                    *col = Some(c);
                    vs.push(lit);
                    true
                }
            },
            None => false,
        }
    }
    let mut col = None;
    let mut vs = Vec::new();
    if walk(expr, &mut col, &mut vs) && vs.len() >= 2 {
        col.map(|c| (c, vs))
    } else {
        None
    }
}

/// `ScalarValue` → URL-safe segment. RFC 3986 percent-encode (`urlencoding`
/// crate; unreserved alfa-numerik + `-`, `_`, `.`, `~` kalır, geri kalan
/// `%XX` formatında). Path-segment ve query-value için aynı encoding
/// kullanılır — query'de `&` `=` `?` `#` ve path'te `/` özel karakterler
/// güvenli kaçırılır.
fn scalar_to_url_segment(s: &ScalarValue) -> String {
    let raw = match s {
        ScalarValue::Utf8(Some(v)) | ScalarValue::LargeUtf8(Some(v)) => v.clone(),
        other => other.to_string(),
    };
    urlencoding::encode(&raw).into_owned()
}

/// R08h-2: `ScalarValue` → `serde_json::Value` (UPDATE SET gövdesi için).
/// String → JSON string; sayısal → JSON number (parse edilebilirse), bool →
/// JSON bool, NULL → JSON null; geri kalan → string. Typed body üretir
/// (`{"qty": 5}` , `"5"` değil).
fn scalar_to_json(s: &ScalarValue) -> Value {
    use serde_json::Number;
    match s {
        ScalarValue::Null => Value::Null,
        ScalarValue::Utf8(Some(v)) | ScalarValue::LargeUtf8(Some(v)) => Value::String(v.clone()),
        ScalarValue::Boolean(Some(b)) => Value::Bool(*b),
        ScalarValue::Int8(Some(_))
        | ScalarValue::Int16(Some(_))
        | ScalarValue::Int32(Some(_))
        | ScalarValue::Int64(Some(_))
        | ScalarValue::UInt8(Some(_))
        | ScalarValue::UInt16(Some(_))
        | ScalarValue::UInt32(Some(_))
        | ScalarValue::UInt64(Some(_)) => s
            .to_string()
            .parse::<i64>()
            .map(Value::from)
            .unwrap_or_else(|_| Value::String(s.to_string())),
        ScalarValue::Float32(Some(_)) | ScalarValue::Float64(Some(_)) => s
            .to_string()
            .parse::<f64>()
            .ok()
            .and_then(Number::from_f64)
            .map(Value::Number)
            .unwrap_or_else(|| Value::String(s.to_string())),
        // NULL-içeren tipli variant'lar ve geri kalan → null/string.
        other if other.is_null() => Value::Null,
        other => Value::String(other.to_string()),
    }
}

#[async_trait]
impl TableProvider for OpenApiTableProvider {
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
            .map(|f| match match_filter(f) {
                Some(FilterMatch::Eq(col, _)) if self.path_params.iter().any(|p| p.name == col) => {
                    // Path-param Eq: URL'e tüketildi → downstream görmesin.
                    TableProviderFilterPushDown::Exact
                }
                Some(FilterMatch::Eq(col, _))
                    if self.query_params.iter().any(|p| p.name == col) =>
                {
                    // Query-param Eq: server best-effort, downstream re-apply
                    // güvenli kalsın.
                    TableProviderFilterPushDown::Inexact
                }
                Some(FilterMatch::InList(col, _))
                    if self.query_params.iter().any(|p| p.name == col) =>
                {
                    // Query-param IN: repeated-key encoding ile gönderilir;
                    // server best-effort, downstream re-apply güvenli.
                    TableProviderFilterPushDown::Inexact
                }
                Some(FilterMatch::Range(col, op, _))
                    if self
                        .range_params
                        .0
                        .get(&col)
                        .map(|b| b.param_for(op).is_some())
                        .unwrap_or(false) =>
                {
                    // R08g: map'lenmiş range sınırı server'a gönderilir;
                    // best-effort → Inexact (downstream re-apply güvenli).
                    TableProviderFilterPushDown::Inexact
                }
                _ => TableProviderFilterPushDown::Inexact,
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
        let url_path = self.fill_path(filters)?;
        let query = self.build_query_string(filters)?;
        let pages = fetch_all_pages(
            &self.client,
            &url_path,
            query.as_deref(),
            self.pagination.as_ref(),
        )
        .await
        .map_err(|e| DataFusionError::External(e.into()))?;
        let batch =
            json_to_record_batch_multi(&pages).map_err(|e| DataFusionError::External(e.into()))?;
        // V2 hardening: runtime batch'i declared schema'ya align et —
        // eksik kolon → null, fazla kolon → drop, tip uyuşmaz → cast.
        // Bu olmadan declared schema (TableProvider::schema()) ile
        // physical scan output'u arasında nullability/sıra/tip mismatch
        // DataFusion `Internal` hatasına yol açıyor.
        let aligned = align_batch_to_schema(&batch, self.schema.clone(), self.strict_cast)
            .map_err(|e| DataFusionError::External(e.into()))?;
        let mem = MemTable::try_new(aligned.schema(), vec![vec![aligned]])?;
        mem.scan(state, projection, filters, limit).await
    }

    /// R08h: `INSERT INTO <catalog>.default.<table> ...` → her input satırı
    /// JSON nesnesine serialize edilip `POST <http_path>` ile gönderilir.
    /// Guard'lar `write_guard(Post, ...)`'ta (writable + allowlist + kill-switch
    /// + path-param). Ek: yalnızca `Append` (overwrite yok).
    async fn insert_into(
        &self,
        _state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        insert_op: InsertOp,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        self.write_guard(WriteMethod::Post, "INSERT")?;
        if insert_op != InsertOp::Append {
            return Err(DataFusionError::NotImplemented(format!(
                "openapi `{}`: {insert_op} desteklenmiyor (yalnızca INSERT INTO / Append)",
                self.http_path
            )));
        }
        // Declared schema ↔ input schema isim/tip uyumu (MemTable paritesi).
        // `SchemaExt` trait'i arrow `Schema`'ya bu helper'ı ekler.
        self.schema
            .logically_equivalent_names_and_types(&input.schema())?;

        let sink = Arc::new(OpenApiDataSink {
            client: self.client.clone(),
            http_path: self.http_path.clone(),
            schema: self.schema.clone(),
        });
        Ok(Arc::new(DataSinkExec::new(input, sink, None)))
    }

    /// R08h-2: `DELETE FROM <table> [WHERE ...]` → `DELETE <http_path>?<query>`.
    /// WHERE filtreleri query-param'a map'lenir (R08g/query-param mantığı);
    /// boş filter = tüm kaynak (sunucu semantiğine bağlı). Tek `count` satırı
    /// döner (kaç istek yapıldı). Guard'lar `write_guard(Delete, ...)`.
    async fn delete_from(
        &self,
        state: &dyn Session,
        filters: Vec<Expr>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        self.write_guard(WriteMethod::Delete, "DELETE")?;
        let query = self.build_query_string(&filters)?;
        self.client
            .write_json(
                WriteMethod::Delete,
                &self.http_path,
                query.as_deref(),
                &Value::Null,
            )
            .await
            .map_err(|e| DataFusionError::External(e.into()))?;
        // HTTP DELETE satır-sayısı semantiği yok; 1 istek = count 1.
        self.count_plan(state, 1).await
    }

    /// R08h-2: `UPDATE <table> SET col=val [WHERE ...]` →
    /// `PUT <http_path>?<query>` + assignments JSON body. WHERE → query-param;
    /// SET atamaları (literal değerler) gövdeye yazılır. Tek `count` satırı.
    /// Guard'lar `write_guard(Put, ...)`. Literal-olmayan atama → hata.
    async fn update(
        &self,
        state: &dyn Session,
        assignments: Vec<(String, Expr)>,
        filters: Vec<Expr>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        self.write_guard(WriteMethod::Put, "UPDATE")?;
        // SET atamaları → JSON gövde. Yalnızca literal değerler desteklenir
        // (kolon-referanslı/ifadeli SET sunucu tarafı hesap gerektirir, kapsamda yok).
        let mut body = serde_json::Map::new();
        for (col, expr) in &assignments {
            match expr {
                Expr::Literal(sv, _) => {
                    body.insert(col.clone(), scalar_to_json(sv));
                }
                other => {
                    return Err(DataFusionError::NotImplemented(format!(
                        "openapi `{}`: UPDATE SET `{col}` literal olmayan ifade ({other:?}) desteklenmiyor",
                        self.http_path
                    )));
                }
            }
        }
        let query = self.build_query_string(&filters)?;
        self.client
            .write_json(
                WriteMethod::Put,
                &self.http_path,
                query.as_deref(),
                &Value::Object(body),
            )
            .await
            .map_err(|e| DataFusionError::External(e.into()))?;
        self.count_plan(state, 1).await
    }
}

/// R08h: salt-okunur sarmalayıcı. Eager-probe `MemTable`'ları sarar; `scan`
/// delege edilir ama `insert_into` reddedilir. Çıplak `MemTable` insert'leri
/// belleğe **kabul edip sessizce düşürürdü** (HTTP'ye gitmez, restart'ta
/// kaybolur) — bu footgun'u kapatır. Yazma istenen tablolar zaten
/// `OpenApiTableProvider` (writable) yoluna gider.
#[derive(Debug)]
pub struct ReadOnlyTable {
    inner: Arc<dyn TableProvider>,
    path: String,
}

impl ReadOnlyTable {
    pub fn new(inner: Arc<dyn TableProvider>, path: String) -> Self {
        Self { inner, path }
    }
}

#[async_trait]
impl TableProvider for ReadOnlyTable {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }
    fn table_type(&self) -> TableType {
        self.inner.table_type()
    }
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DfResult<Vec<TableProviderFilterPushDown>> {
        self.inner.supports_filters_pushdown(filters)
    }
    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        self.inner.scan(state, projection, filters, limit).await
    }
    async fn insert_into(
        &self,
        _state: &dyn Session,
        _input: Arc<dyn ExecutionPlan>,
        _insert_op: InsertOp,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        Err(DataFusionError::Plan(format!(
            "openapi `{}`: tablo salt-okunur (connector config'de `writable: true` değil)",
            self.path
        )))
    }
}

/// R08h: `RUSTRINO_ALLOW_WRITES` env truthy mu? (`1`/`true`/`yes`/`on`,
/// case-insensitive). Global yazma kill-switch — default kapalı.
fn writes_globally_enabled() -> bool {
    std::env::var("RUSTRINO_ALLOW_WRITES")
        .map(|v| {
            let v = v.trim().to_ascii_lowercase();
            v == "1" || v == "true" || v == "yes" || v == "on"
        })
        .unwrap_or(false)
}

/// R08h: `INSERT` input stream'ini HTTP POST'lara çeviren [`DataSink`].
/// Her RecordBatch satır-satır JSON nesnesine serialize edilir (arrow
/// `ArrayWriter`) ve `POST http_path` ile gönderilir. Yazılan satır sayısı
/// döner (`DataSinkExec` count batch'ine sarar).
struct OpenApiDataSink {
    client: Arc<OpenApiClient>,
    http_path: String,
    schema: SchemaRef,
}

impl std::fmt::Debug for OpenApiDataSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "OpenApiDataSink({})", self.http_path)
    }
}

impl DisplayAs for OpenApiDataSink {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "OpenApiDataSink(POST {})", self.http_path)
    }
}

#[async_trait]
impl DataSink for OpenApiDataSink {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn metrics(&self) -> Option<MetricsSet> {
        None
    }

    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    async fn write_all(
        &self,
        mut data: SendableRecordBatchStream,
        _context: &Arc<TaskContext>,
    ) -> DfResult<u64> {
        let mut written: u64 = 0;
        while let Some(batch) = data.next().await {
            let batch = batch?;
            // Batch → JSON satır dizisi (arrow ArrayWriter), her eleman bir nesne.
            let mut buf = Vec::new();
            {
                let mut writer = ArrayWriter::new(&mut buf);
                writer
                    .write(&batch)
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                writer
                    .finish()
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
            }
            let rows: Vec<Value> =
                serde_json::from_slice(&buf).map_err(|e| DataFusionError::External(Box::new(e)))?;
            for row in rows {
                self.client
                    .write_json(WriteMethod::Post, &self.http_path, None, &row)
                    .await
                    .map_err(|e| DataFusionError::External(e.into()))?;
                written += 1;
            }
        }
        Ok(written)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::logical_expr::{col, lit};

    #[test]
    fn match_filter_eq_literal() {
        let e = col("status").eq(lit("open"));
        match match_filter(&e) {
            Some(FilterMatch::Eq(c, v)) => {
                assert_eq!(c, "status");
                assert_eq!(v, ScalarValue::Utf8(Some("open".to_string())));
            }
            other => panic!("expected Eq, got {:?}", other),
        }
    }

    #[test]
    fn match_filter_in_list_via_or_chain() {
        // DataFusion küçük IN listesini OR zincirine çevirir; aynı kolon
        // üzerindeki `Or`-of-`Eq` deseni `InList` olarak yakalanmalı.
        let e = col("status")
            .eq(lit("open"))
            .or(col("status").eq(lit("closed")));
        match match_filter(&e) {
            Some(FilterMatch::InList(c, vs)) => {
                assert_eq!(c, "status");
                let strs: Vec<_> = vs
                    .iter()
                    .map(|v| match v {
                        ScalarValue::Utf8(Some(s)) => s.clone(),
                        _ => panic!("non-utf8 literal"),
                    })
                    .collect();
                assert_eq!(strs, vec!["open", "closed"]);
            }
            other => panic!("expected InList, got {:?}", other),
        }
    }

    #[test]
    fn match_filter_or_chain_different_columns_rejected() {
        // Farklı kolon üzerinde OR → InList değil (None).
        let e = col("status").eq(lit("open")).or(col("limit").eq(lit(5)));
        assert!(match_filter(&e).is_none());
    }

    #[test]
    fn match_filter_range_each_operator() {
        // R08g: kolon solda — 4 op doğrudan normalize.
        let cases = [
            (col("p").gt(lit(10)), RangeOp::Gt),
            (col("p").gt_eq(lit(10)), RangeOp::GtEq),
            (col("p").lt(lit(10)), RangeOp::Lt),
            (col("p").lt_eq(lit(10)), RangeOp::LtEq),
        ];
        for (expr, want) in cases {
            match match_filter(&expr) {
                Some(FilterMatch::Range(c, op, v)) => {
                    assert_eq!(c, "p");
                    assert_eq!(op, want);
                    assert_eq!(v, ScalarValue::Int32(Some(10)));
                }
                other => panic!("expected Range({want:?}), got {other:?}"),
            }
        }
    }

    #[test]
    fn match_filter_range_literal_on_left_flips_operator() {
        // `10 < p` → kolon-perspektifinden `p > 10`.
        let e = lit(10).lt(col("p"));
        match match_filter(&e) {
            Some(FilterMatch::Range(c, op, _)) => {
                assert_eq!(c, "p");
                assert_eq!(op, RangeOp::Gt, "literal solda → op ters çevrilir");
            }
            other => panic!("expected Range(Gt), got {other:?}"),
        }
    }

    #[test]
    fn range_bounds_param_for_maps_only_configured_bounds() {
        let b = RangeBounds {
            gte: Some("from".into()),
            lte: Some("to".into()),
            gt: None,
            lt: None,
        };
        assert_eq!(b.param_for(RangeOp::GtEq), Some("from"));
        assert_eq!(b.param_for(RangeOp::LtEq), Some("to"));
        // map'lenmemiş sınır → None (pushdown atlanır).
        assert_eq!(b.param_for(RangeOp::Gt), None);
        assert_eq!(b.param_for(RangeOp::Lt), None);
    }

    #[test]
    fn range_params_deserialize_from_json() {
        let rp: RangeParams = serde_json::from_value(serde_json::json!({
            "created": { "gte": "created_from", "lte": "created_to" },
            "price":   { "gt":  "min_price" }
        }))
        .unwrap();
        assert_eq!(rp.0["created"].gte.as_deref(), Some("created_from"));
        assert_eq!(rp.0["created"].lte.as_deref(), Some("created_to"));
        assert_eq!(rp.0["price"].gt.as_deref(), Some("min_price"));
        assert_eq!(rp.0["price"].lt, None);
    }
}
