#![allow(clippy::collapsible_else_if)]
//! AggsDslCompiler — Java `AggsDslCompiler.java`'nın Rust portu.
//!
//! Quickwit aggs için kullanıcı-dostu bir DSL'i Quickwit'in ES-uyumlu aggs
//! JSON formatına çevirir.
//!
//! ## DSL grammar
//!
//! ```text
//! [ histogram(field=, interval=, id=, min=)?,
//!   terms(field=, size=, id=, order=id:X:desc, min=)*,
//!   <metric>(field=, id=)+ ]
//!
//! <metric> = sum | avg | min | max | count
//! ```
//!
//! - Histogram en fazla bir kez. ID atanmadıysa "date" otomatik atanır.
//! - Terms n adet, nested olarak yerleştirilir. ID atanmadıysa field-name'den.
//! - Metrikler en derin level'a inject edilir. `count` → `value_count` (Quickwit).
//! - `terms.order=id:<metricId>:<dir>` ile DSL'de tanımlı bir metric'e order verilebilir
//!   (metric o terms level'ının altına otomatik kopyalanır).
//!
//! ## Java pariteli
//!
//! Bu modül Java tarafıyla **birebir output paritesi** hedefler. Test fixture
//! (`tests/golden/aggs-dsl.input.txt`) Grafana panellerinden derlenmiş 80+
//! gerçek DSL içerir; Java tarafı henüz golden output'u commit etmedi
//! (bkz. the Java Quickwit connector TODO L03), bu yüzden Rust testi
//! şu an yapısal invariant doğruluyor — birebir golden Faz 3c'de Maven driver
//! çıktısıyla.

use std::collections::{HashMap, HashSet};

use anyhow::{anyhow, Context, Result};
use datafusion::arrow::datatypes::DataType;
use serde_json::{Map, Value};

#[derive(Debug, Clone)]
struct Histogram {
    id: Option<String>,
    field: String,
    interval: String,
    min_doc_count: i64,
    missing: Option<String>,
}

#[derive(Debug, Clone)]
struct Terms {
    id: Option<String>,
    field: String,
    size: i64,
    order_metric_id: Option<String>,
    order_dir: String, // "asc" | "desc"
    min_doc_count: i64,
    missing: Option<String>,
}

#[derive(Debug, Clone)]
struct Metric {
    id: Option<String>,
    field: String,
    kind: MetricKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MetricKind {
    Sum,
    Avg,
    Min,
    Max,
    Count,
}

impl MetricKind {
    fn parse(name: &str) -> Option<Self> {
        match name {
            "sum" => Some(Self::Sum),
            "avg" => Some(Self::Avg),
            "min" => Some(Self::Min),
            "max" => Some(Self::Max),
            "count" => Some(Self::Count),
            _ => None,
        }
    }

    /// Quickwit aggs ismi: count → value_count, diğerleri ismiyle aynı.
    fn quickwit_name(self) -> &'static str {
        match self {
            Self::Sum => "sum",
            Self::Avg => "avg",
            Self::Min => "min",
            Self::Max => "max",
            Self::Count => "value_count",
        }
    }
}

/// JSON passthrough veya DSL → JSON çevirisi.
///
/// - `null` veya boş string için empty döner.
/// - `{...}` veya `[{...}]` ile başlıyorsa olduğu gibi geri verir (passthrough).
/// - `[...]` ile başlıyorsa DSL olarak compile eder.
/// - Diğer türde input için hata döner.
pub fn normalize_aggs(input: &str) -> Result<String> {
    let s = input.trim();
    if s.is_empty() {
        return Ok(String::new());
    }
    if s.starts_with('{') || s.starts_with("[{") {
        return Ok(s.to_string());
    }
    if s.starts_with('[') {
        return compile_dsl_to_json(s);
    }
    Err(anyhow!("aggs must be JSON or DSL list"))
}

fn traverse_json_aggs(
    aggs: &serde_json::Map<String, serde_json::Value>,
    cols: &mut Vec<(String, DataType)>,
    strip_suffixes: bool,
    compat: bool,
) {
    for (name, val) in aggs {
        if let Some(obj) = val.as_object() {
            let is_bucket = obj.contains_key("terms") || obj.contains_key("date_histogram");
            let is_metric = obj.contains_key("sum")
                || obj.contains_key("max")
                || obj.contains_key("min")
                || obj.contains_key("avg")
                || obj.contains_key("count")
                || obj.contains_key("value_count");

            let key_dt = if compat {
                DataType::Utf8
            } else {
                DataType::Int64
            };
            let terms_key_dt = DataType::Utf8;
            let str_dt = DataType::Utf8;
            let metric_dt = if compat {
                DataType::Utf8
            } else {
                DataType::Float64
            };

            if is_bucket {
                if obj.contains_key("date_histogram") {
                    if strip_suffixes {
                        cols.push((name.clone(), key_dt.clone()));
                        cols.push((format!("{name}_str"), str_dt.clone()));
                    } else {
                        cols.push((format!("{name}/key"), key_dt.clone()));
                        cols.push((format!("{name}/key_as_string"), str_dt.clone()));
                    }
                } else {
                    if strip_suffixes {
                        cols.push((name.clone(), terms_key_dt.clone()));
                        cols.push((format!("{name}_str"), str_dt.clone()));
                    } else {
                        cols.push((format!("{name}/key"), terms_key_dt.clone()));
                        cols.push((format!("{name}/key_as_string"), str_dt.clone()));
                    }
                }
            } else if is_metric {
                if strip_suffixes {
                    cols.push((name.clone(), metric_dt.clone()));
                } else {
                    cols.push((format!("{name}/value"), metric_dt.clone()));
                }
            }

            if let Some(nested_aggs) = obj.get("aggs").and_then(|v| v.as_object()) {
                traverse_json_aggs(nested_aggs, cols, strip_suffixes, compat);
            }
        }
    }
}

/// Empty-result column derivation — `qw_agg` 0 hit döndürdüğünde Grafana
/// SELECT'in kolon adlarını bulabilmesi için DSL'den şema türet.
///
/// Tip kuralları (Java `traverseAggregations` paritesi):
/// - histogram key (date_histogram): `Int64` (timestamp ms `longValue`)
/// - terms key: `Utf8` (string terms; numeric terms da Utf8'e cast edilebilir
///   Grafana panelinde — empty case'te tip seçimi sadece SELECT resolve için)
/// - `key_as_string`: `Utf8`
/// - metric leaf value: `Float64`
/// - `compat=true` → tüm kolonlar Utf8 (non-empty compat davranışıyla bire bir)
pub fn expected_columns_from_dsl(
    dsl: &str,
    strip_suffixes: bool,
    compat: bool,
) -> Result<Vec<(String, DataType)>> {
    let s = dsl.trim();
    if s.is_empty() {
        return Ok(Vec::new());
    }

    if s.starts_with('{') {
        let val: serde_json::Value = serde_json::from_str(s)?;
        let mut cols = Vec::new();
        if let Some(aggs) = val.get("aggs").and_then(|v| v.as_object()) {
            traverse_json_aggs(aggs, &mut cols, strip_suffixes, compat);
        } else if let Some(aggs) = val.as_object() {
            traverse_json_aggs(aggs, &mut cols, strip_suffixes, compat);
        }
        return Ok(cols);
    }

    if !s.starts_with('[') || s.starts_with("[{") {
        return Ok(Vec::new());
    }

    let inner = strip_outer_brackets(s)?;
    let items = split_top_level(inner, ',');

    let mut hist: Option<Histogram> = None;
    let mut terms_list: Vec<Terms> = Vec::new();
    let mut metrics_keyed: Vec<(Option<String>, Metric)> = Vec::new();
    let mut ids = IdAllocator::new();

    for raw_item in items.iter() {
        let item = raw_item.trim();
        if item.is_empty() {
            continue;
        }
        let call = parse_fn_call(item)?;
        let args = parse_args(&call.args)?;
        let name = call.name.as_str();

        if name == "histogram" {
            if hist.is_some() {
                return Err(anyhow!("Only one histogram(...) is allowed"));
            }
            let h = parse_histogram(&args)?;
            ids.reserve(h.id.as_deref())?;
            hist = Some(h);
        } else if name == "terms" {
            let t = parse_terms(&args)?;
            ids.reserve(t.id.as_deref())?;
            terms_list.push(t);
        } else if let Some(kind) = MetricKind::parse(name) {
            let m = parse_metric(kind, &args)?;
            if let Some(ref id) = m.id {
                ids.reserve(Some(id.as_str()))?;
            }
            metrics_keyed.push((m.id.clone(), m));
        } else {
            return Err(anyhow!("Unsupported function '{name}'"));
        }
    }

    if let Some(h) = hist.as_mut() {
        if h.id.as_deref().map(str::is_empty).unwrap_or(true) {
            h.id = Some(ids.claim("date"));
        }
    }
    for t in terms_list.iter_mut() {
        if t.id.as_deref().map(str::is_empty).unwrap_or(true) {
            t.id = Some(ids.claim(field_to_id(&t.field)));
        }
    }
    let mut metric_ids: Vec<String> = Vec::new();
    for (_, m) in metrics_keyed {
        let mid = match m.id.clone() {
            Some(s) if !s.is_empty() => s,
            _ => ids.claim(field_to_id(&m.field)),
        };
        metric_ids.push(mid);
    }

    let utf8 = || DataType::Utf8;
    let key_dt = if compat { utf8() } else { DataType::Int64 };
    let terms_key_dt = utf8(); // string terms + Utf8 fallback
    let str_dt = utf8();
    let metric_dt = if compat { utf8() } else { DataType::Float64 };

    let mut cols: Vec<(String, DataType)> = Vec::new();

    if let Some(h) = hist.as_ref() {
        let id = h.id.clone().expect("hist.id allocated");
        if strip_suffixes {
            cols.push((id.clone(), key_dt.clone()));
            cols.push((format!("{id}_str"), str_dt.clone()));
        } else {
            cols.push((format!("{id}/key"), key_dt.clone()));
            cols.push((format!("{id}/key_as_string"), str_dt.clone()));
        }
    }

    for t in terms_list.iter() {
        let id = t.id.clone().expect("terms.id allocated");
        if strip_suffixes {
            cols.push((id.clone(), terms_key_dt.clone()));
            cols.push((format!("{id}_str"), str_dt.clone()));
        } else {
            cols.push((format!("{id}/key"), terms_key_dt.clone()));
            cols.push((format!("{id}/key_as_string"), str_dt.clone()));
        }
    }

    for mid in metric_ids.iter() {
        if strip_suffixes {
            cols.push((mid.clone(), metric_dt.clone()));
        } else {
            cols.push((format!("{mid}/value"), metric_dt.clone()));
        }
    }

    Ok(cols)
}

/// Most `terms(...)` items one DSL may chain. Each one nests the compiled
/// JSON one level deeper (two JSON levels), and building, serializing and
/// dropping that JSON is recursive. A chain longer than ~62 already fails the
/// 128-level `serde_json` re-parse that every caller does (`agg.rs`,
/// `agg_pushdown.rs`), so the cap rejects nothing that works today; it only
/// stops arbitrarily long chains before that recursion.
pub(crate) const MAX_TERMS_LEVELS: usize = 64;

fn compile_dsl_to_json(dsl: &str) -> Result<String> {
    let inner = strip_outer_brackets(dsl.trim())?;
    let items = split_top_level(inner, ',');

    let mut hist: Option<Histogram> = None;
    let mut terms_list: Vec<Terms> = Vec::new();

    // metric'leri ekleme sırasıyla tut. ID null olabilir; allocate sonrası
    // map'i yeniden inşa ediyoruz (Java'daki davranış).
    let mut metrics_keyed: Vec<(Option<String>, Metric)> = Vec::new();
    let mut explicit_metric_ids: HashSet<String> = HashSet::new();

    let mut ids = IdAllocator::new();

    for (i, raw_item) in items.iter().enumerate() {
        let item = raw_item.trim();
        if item.is_empty() {
            continue;
        }
        let call = parse_fn_call(item)?;
        let args = parse_args(&call.args)?;
        let name = call.name.as_str();

        if name == "histogram" {
            if hist.is_some() {
                return Err(anyhow!("Only one histogram(...) is allowed"));
            }
            let h = parse_histogram(&args)?;
            ids.reserve(h.id.as_deref())?;
            hist = Some(h);
        } else if name == "terms" {
            let t = parse_terms(&args)?;
            ids.reserve(t.id.as_deref())?;
            terms_list.push(t);
        } else if let Some(kind) = MetricKind::parse(name) {
            let m = parse_metric(kind, &args)?;
            if let Some(ref id) = m.id {
                ids.reserve(Some(id.as_str()))?;
                if !explicit_metric_ids.insert(id.clone()) {
                    return Err(anyhow!("Duplicate metric id: {id}"));
                }
                metrics_keyed.push((Some(id.clone()), m));
            } else {
                // ID daha sonra atanacak; tmp anahtarla insertion sırasını koru.
                metrics_keyed.push((Some(format!("~tmp~{i}")), m));
            }
        } else {
            return Err(anyhow!("Unsupported function '{name}'"));
        }
    }

    if hist.is_none() && terms_list.is_empty() && metrics_keyed.is_empty() {
        return Err(anyhow!(
            "DSL must contain at least one aggregation (histogram/terms/metric)."
        ));
    }
    if terms_list.len() > MAX_TERMS_LEVELS {
        return Err(anyhow!(
            "DSL nests {} terms(...) levels; at most {MAX_TERMS_LEVELS} are supported",
            terms_list.len()
        ));
    }

    // Auto-ID — JSON build'inden ÖNCE.
    if let Some(h) = hist.as_mut() {
        if h.id.as_deref().map(str::is_empty).unwrap_or(true) {
            h.id = Some(ids.claim("date"));
        }
    }

    for t in terms_list.iter_mut() {
        if t.id.as_deref().map(str::is_empty).unwrap_or(true) {
            t.id = Some(ids.claim(field_to_id(&t.field)));
        }
    }

    // metric ID'lerini final hale getir + dup kontrol + map yeniden inşa.
    let mut metrics: Vec<(String, Metric)> = Vec::new();
    let mut metrics_seen: HashSet<String> = HashSet::new();
    for (_, mut m) in metrics_keyed {
        let mid = match m.id.clone() {
            Some(s) if !s.is_empty() => s,
            _ => ids.claim(field_to_id(&m.field)),
        };
        m.id = Some(mid.clone());
        if !metrics_seen.insert(mid.clone()) {
            return Err(anyhow!("Duplicate metric id: {mid}"));
        }
        metrics.push((mid, m));
    }

    // Order kısıtları (terms.order=id:X[:asc|:desc])
    let mut order_needs: HashMap<usize, String> = HashMap::new();
    let mut order_dirs: HashMap<usize, String> = HashMap::new();
    for (i, t) in terms_list.iter().enumerate() {
        if let Some(ref mid) = t.order_metric_id {
            if !mid.is_empty() {
                order_needs.insert(i, mid.clone());
                let dir = t.order_dir.clone();
                order_dirs.insert(i, if dir.is_empty() { "desc".into() } else { dir });
            }
        }
    }

    let metrics_index: HashMap<&str, &Metric> =
        metrics.iter().map(|(id, m)| (id.as_str(), m)).collect();

    for (_lvl, mid) in order_needs.iter() {
        if !metrics_index.contains_key(mid.as_str()) {
            return Err(anyhow!(
                "terms(order=id:{mid}) but metric id '{mid}' is not defined in DSL"
            ));
        }
    }

    // ---------------- JSON build ----------------
    let mut root = Map::new();

    // top-level aggs container — histogram varsa onun aggs'i, yoksa root.
    let mut hist_aggs: Option<Map<String, Value>> = None;
    let hist_id_owned: Option<String> = hist.as_ref().and_then(|h| h.id.clone());

    if let Some(h) = hist.as_ref() {
        let mut dh = Map::new();
        dh.insert("field".into(), Value::String(h.field.clone()));
        dh.insert("fixed_interval".into(), Value::String(h.interval.clone()));
        dh.insert(
            "min_doc_count".into(),
            Value::Number(h.min_doc_count.into()),
        );
        if let Some(ref m) = h.missing {
            dh.insert("missing".into(), Value::String(m.clone()));
        }
        let mut hist_node = Map::new();
        hist_node.insert("date_histogram".into(), Value::Object(dh));
        hist_node.insert("aggs".into(), Value::Object(Map::new())); // placeholder
                                                                    // hist node'u root'a koyarken aggs'ini ayrı tuttuğumuz container ile
                                                                    // değiştireceğiz. Şimdilik boş aggs koyup pointer'ı tutuyoruz.
                                                                    // Build sonunda hist_aggs içeriğini root[hist_id]["aggs"]'e yazacağız.
        let id = hist_id_owned
            .clone()
            .expect("hist.id auto-allocated yukarıda");
        root.insert(id, Value::Object(hist_node));
        hist_aggs = Some(Map::new());
    }

    // İç container'lar (her terms level için ayrı).
    let mut term_aggs_containers: Vec<Map<String, Value>> = Vec::new();
    // Build aşamasında tek tek inşa edip sonunda nested şekilde birleştireceğiz.
    // Bunu yapmak için her terms için bir "boş aggs" map'i tut, sırasıyla bağla.

    for (i, t) in terms_list.iter().enumerate() {
        let mut terms_obj = Map::new();
        terms_obj.insert("field".into(), Value::String(t.field.clone()));
        terms_obj.insert("size".into(), Value::Number(t.size.into()));
        terms_obj.insert(
            "min_doc_count".into(),
            Value::Number(t.min_doc_count.into()),
        );
        if let Some(ref m) = t.missing {
            terms_obj.insert("missing".into(), Value::String(m.clone()));
        }

        if let Some(mid) = order_needs.get(&i) {
            let dir = order_dirs.get(&i).cloned().unwrap_or_else(|| "desc".into());
            let dir_norm = dir.trim().to_ascii_lowercase();
            if dir_norm != "asc" && dir_norm != "desc" {
                return Err(anyhow!("Invalid order direction: {dir}"));
            }
            let mut ord = Map::new();
            ord.insert(mid.clone(), Value::String(dir_norm));
            terms_obj.insert("order".into(), Value::Object(ord));
        }

        let mut terms_node = Map::new();
        terms_node.insert("terms".into(), Value::Object(terms_obj));
        terms_node.insert("aggs".into(), Value::Object(Map::new())); // placeholder
                                                                     // terms_node'u henüz nesteliyoruz; build phase 2'de şişireceğiz.
        let _ = terms_node;
        // Container map'i — bu seviyenin alt aggs'i.
        term_aggs_containers.push(Map::new());
    }

    // Order metric injection: ilgili level'ın aggs'ine kopyala.
    for (level, mid) in &order_needs {
        if let Some(m) = metrics_index.get(mid.as_str()) {
            let aggs_map = &mut term_aggs_containers[*level];
            if !aggs_map.contains_key(mid.as_str()) {
                aggs_map.insert(mid.clone(), make_metric_node(m));
            }
        }
    }

    // metricsTarget: terms varsa en derin level, yoksa top container (hist veya root).
    if terms_list.is_empty() {
        // metrics → top container
        let target: &mut Map<String, Value> = if let Some(ref mut h) = hist_aggs {
            h
        } else {
            &mut root
        };
        for (id, m) in &metrics {
            if !target.contains_key(id.as_str()) {
                target.insert(id.clone(), make_metric_node(m));
            }
        }
    } else {
        let last = term_aggs_containers.len() - 1;
        let target = &mut term_aggs_containers[last];
        for (id, m) in &metrics {
            if !target.contains_key(id.as_str()) {
                target.insert(id.clone(), make_metric_node(m));
            }
        }
    }

    // Şimdi terms_node'ları nested olarak birleştir + topAggsContainer'a ekle.
    // Yön: en derinden başla, dış level'lara doğru sar.
    // Önce her terms için JSON node'u yeniden inşa et (metrik aggs ile).
    let mut nested: Option<Value> = None;
    for (i, t) in terms_list.iter().enumerate().rev() {
        let mut terms_obj = Map::new();
        terms_obj.insert("field".into(), Value::String(t.field.clone()));
        terms_obj.insert("size".into(), Value::Number(t.size.into()));
        terms_obj.insert(
            "min_doc_count".into(),
            Value::Number(t.min_doc_count.into()),
        );
        if let Some(ref m) = t.missing {
            terms_obj.insert("missing".into(), Value::String(m.clone()));
        }
        if let Some(mid) = order_needs.get(&i) {
            let dir = order_dirs.get(&i).cloned().unwrap_or_else(|| "desc".into());
            let dir_norm = dir.trim().to_ascii_lowercase();
            let mut ord = Map::new();
            ord.insert(mid.clone(), Value::String(dir_norm));
            terms_obj.insert("order".into(), Value::Object(ord));
        }
        let mut this_aggs = std::mem::take(&mut term_aggs_containers[i]);
        if let Some(child) = nested.take() {
            // child = nested terms_node'u as full Map (yani map ile {child_id: {...}}).
            // child_terms_id, üstteki terms_id'nin aggs'ine konur.
            let child_id = terms_list[i + 1]
                .id
                .clone()
                .expect("inner terms id allocated");
            if let Value::Object(child_obj) = child {
                this_aggs.insert(child_id, Value::Object(child_obj));
            } else {
                return Err(anyhow!("internal: nested child not object"));
            }
        }
        let mut node = Map::new();
        node.insert("terms".into(), Value::Object(terms_obj));
        node.insert("aggs".into(), Value::Object(this_aggs));
        nested = Some(Value::Object(node));
    }

    // En dış terms (varsa) topContainer'a yerleştir.
    let top_container: &mut Map<String, Value> = if let Some(ref mut h) = hist_aggs {
        h
    } else {
        &mut root
    };
    if let Some(outer) = nested {
        let outer_id = terms_list[0]
            .id
            .clone()
            .expect("terms_list[0].id auto-allocated yukarıda (compile_terms_chain init)");
        if let Value::Object(obj) = outer {
            top_container.insert(outer_id, Value::Object(obj));
        }
    }

    // hist_aggs map'ini gerçek hist node'una geri yaz.
    if let Some(hist_id) = hist_id_owned {
        if let Some(Value::Object(ref mut hist_node)) = root.get_mut(&hist_id) {
            let aggs = hist_aggs.take().unwrap_or_default();
            hist_node.insert("aggs".into(), Value::Object(aggs));
        }
    }

    serde_json::to_string(&Value::Object(root)).context("aggs JSON serialize")
}

fn make_metric_node(m: &Metric) -> Value {
    let mut spec = Map::new();
    spec.insert("field".into(), Value::String(m.field.clone()));
    let mut wrapper = Map::new();
    wrapper.insert(m.kind.quickwit_name().into(), Value::Object(spec));
    Value::Object(wrapper)
}

// ---------------- parsers ----------------

fn parse_histogram(args: &HashMap<String, String>) -> Result<Histogram> {
    let field = require(args, "field")?;
    let interval = require(args, "interval")?;
    let id = args.get("id").cloned();
    let min = parse_int_or_default(args.get("min").map(String::as_str), 1)?;
    let missing = args.get("missing").map(|s| strip_optional_quotes(s));
    Ok(Histogram {
        id,
        field,
        interval,
        min_doc_count: min,
        missing,
    })
}

fn parse_terms(args: &HashMap<String, String>) -> Result<Terms> {
    let field = require(args, "field")?;
    let size = parse_int_or_default(args.get("size").map(String::as_str), 10)?;
    let id = args.get("id").cloned();
    let min = parse_int_or_default(args.get("min").map(String::as_str), 1)?;
    let missing = args.get("missing").map(|s| strip_optional_quotes(s));

    let order = args.get("order").cloned().unwrap_or_default();
    let mut order_metric_id: Option<String> = None;
    let mut order_dir = "desc".to_string();
    if !order.trim().is_empty() {
        let o = order.trim();
        if !o.starts_with("id:") {
            return Err(anyhow!(
                "terms.order must be like order=id:11 or order=id:11:asc"
            ));
        }
        let parts: Vec<&str> = o.split(':').collect();
        if parts.len() < 2 {
            return Err(anyhow!("terms.order missing metric id (order=id:11)"));
        }
        let mid = parts[1].trim();
        if mid.is_empty() {
            return Err(anyhow!("terms.order metric id is empty"));
        }
        order_metric_id = Some(mid.to_string());
        if parts.len() >= 3 {
            order_dir = parts[2].trim().to_string();
        }
    }

    Ok(Terms {
        id,
        field,
        size,
        order_metric_id,
        order_dir,
        min_doc_count: min,
        missing,
    })
}

fn parse_metric(kind: MetricKind, args: &HashMap<String, String>) -> Result<Metric> {
    let id = args.get("id").cloned();
    let field = require(args, "field")?;
    Ok(Metric { id, field, kind })
}

#[derive(Debug)]
struct FnCall {
    name: String,
    args: String,
}

fn parse_fn_call(item: &str) -> Result<FnCall> {
    let p = item.find('(').filter(|p| *p > 0);
    let q = item.rfind(')');
    let (p, q) = match (p, q) {
        (Some(p), Some(q)) if q > p => (p, q),
        _ => return Err(anyhow!("Expected name(...) but got: {item}")),
    };
    let name = item[..p].trim().to_string();
    let args = item[p + 1..q].trim().to_string();
    if name.is_empty() {
        return Err(anyhow!("Empty function name: {item}"));
    }
    Ok(FnCall { name, args })
}

fn parse_args(s: &str) -> Result<HashMap<String, String>> {
    let mut out: HashMap<String, String> = HashMap::new();
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return Ok(out);
    }
    let parts = split_top_level(trimmed, ',');
    for raw in parts {
        let kv = raw.trim();
        if kv.is_empty() {
            continue;
        }
        let eq = kv.find('=');
        let eq = match eq {
            Some(e) if e > 0 => e,
            _ => return Err(anyhow!("Expected key=value but got: {kv}")),
        };
        let k = kv[..eq].trim();
        let v = strip_optional_quotes(kv[eq + 1..].trim());
        if k.is_empty() {
            return Err(anyhow!("Empty key in: {kv}"));
        }
        out.insert(k.to_string(), v);
    }
    Ok(out)
}

fn require(args: &HashMap<String, String>, key: &str) -> Result<String> {
    let v = args
        .get(key)
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow!("Missing required arg '{key}'"))?;
    Ok(v.to_string())
}

fn parse_int_or_default(s: Option<&str>, def: i64) -> Result<i64> {
    let s = match s {
        Some(s) => s.trim(),
        None => return Ok(def),
    };
    if s.is_empty() {
        return Ok(def);
    }
    s.parse().map_err(|_| anyhow!("Invalid integer: {s}"))
}

fn strip_optional_quotes(v: &str) -> String {
    let s = v.trim();
    if s.len() >= 2 {
        let first = s.chars().next().expect("s.len() >= 2 → en az 1 karakter");
        let last = s.chars().last().expect("s.len() >= 2 → en az 1 karakter");
        if (first == '"' && last == '"') || (first == '\'' && last == '\'') {
            return s[1..s.len() - 1].to_string();
        }
    }
    s.to_string()
}

fn strip_outer_brackets(s: &str) -> Result<&str> {
    if !s.starts_with('[') || !s.ends_with(']') {
        return Err(anyhow!("DSL must be [ ... ]"));
    }
    Ok(s[1..s.len() - 1].trim())
}

fn split_top_level(s: &str, delim: char) -> Vec<String> {
    let mut parts: Vec<String> = Vec::new();
    let mut cur = String::new();
    let mut paren: i32 = 0;
    let mut in_single = false;
    let mut in_double = false;

    for c in s.chars() {
        if c == '\'' && !in_double {
            in_single = !in_single;
        } else if c == '"' && !in_single {
            in_double = !in_double;
        }

        if !in_single && !in_double {
            if c == '(' {
                paren += 1;
            } else if c == ')' && paren > 0 {
                paren -= 1;
            }
        }

        if c == delim && paren == 0 && !in_single && !in_double {
            parts.push(std::mem::take(&mut cur));
        } else {
            cur.push(c);
        }
    }
    parts.push(cur);
    parts
}

/// "span_attributes.score_ml" → "score_ml"; "max_score" → "max_score".
fn field_to_id(field: &str) -> &str {
    let f = field.trim();
    if f.is_empty() {
        return "field";
    }
    match f.rfind('.') {
        Some(d) => &f[d + 1..],
        None => f,
    }
}

// ---------------- ID allocator ----------------

struct IdAllocator {
    used: HashSet<String>,
    next: u64,
}

impl IdAllocator {
    fn new() -> Self {
        Self {
            used: HashSet::new(),
            next: 1,
        }
    }

    fn reserve(&mut self, id: Option<&str>) -> Result<()> {
        let id = match id {
            Some(s) if !s.trim().is_empty() => s.trim(),
            _ => return Ok(()),
        };
        if !self.used.insert(id.to_string()) {
            return Err(anyhow!("Duplicate id: {id}"));
        }
        if let Ok(n) = id.parse::<u64>() {
            // N11: `n + 1` overflowed for id u64::MAX. `next` is only a hint
            // (`allocate` skips used ids), so it simply stays where it is.
            if n >= self.next {
                if let Some(next) = n.checked_add(1) {
                    self.next = next;
                }
            }
        }
        Ok(())
    }

    fn claim(&mut self, preferred: &str) -> String {
        let p = preferred.trim();
        if !p.is_empty() && self.used.insert(p.to_string()) {
            return p.to_string();
        }
        self.allocate()
    }

    fn allocate(&mut self) -> String {
        loop {
            let candidate = self.next.to_string();
            // N11: after handing out u64::MAX, continue from 0 (a saturating
            // counter could loop forever on a used u64::MAX). `used` is finite,
            // so the loop always finds a free id.
            self.next = self.next.wrapping_add(1);
            if self.used.insert(candidate.clone()) {
                return candidate;
            }
        }
    }
}

// ---------------- tests ----------------

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn parse(s: &str) -> Value {
        serde_json::from_str(s).expect("valid JSON")
    }

    #[test]
    fn passthrough_json_object() {
        assert_eq!(normalize_aggs(r#"{"a":1}"#).unwrap(), r#"{"a":1}"#);
    }

    #[test]
    fn passthrough_json_array_of_objects() {
        assert_eq!(normalize_aggs(r#"[{"a":1}]"#).unwrap(), r#"[{"a":1}]"#);
    }

    #[test]
    fn empty_input_returns_empty() {
        assert_eq!(normalize_aggs("").unwrap(), "");
        assert_eq!(normalize_aggs("   ").unwrap(), "");
    }

    #[test]
    fn rejects_unknown_input() {
        assert!(normalize_aggs("nonsense").is_err());
    }

    #[test]
    fn simple_histogram_and_metric() {
        let dsl = "[ histogram(field=ts, interval=1m, id=1), max(field=score, id=2) ]";
        let out = normalize_aggs(dsl).unwrap();
        let v = parse(&out);
        let hist = v.get("1").expect("histogram id=1");
        assert!(hist.get("date_histogram").is_some());
        let aggs = hist.get("aggs").unwrap();
        let max_metric = aggs.get("2").unwrap();
        assert_eq!(max_metric, &json!({"max": {"field": "score"}}));
    }

    #[test]
    fn count_becomes_value_count() {
        let dsl = "[ histogram(field=ts, interval=1m, id=1), count(field=ts, id=2) ]";
        let v: Value = parse(&normalize_aggs(dsl).unwrap());
        let m = v["1"]["aggs"]["2"].clone();
        assert_eq!(m, json!({"value_count": {"field": "ts"}}));
    }

    #[test]
    fn auto_ids_histogram_and_metric() {
        // id verilmediğinde: histogram → "date", metric → field name (last segment).
        let dsl = "[ histogram(field=ts, interval=1m), max(field=span_attributes.score_ml) ]";
        let v: Value = parse(&normalize_aggs(dsl).unwrap());
        assert!(v.get("date").is_some(), "histogram id=date olmalı");
        let aggs = v["date"]["aggs"].as_object().unwrap();
        assert!(aggs.contains_key("score_ml"), "metric id=score_ml olmalı");
    }

    #[test]
    fn nested_terms_with_metric_at_deepest() {
        let dsl = "[ histogram(field=ts, interval=1m, id=1), terms(field=a, id=2), terms(field=b, id=3), max(field=v, id=4) ]";
        let v: Value = parse(&normalize_aggs(dsl).unwrap());
        let level1 = v["1"]["aggs"]["2"]["aggs"].as_object().unwrap();
        assert!(level1.contains_key("3"), "iç terms 3 nesteli olmalı");
        let level2 = level1["3"]["aggs"].as_object().unwrap();
        assert_eq!(level2["4"], json!({"max": {"field": "v"}}));
    }

    #[test]
    fn terms_order_metric_inject() {
        // terms(order=id:3:desc) → metric 3 o terms level'ına otomatik eklenir.
        let dsl = "[ histogram(field=ts, interval=1m, id=1), terms(field=h, id=2, order=id:3:desc), max(field=s, id=3) ]";
        let v: Value = parse(&normalize_aggs(dsl).unwrap());
        let terms_aggs = v["1"]["aggs"]["2"]["aggs"].as_object().unwrap();
        assert!(
            terms_aggs.contains_key("3"),
            "metric 3 inject edilmiş olmalı"
        );
        let order = v["1"]["aggs"]["2"]["terms"]["order"].as_object().unwrap();
        assert_eq!(order["3"], json!("desc"));
    }

    #[test]
    fn duplicate_metric_id_rejected() {
        let dsl =
            "[ histogram(field=ts, interval=1m, id=1), max(field=a, id=2), max(field=b, id=2) ]";
        assert!(normalize_aggs(dsl).is_err());
    }

    #[test]
    fn order_to_undefined_metric_rejected() {
        let dsl = "[ histogram(field=ts, interval=1m, id=1), terms(field=h, id=2, order=id:99) ]";
        assert!(normalize_aggs(dsl).is_err());
    }

    #[test]
    fn no_aggregation_rejected() {
        assert!(normalize_aggs("[ ]").is_err());
    }

    #[test]
    fn quoted_arg_values() {
        let dsl = r#"[ histogram(field='ts', interval="1m", id=1), max(field='score', id=2) ]"#;
        let v: Value = parse(&normalize_aggs(dsl).unwrap());
        assert_eq!(v["1"]["date_histogram"]["field"], json!("ts"));
        assert_eq!(v["1"]["aggs"]["2"]["max"]["field"], json!("score"));
    }

    #[test]
    fn no_histogram_metrics_only() {
        // Java parite: histogram olmadan da metrikler doğrudan root'a konabilir.
        let dsl = "[ max(field=a, id=1), avg(field=b, id=2) ]";
        let v: Value = parse(&normalize_aggs(dsl).unwrap());
        assert_eq!(v["1"], json!({"max": {"field": "a"}}));
        assert_eq!(v["2"], json!({"avg": {"field": "b"}}));
    }

    // ── N11: numeric DSL ids at the top of u64 ──

    /// `reserve` did `n + 1` for a numeric id (u64::MAX overflowed), and
    /// `allocate` did `next += 1` after handing out u64::MAX. Both paths
    /// (compile + empty-schema derivation) must keep working.
    #[test]
    fn n11_numeric_ids_at_u64_max_do_not_overflow() {
        let max = u64::MAX;
        // reserve(u64::MAX)
        let dsl = format!("[ terms(field=a, id={max}), count(field=b, id=2) ]");
        let v: Value = parse(&normalize_aggs(&dsl).unwrap());
        assert!(v[max.to_string()]["aggs"]["2"].is_object(), "{v}");
        assert!(expected_columns_from_dsl(&dsl, true, false).is_ok());

        // reserve(u64::MAX - 1) moves `next` to u64::MAX; the auto id for the
        // id-less `max(field=x)` (its preferred id `x` is taken) is then
        // u64::MAX, and allocating it must not overflow `next`.
        let dsl = format!(
            "[ terms(field=x, id=x), count(field=x, id={}), max(field=x) ]",
            max - 1
        );
        let v: Value = parse(&normalize_aggs(&dsl).unwrap());
        assert!(v["x"]["aggs"][max.to_string()].is_object(), "{v}");
        let cols = expected_columns_from_dsl(&dsl, true, false).unwrap();
        assert!(cols.iter().any(|(n, _)| n == &max.to_string()), "{cols:?}");
    }

    // ── Nesting limits: deep input is an error, never a panic or a deep recursion ──

    /// The DSL parser is iterative: 300 nested brackets is a parse error.
    #[test]
    fn nesting_deep_brackets_are_errors() {
        let brackets = format!("{}{}", "[".repeat(300), "]".repeat(300));
        assert!(normalize_aggs(&brackets).is_err());
        assert!(expected_columns_from_dsl(&brackets, true, false).is_err());
    }

    fn terms_chain(n: usize) -> String {
        let terms: Vec<String> = (0..n)
            .map(|i| format!("terms(field=f{i}, id=t{i})"))
            .collect();
        format!("[{}, max(field=v, id=m)]", terms.join(", "))
    }

    /// Each `terms(...)` item nests the compiled JSON one level deeper, and
    /// building, serializing and dropping it is recursive. 300 items used to
    /// compile; only the later 128-level `serde_json` re-parse (`agg.rs`,
    /// `agg_pushdown.rs`) rejected them. The cap rejects long chains up front
    /// and rejects nothing that worked: every chain that survives the re-parse
    /// is far below it.
    #[test]
    fn nesting_terms_chain_longer_than_the_cap_is_rejected_up_front() {
        let err = normalize_aggs(&terms_chain(300))
            .expect_err("300 nested terms")
            .to_string();
        assert!(err.contains("terms"), "{err}");

        let reparses = |n: usize| {
            normalize_aggs(&terms_chain(n))
                .ok()
                .is_some_and(|json| serde_json::from_str::<Value>(&json).is_ok())
        };
        let longest_ok = (1..=MAX_TERMS_LEVELS)
            .filter(|&n| reparses(n))
            .max()
            .unwrap();
        assert!(!reparses(longest_ok + 1));
        assert!(
            longest_ok < MAX_TERMS_LEVELS,
            "longest working chain {longest_ok}"
        );
        assert!(normalize_aggs(&terms_chain(MAX_TERMS_LEVELS)).is_ok());
        assert!(normalize_aggs(&terms_chain(MAX_TERMS_LEVELS + 1)).is_err());
    }
}
