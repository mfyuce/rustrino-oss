//! `qw_agg` TVF — Quickwit aggregations response → flatten → Arrow.
//!
//! Java tarafındaki `QwUtil.traverseAggregations` (sqlversion=0.1 / 0.2)
//! mantığının Rust portu. Eski `sqlversion=0` (JFlat tabanlı) port edilmedi
//! (Faz 3c TODO; Java J47 deprecation planına göre eski yol zaten gidiyor).
//!
//! ## Davranış
//!
//! - `strip_suffixes=true` (varsayılan, Java sqlversion=0.2 paritesi):
//!   - bucket key kolonu = `<aggId>` (bare).
//!   - bucket key_as_string kolonu = `<aggId>_str`.
//!   - leaf metric kolonu = `<aggId>` (bare).
//! - `strip_suffixes=false` (Java sqlversion=0.1 paritesi):
//!   - bucket key kolonu = `<aggId>/key`.
//!   - bucket key_as_string kolonu = `<aggId>/key_as_string`.
//!   - leaf metric kolonu = `<aggId>/value`.
//!
//! ## Tip
//!
//! - `compat=true` → tüm kolonlar Utf8 (Java connector ile birebir).
//! - `compat=false` (varsayılan) → tip çıkarımı (`schema::hits_to_record_batch`).

use std::collections::HashSet;
use std::sync::Arc;

use chrono::Utc;
use datafusion::catalog::TableFunctionImpl;
use datafusion::catalog::TableProvider;
use datafusion::common::ScalarValue;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::Expr;
use serde_json::{json, Map, Value};
use tracing::{debug, warn};

use crate::agg_provider::QwAggProvider;
use crate::aggs_dsl::normalize_aggs;
use crate::client::QuickwitClient;

/// Metric ids whose Quickwit `value_count` result is unreliable because they
/// count the exact field their enclosing `terms` bucket already groups by —
/// Quickwit returns `0.0` for that specific self-referential case, not an
/// error and not the real count (see internal notes: "`count(<col>)` returns 0
/// ... when `<col>` is the exact column a `qw_terms`/`terms` GROUP BY groups
/// by"). For those ids, the bucket's own `doc_count` is exactly equivalent —
/// every document in a `terms(field=F)` bucket has a non-null value for F by
/// construction — and `flatten_aggregations` substitutes it at flatten time
/// instead of trusting the (broken) `value_count` leaf.
pub fn doc_count_fix_ids(aggs_request: &Value) -> HashSet<String> {
    let mut out = HashSet::new();
    if let Some(children) = aggs_request.as_object() {
        collect_doc_count_fix_ids(children, &mut out);
    }
    out
}

fn collect_doc_count_fix_ids(children: &Map<String, Value>, out: &mut HashSet<String>) {
    for node in children.values() {
        let Some(node_obj) = node.as_object() else {
            continue;
        };

        let terms_field = node_obj
            .get("terms")
            .and_then(|t| t.get("field"))
            .and_then(Value::as_str);
        let nested = node_obj.get("aggs").and_then(Value::as_object);

        if let (Some(field), Some(nested)) = (terms_field, nested) {
            for (child_id, child) in nested {
                let self_referential = child
                    .get("value_count")
                    .and_then(|vc| vc.get("field"))
                    .and_then(Value::as_str)
                    == Some(field);
                if self_referential {
                    out.insert(child_id.clone());
                }
            }
        }

        if let Some(nested) = nested {
            collect_doc_count_fix_ids(nested, out);
        }
    }
}

/// Bucket / leaf flatten — Java `traverseAggregations` portu.
///
/// `doc_count_fix_ids` (see above) names metric ids to resolve from the
/// bucket's own `doc_count` rather than the (unreliable) sub-agg leaf.
pub fn flatten_aggregations(
    agg_map: &Map<String, Value>,
    strip_suffixes: bool,
    doc_count_fix_ids: &HashSet<String>,
) -> Vec<Value> {
    let mut rows: Vec<Map<String, Value>> = Vec::new();
    traverse(
        agg_map,
        Map::new(),
        &mut rows,
        strip_suffixes,
        doc_count_fix_ids,
    );
    rows.into_iter().map(Value::Object).collect()
}

fn traverse(
    agg_map: &Map<String, Value>,
    current_row: Map<String, Value>,
    out: &mut Vec<Map<String, Value>>,
    strip_suffixes: bool,
    doc_count_fix_ids: &HashSet<String>,
) {
    // 1. geçiş: leaf metric değerlerini current_row'a topla.
    let mut row = current_row;
    let mut has_bucket = false;
    for (key, val) in agg_map {
        let agg_obj = match val.as_object() {
            Some(o) => o,
            None => continue,
        };
        if agg_obj.contains_key("buckets") {
            has_bucket = true;
        } else if let Some(value) = agg_obj.get("value") {
            let col = if strip_suffixes {
                key.clone()
            } else {
                format!("{key}/value")
            };
            row.insert(col, value.clone());
        }
    }

    if !has_bucket {
        out.push(row);
        return;
    }

    // 2. geçiş: bucket-agg'lere in.
    for (key, val) in agg_map {
        let agg_obj = match val.as_object() {
            Some(o) => o,
            None => continue,
        };
        let buckets = match agg_obj.get("buckets").and_then(Value::as_array) {
            Some(b) => b,
            None => continue,
        };

        for bucket in buckets {
            let bucket_obj = match bucket.as_object() {
                Some(o) => o,
                None => continue,
            };

            let mut row_for_bucket = row.clone();

            if let Some(k) = bucket_obj.get("key") {
                let col = if strip_suffixes {
                    key.clone()
                } else {
                    format!("{key}/key")
                };
                // Java parite: Number → longValue stringi (no scientific).
                // Rust'ta Number'ı raw bırakıyoruz; compat=true ise sonra Utf8'e
                // çevrilir. Number→Utf8 stringification "1700000000000" şeklinde.
                let v = match k {
                    Value::Number(n) => {
                        if let Some(i) = n.as_i64() {
                            Value::Number(i.into())
                        } else if let Some(u) = n.as_u64() {
                            Value::Number(u.into())
                        } else if let Some(f) = n.as_f64() {
                            // float gelirse integer kısmını tut (Java longValue()).
                            Value::Number((f as i64).into())
                        } else {
                            Value::String(n.to_string())
                        }
                    }
                    Value::String(_) | Value::Bool(_) | Value::Null => k.clone(),
                    other => Value::String(other.to_string()),
                };
                row_for_bucket.insert(col, v);
            }

            if let Some(kas) = bucket_obj.get("key_as_string") {
                let col = if strip_suffixes {
                    format!("{key}_str")
                } else {
                    format!("{key}/key_as_string")
                };
                let v = match kas {
                    Value::String(s) => Value::String(s.clone()),
                    other => Value::String(other.to_string()),
                };
                row_for_bucket.insert(col, v);
            }

            // Sub-agg'ler: bucket'ın diğer Object alanları (key/key_as_string/doc_count atlanır).
            let mut sub_aggs: Map<String, Value> = bucket_obj
                .iter()
                .filter(|(_, v)| v.is_object())
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();

            // Self-referential value_count metrics (doc_count_fix_ids): resolve
            // directly from this bucket's own doc_count instead of recursing
            // into the sub-agg leaf, which Quickwit always reports as 0 here.
            if !doc_count_fix_ids.is_empty() {
                if let Some(doc_count) = bucket_obj.get("doc_count") {
                    for fix_id in doc_count_fix_ids {
                        if sub_aggs.remove(fix_id).is_some() {
                            let col = if strip_suffixes {
                                fix_id.clone()
                            } else {
                                format!("{fix_id}/value")
                            };
                            row_for_bucket.insert(col, doc_count.clone());
                        }
                    }
                }
            }

            if sub_aggs.is_empty() {
                out.push(row_for_bucket);
            } else {
                traverse(
                    &sub_aggs,
                    row_for_bucket,
                    out,
                    strip_suffixes,
                    doc_count_fix_ids,
                );
            }
        }
    }
}

// ---------------- TVF wrapper ----------------

#[derive(Debug)]
pub struct QwAggTvf {
    client: Arc<QuickwitClient>,
    default_index: Option<String>,
    enable_history: bool,
    history_index: Option<serde_json::Value>,
    history_cutoff_hours: Option<u64>,
}

impl QwAggTvf {
    pub fn new(
        client: Arc<QuickwitClient>,
        default_index: Option<String>,
        enable_history: bool,
        history_index: Option<serde_json::Value>,
        history_cutoff_hours: Option<u64>,
    ) -> Self {
        Self {
            client,
            default_index,
            enable_history,
            history_index,
            history_cutoff_hours,
        }
    }
}
#[derive(Debug)]
struct AggArgs {
    qwindex: String,
    dsl: String,
    query: String,
    start_ts: i64,
    end_ts: i64,
    compat: bool,
    strip_suffixes: bool,
    cache: bool,
    /// Optional per-query history overrides (args 9, 10, 11).
    enable_history: Option<bool>,
    history_index: Option<String>,
    history_cutoff_hours: Option<u64>,
}

impl AggArgs {
    fn from_exprs(args: &[Expr], default_index: Option<&str>) -> DfResult<Self> {
        let mut iter = args.iter();

        // grok #21: every string argument also accepts `Utf8View` (what
        // `CAST(.. AS VARCHAR)` folds to), as `qw_raw` already does.
        let qwindex = match iter.next() {
            Some(Expr::Literal(ScalarValue::Utf8(Some(s)), _))
            | Some(Expr::Literal(ScalarValue::LargeUtf8(Some(s)), _))
            | Some(Expr::Literal(ScalarValue::Utf8View(Some(s)), _)) => s.clone(),
            None => default_index
                .map(str::to_string)
                .ok_or_else(|| DataFusionError::Plan("qw_agg: qwindex zorunlu".into()))?,
            Some(other) => {
                return Err(DataFusionError::Plan(format!(
                    "qw_agg: 1. argüman qwindex (VARCHAR), got {other:?}"
                )))
            }
        };

        let dsl = match iter.next() {
            Some(Expr::Literal(ScalarValue::Utf8(Some(s)), _))
            | Some(Expr::Literal(ScalarValue::LargeUtf8(Some(s)), _))
            | Some(Expr::Literal(ScalarValue::Utf8View(Some(s)), _)) => s.clone(),
            None => {
                return Err(DataFusionError::Plan(
                    "qw_agg: 2. argüman dsl (VARCHAR) zorunlu".into(),
                ))
            }
            Some(other) => {
                return Err(DataFusionError::Plan(format!(
                    "qw_agg: 2. argüman dsl (VARCHAR), got {other:?}"
                )))
            }
        };

        let now_secs = Utc::now().timestamp();
        let start_ts = match iter.next() {
            Some(e) => extract_int(e, "start_timestamp")?,
            None => now_secs - 15 * 60,
        };
        let end_ts = match iter.next() {
            Some(e) => extract_int(e, "end_timestamp")?,
            None => now_secs,
        };

        let query = match iter.next() {
            Some(Expr::Literal(ScalarValue::Utf8(Some(s)), _))
            | Some(Expr::Literal(ScalarValue::LargeUtf8(Some(s)), _))
            | Some(Expr::Literal(ScalarValue::Utf8View(Some(s)), _)) => s.clone(),
            None => "*".to_string(),
            Some(other) => {
                return Err(DataFusionError::Plan(format!(
                    "qw_agg: 5. argüman query (VARCHAR), got {other:?}"
                )))
            }
        };

        let compat = match iter.next() {
            Some(Expr::Literal(ScalarValue::Boolean(Some(b)), _)) => *b,
            Some(Expr::Literal(ScalarValue::Utf8(Some(s)), _))
            | Some(Expr::Literal(ScalarValue::LargeUtf8(Some(s)), _))
            | Some(Expr::Literal(ScalarValue::Utf8View(Some(s)), _)) => {
                s.eq_ignore_ascii_case("true")
            }
            None => false,
            Some(other) => {
                return Err(DataFusionError::Plan(format!(
                    "qw_agg: compat boolean/VARCHAR olmalı, got {other:?}"
                )))
            }
        };

        let strip_suffixes = match iter.next() {
            Some(Expr::Literal(ScalarValue::Boolean(Some(b)), _)) => *b,
            Some(Expr::Literal(ScalarValue::Utf8(Some(s)), _))
            | Some(Expr::Literal(ScalarValue::LargeUtf8(Some(s)), _))
            | Some(Expr::Literal(ScalarValue::Utf8View(Some(s)), _)) => {
                s.eq_ignore_ascii_case("true")
            }
            None => true, // default sqlversion=0.2 paritesi
            Some(other) => {
                return Err(DataFusionError::Plan(format!(
                    "qw_agg: strip_suffixes boolean/VARCHAR olmalı, got {other:?}"
                )))
            }
        };

        let cache = match iter.next() {
            Some(Expr::Literal(ScalarValue::Boolean(Some(b)), _)) => *b,
            Some(Expr::Literal(ScalarValue::Utf8(Some(s)), _))
            | Some(Expr::Literal(ScalarValue::LargeUtf8(Some(s)), _))
            | Some(Expr::Literal(ScalarValue::Utf8View(Some(s)), _)) => {
                !s.eq_ignore_ascii_case("false")
            }
            None => true,
            Some(other) => {
                return Err(DataFusionError::Plan(format!(
                    "qw_agg: cache boolean/VARCHAR olmalı, got {other:?}"
                )))
            }
        };

        // Arg 9: enable_history (BOOL/VARCHAR, optional per-query override)
        let enable_history = match iter.next() {
            Some(Expr::Literal(ScalarValue::Boolean(Some(b)), _)) => Some(*b),
            Some(Expr::Literal(ScalarValue::Utf8(Some(s)), _))
            | Some(Expr::Literal(ScalarValue::LargeUtf8(Some(s)), _))
            | Some(Expr::Literal(ScalarValue::Utf8View(Some(s)), _)) => {
                Some(s.eq_ignore_ascii_case("true"))
            }
            _ => None,
        };

        // Arg 10: history_index (VARCHAR, optional per-query override)
        let history_index = match iter.next() {
            Some(Expr::Literal(ScalarValue::Utf8(Some(s)), _))
            | Some(Expr::Literal(ScalarValue::LargeUtf8(Some(s)), _))
            | Some(Expr::Literal(ScalarValue::Utf8View(Some(s)), _)) => {
                let t = s.trim();
                if t.is_empty() {
                    None
                } else {
                    Some(t.to_string())
                }
            }
            _ => None,
        };

        // Arg 11: history_cutoff_hours (BIGINT/VARCHAR, optional per-query override)
        let history_cutoff_hours = match iter.next() {
            Some(e) => extract_int(e, "history_cutoff_hours")
                .ok()
                .map(|v| v as u64),
            _ => None,
        };

        Ok(AggArgs {
            qwindex,
            dsl,
            query,
            start_ts,
            end_ts,
            compat,
            strip_suffixes,
            cache,
            enable_history,
            history_index,
            history_cutoff_hours,
        })
    }
}

fn extract_int(e: &Expr, name: &str) -> DfResult<i64> {
    match e {
        Expr::Literal(ScalarValue::Int64(Some(v)), _) => Ok(*v),
        Expr::Literal(ScalarValue::Int32(Some(v)), _) => Ok(*v as i64),
        Expr::Literal(ScalarValue::UInt64(Some(v)), _) => Ok(*v as i64),
        Expr::Literal(ScalarValue::UInt32(Some(v)), _) => Ok(*v as i64),
        Expr::Literal(ScalarValue::Utf8(Some(s)), _)
        | Expr::Literal(ScalarValue::LargeUtf8(Some(s)), _)
        | Expr::Literal(ScalarValue::Utf8View(Some(s)), _) => s
            .parse()
            .map_err(|e| DataFusionError::Plan(format!("qw_agg: {name} string-to-int parse: {e}"))),
        other => Err(DataFusionError::Plan(format!(
            "qw_agg: {name} integer/VARCHAR olmalı, got {other:?}"
        ))),
    }
}

impl TableFunctionImpl for QwAggTvf {
    /// Lazy migration (O02e): HTTP yok — DSL parse + schema hesapla, `QwAggProvider` döndür.
    /// Asıl `/search` isteği `QwAggProvider::scan()`'de async olarak atılır →
    /// `RUSTRINO_QUERY_TIMEOUT_SECS` artık qw_agg için de fire eder.
    fn call(&self, args: &[Expr]) -> DfResult<Arc<dyn TableProvider>> {
        let a = AggArgs::from_exprs(args, self.default_index.as_deref())?;
        debug!(?a, "qw_agg lazy call (HTTP defer'lendi)");

        let mut qwindex = a.qwindex.clone();
        let effective_enable_history = a.enable_history.unwrap_or(self.enable_history);
        let effective_cutoff_hours = a.history_cutoff_hours.or(self.history_cutoff_hours);

        // N11: saturate, an i64-extreme window must not overflow.
        if effective_enable_history
            && crate::connector::should_route_to_history(
                a.end_ts.saturating_sub(a.start_ts),
                effective_cutoff_hours,
            )
        {
            if let Some(query_hist_idx) = &a.history_index {
                qwindex = query_hist_idx.clone();
            } else if let Some(hist_val) = &self.history_index {
                if let Some(routed) = crate::connector::get_history_index(
                    &qwindex,
                    self.default_index.as_deref(),
                    hist_val,
                ) {
                    qwindex = routed;
                }
            }
        }

        let normalized = normalize_aggs(&a.dsl).map_err(|e| DataFusionError::External(e.into()))?;
        if normalized.trim().is_empty() {
            return Err(DataFusionError::Plan(
                "qw_agg: dsl boş — agg gereklidir".into(),
            ));
        }
        let mut aggs_json: Value = serde_json::from_str(&normalized)
            .map_err(|e| DataFusionError::Plan(format!("qw_agg: aggs JSON parse: {e}")))?;

        // TBD-54: a rollup (`<index>_<minutes>`) has no bare `tx`/`rx`, only
        // `tx_min/tx_max/tx_sum/...`. min/max of a counter re-aggregate exactly
        // (min of mins, max of maxes); anything else cannot be mapped.
        if is_rollup_of(&a.qwindex, &qwindex) {
            let unsupported = remap_counter_fields_for_rollup(&mut aggs_json);
            if !unsupported.is_empty() {
                warn!(
                    index = %qwindex,
                    ?unsupported,
                    "qw_agg on a rollup index: aggregations on span_attributes.tx/rx other than min/max are unsupported there (the fields do not exist) and return NULL"
                );
            }
        }

        let body = json!({
            "query": a.query,
            "max_hits": 0,
            "start_timestamp": a.start_ts,
            "end_timestamp": a.end_ts,
            "aggs": aggs_json,
        });

        let provider = QwAggProvider::new(
            self.client.clone(),
            qwindex,
            body,
            a.dsl,
            a.strip_suffixes,
            a.compat,
            a.cache,
        )
        .map_err(|e| DataFusionError::External(e.into()))?;

        Ok(Arc::new(provider))
    }
}

/// `routed` is a rollup of `base` when it is `<base>_<digits>` (the
/// `metrics_idx` -> `metrics_idx_15` / `metrics_idx_60` naming of the rollup ETL).
/// Name-pattern based on purpose: no table name is hardcoded.
fn is_rollup_of(base: &str, routed: &str) -> bool {
    routed
        .strip_prefix(base)
        .and_then(|rest| rest.strip_prefix('_'))
        .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
}

/// Counter fields that exist as bare names only in the raw index.
const RAW_COUNTER_FIELDS: [&str; 2] = ["span_attributes.tx", "span_attributes.rx"];

/// Rewrite `min`/`max` on `span_attributes.tx|rx` to the rollup's
/// `<field>_min` / `<field>_max` (recursively, through sub-aggregations).
/// Returns `"<kind>:<field>"` for every other aggregation kind on those
/// fields: they cannot be mapped and are left untouched.
fn remap_counter_fields_for_rollup(v: &mut Value) -> Vec<String> {
    fn walk(v: &mut Value, out: &mut Vec<String>) {
        let Value::Object(map) = v else { return };
        for (key, val) in map.iter_mut() {
            if let Value::Object(spec) = val {
                if let Some(Value::String(f)) = spec.get("field") {
                    if RAW_COUNTER_FIELDS.contains(&f.as_str()) {
                        match key.as_str() {
                            "min" => {
                                let nf = format!("{f}_min");
                                spec.insert("field".into(), Value::String(nf));
                            }
                            "max" => {
                                let nf = format!("{f}_max");
                                spec.insert("field".into(), Value::String(nf));
                            }
                            // `terms`/`histogram` on tx/rx are not counters.
                            "terms" | "histogram" | "date_histogram" | "range" => {}
                            other => out.push(format!("{other}:{f}")),
                        }
                        continue;
                    }
                }
            }
            walk(val, out);
        }
    }
    let mut out = Vec::new();
    walk(v, &mut out);
    out
}

// ---------------- tests ----------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggs_dsl::expected_columns_from_dsl;
    use serde_json::json;

    fn agg_obj(v: Value) -> Map<String, Value> {
        v.as_object().unwrap().clone()
    }

    #[test]
    fn flatten_histogram_with_metric_strip_suffixes() {
        // aggregations: { "1": { buckets: [ {key, doc_count, "2":{value}}, ... ] } }
        let aggs = agg_obj(json!({
            "1": {
                "buckets": [
                    { "key": 1700000000000_i64, "doc_count": 5, "2": { "value": 99.5 } },
                    { "key": 1700060000000_i64, "doc_count": 3, "2": { "value": 88.0 } }
                ]
            }
        }));
        let rows = flatten_aggregations(&aggs, true, &HashSet::new());
        assert_eq!(rows.len(), 2);
        let r0 = rows[0].as_object().unwrap();
        assert_eq!(r0["1"], json!(1700000000000_i64));
        assert_eq!(r0["2"], json!(99.5));
        let r1 = rows[1].as_object().unwrap();
        assert_eq!(r1["1"], json!(1700060000000_i64));
        assert_eq!(r1["2"], json!(88.0));
    }

    #[test]
    fn flatten_histogram_no_strip_suffixes_v01() {
        let aggs = agg_obj(json!({
            "1": {
                "buckets": [
                    { "key": 100_i64, "key_as_string": "2026-01-01", "2": { "value": 7 } }
                ]
            }
        }));
        let rows = flatten_aggregations(&aggs, false, &HashSet::new());
        let r = rows[0].as_object().unwrap();
        assert_eq!(r["1/key"], json!(100_i64));
        assert_eq!(r["1/key_as_string"], json!("2026-01-01"));
        assert_eq!(r["2/value"], json!(7));
    }

    #[test]
    fn doc_count_fix_ids_detects_self_referential_value_count() {
        // terms(id="1", field=host) -> count(id="2", field=host): metric "2"
        // counts the exact field "1" groups by -> flagged.
        let request = json!({
            "1": {
                "terms": { "field": "host", "size": 10 },
                "aggs": {
                    "2": { "value_count": { "field": "host" } }
                }
            }
        });
        let ids = doc_count_fix_ids(&request);
        assert_eq!(ids, HashSet::from(["2".to_string()]));
    }

    #[test]
    fn doc_count_fix_ids_ignores_different_field_and_other_metric_kinds() {
        let request = json!({
            "1": {
                "terms": { "field": "host", "size": 10 },
                "aggs": {
                    "2": { "value_count": { "field": "protocol" } }, // different field
                    "3": { "sum": { "field": "host" } }, // not value_count
                    "4": { "max": { "field": "bytes" } }
                }
            }
        });
        assert!(doc_count_fix_ids(&request).is_empty());
    }

    #[test]
    fn doc_count_fix_ids_recurses_into_nested_terms() {
        // terms(1, field=host) -> terms(2, field=proto) -> count(3, field=proto)
        let request = json!({
            "1": {
                "terms": { "field": "host", "size": 10 },
                "aggs": {
                    "2": {
                        "terms": { "field": "proto", "size": 5 },
                        "aggs": {
                            "3": { "value_count": { "field": "proto" } }
                        }
                    }
                }
            }
        });
        let ids = doc_count_fix_ids(&request);
        assert_eq!(ids, HashSet::from(["3".to_string()]));
    }

    #[test]
    fn flatten_substitutes_doc_count_for_self_referential_count() {
        // terms(id="1", field=host) -> count(id="2", field=host), the exact
        // bug from internal notes's 2026-09-13 Engine Audit: Quickwit's value_count
        // on the grouping field itself comes back 0.0 despite real documents.
        let aggs = agg_obj(json!({
            "1": {
                "buckets": [
                    { "key": "host-a", "doc_count": 7, "2": { "value": 0.0 } },
                    { "key": "host-b", "doc_count": 3, "2": { "value": 0.0 } }
                ]
            }
        }));
        let fix_ids = HashSet::from(["2".to_string()]);
        let rows = flatten_aggregations(&aggs, true, &fix_ids);
        assert_eq!(rows.len(), 2);
        let r0 = rows[0].as_object().unwrap();
        assert_eq!(r0["1"], json!("host-a"));
        assert_eq!(r0["2"], json!(7)); // doc_count, not the broken value_count 0.0
        let r1 = rows[1].as_object().unwrap();
        assert_eq!(r1["2"], json!(3));
    }

    #[test]
    fn flatten_doc_count_fix_does_not_affect_unrelated_metrics() {
        // Same shape, but id "3" (a real sum, untouched) sits alongside the
        // fixed-up count "2" -- only "2" should change.
        let aggs = agg_obj(json!({
            "1": {
                "buckets": [
                    { "key": "host-a", "doc_count": 7, "2": { "value": 0.0 }, "3": { "value": 123.5 } }
                ]
            }
        }));
        let fix_ids = HashSet::from(["2".to_string()]);
        let rows = flatten_aggregations(&aggs, true, &fix_ids);
        let r0 = rows[0].as_object().unwrap();
        assert_eq!(r0["2"], json!(7));
        assert_eq!(r0["3"], json!(123.5));
    }

    #[test]
    fn flatten_nested_terms_cartesian_rows() {
        // histogram(1) → terms(2) → terms(3) → max(4)
        let aggs = agg_obj(json!({
            "1": {
                "buckets": [
                    {
                        "key": 1_i64,
                        "2": {
                            "buckets": [
                                {
                                    "key": "host-a",
                                    "3": {
                                        "buckets": [
                                            { "key": "tcp", "4": { "value": 10 } },
                                            { "key": "udp", "4": { "value": 20 } }
                                        ]
                                    }
                                },
                                {
                                    "key": "host-b",
                                    "3": {
                                        "buckets": [
                                            { "key": "tcp", "4": { "value": 30 } }
                                        ]
                                    }
                                }
                            ]
                        }
                    }
                ]
            }
        }));
        let rows = flatten_aggregations(&aggs, true, &HashSet::new());
        // 1 hist × (2 host) → host-a 2 proto + host-b 1 proto = 3 satır.
        assert_eq!(rows.len(), 3);
        // her satırda 1, 2, 3, 4 var
        for row in &rows {
            let r = row.as_object().unwrap();
            assert!(r.contains_key("1"));
            assert!(r.contains_key("2"));
            assert!(r.contains_key("3"));
            assert!(r.contains_key("4"));
        }
        // Cartesian sıra: ilk iki host-a (tcp=10, udp=20), üçüncü host-b (tcp=30).
        let r0 = rows[0].as_object().unwrap();
        assert_eq!(r0["2"], json!("host-a"));
        assert_eq!(r0["3"], json!("tcp"));
        assert_eq!(r0["4"], json!(10));
    }

    #[test]
    fn flatten_only_metrics_no_buckets() {
        // histogram olmaksızın root-level metrik(ler) — tek satır.
        let aggs = agg_obj(json!({
            "1": { "value": 42 },
            "2": { "value": 99.5 }
        }));
        let rows = flatten_aggregations(&aggs, true, &HashSet::new());
        assert_eq!(rows.len(), 1);
        let r = rows[0].as_object().unwrap();
        assert_eq!(r["1"], json!(42));
        assert_eq!(r["2"], json!(99.5));
    }

    #[test]
    fn flatten_empty_aggregations_no_rows() {
        let aggs = Map::new();
        let rows = flatten_aggregations(&aggs, true, &HashSet::new());
        assert_eq!(rows.len(), 1);
        // boş agg map → has_bucket=false, current_row boş → tek "boş satır".
        let r = rows[0].as_object().unwrap();
        assert!(r.is_empty());
    }

    #[test]
    fn empty_dsl_schema_strip_suffixes_hist_terms_metric() {
        use datafusion::arrow::datatypes::DataType;
        let dsl = "[ histogram(field=ts, interval=1m, id=date), \
                    terms(field=host, size=10, id=h), \
                    max(field=score, id=m) ]";
        let cols = expected_columns_from_dsl(dsl, true, false).expect("dsl parse");
        let names: Vec<&str> = cols.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(names, vec!["date", "date_str", "h", "h_str", "m"]);
        let types: Vec<&DataType> = cols.iter().map(|(_, t)| t).collect();
        assert_eq!(types[0], &DataType::Int64); // hist key timestamp
        assert_eq!(types[1], &DataType::Utf8); // hist key_as_string
        assert_eq!(types[2], &DataType::Utf8); // terms key
        assert_eq!(types[3], &DataType::Utf8); // terms key_as_string
        assert_eq!(types[4], &DataType::Float64); // metric value
    }

    #[test]
    fn empty_dsl_schema_no_strip_suffixes() {
        let dsl = "[ histogram(field=ts, interval=1m, id=1), max(field=score, id=2) ]";
        let cols = expected_columns_from_dsl(dsl, false, false).expect("dsl parse");
        let names: Vec<&str> = cols.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(names, vec!["1/key", "1/key_as_string", "2/value"]);
    }

    #[test]
    fn empty_dsl_schema_compat_all_utf8() {
        use datafusion::arrow::datatypes::DataType;
        let dsl = "[ histogram(field=ts, interval=1m, id=date), max(field=score, id=m) ]";
        let cols = expected_columns_from_dsl(dsl, true, true).expect("dsl parse");
        for (_, dt) in &cols {
            assert_eq!(dt, &DataType::Utf8, "compat=true tüm kolonlar Utf8");
        }
    }

    #[test]
    fn empty_dsl_schema_passthrough_json_returns_none() {
        // JSON passthrough için boş — caller _empty sentinel'a düşer.
        let cols = expected_columns_from_dsl("{}", true, false).expect("json passthrough");
        assert!(cols.is_empty());
    }

    // ── grok #21: `qw_agg` accepts Utf8View literals like `qw_raw` does ──

    fn view(s: &str) -> Expr {
        Expr::Literal(ScalarValue::Utf8View(Some(s.to_string())), None)
    }

    /// Every string-typed argument as `Utf8View` (what `CAST(... AS VARCHAR)`
    /// folds to): index, dsl, start/end as text, query, compat,
    /// strip_suffixes, cache, enable_history, history_index, cutoff as text.
    #[test]
    fn grok21_qw_agg_args_accept_utf8view() {
        let args = vec![
            view("big"),
            view("[count(field=host, id=1)]"),
            view("100"),
            view("200"),
            view("host:a"),
            view("true"),
            view("false"),
            view("false"),
            view("true"),
            view("big-history"),
            view("3"),
        ];
        let a = AggArgs::from_exprs(&args, None).expect("Utf8View arguments must parse");
        assert_eq!(a.qwindex, "big");
        assert_eq!(a.dsl, "[count(field=host, id=1)]");
        assert_eq!((a.start_ts, a.end_ts), (100, 200));
        assert_eq!(a.query, "host:a");
        assert!(a.compat && !a.strip_suffixes && !a.cache);
        assert_eq!(a.enable_history, Some(true));
        assert_eq!(a.history_index.as_deref(), Some("big-history"));
        assert_eq!(a.history_cutoff_hours, Some(3));
    }

    /// The same through SQL: `CAST('big' AS VARCHAR)` plans (lazy provider,
    /// no HTTP at planning time).
    #[tokio::test]
    async fn grok21_qw_agg_with_cast_varchar_arguments_plans() {
        let client = Arc::new(
            QuickwitClient::new(
                "http://127.0.0.1:9",
                std::time::Duration::from_secs(1),
                std::time::Duration::from_secs(1),
                None,
                0,
                crate::client::CacheBackendKind::Moka,
            )
            .unwrap(),
        );
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.register_udtf(
            "qw_agg",
            Arc::new(QwAggTvf::new(client, None, false, None, None)),
        );
        let sql = "SELECT * FROM qw_agg(CAST('big' AS VARCHAR), \
                   CAST('[count(field=host, id=1)]' AS VARCHAR), 0, 100)";
        ctx.sql(sql)
            .await
            .expect("qw_agg with CAST(.. AS VARCHAR) arguments must plan");
    }

    // ── N11: history routing on an i64-extreme window ──

    /// `end_ts - start_ts` overflowed i64 (wrapped in release, panicked
    /// under `overflow-checks`). The window now saturates, so an absurdly
    /// long window routes to history like any window above the cutoff.
    #[test]
    fn n11_qw_agg_extreme_window_routes_without_overflow() {
        let client = Arc::new(
            QuickwitClient::new(
                "http://127.0.0.1:9",
                std::time::Duration::from_secs(1),
                std::time::Duration::from_secs(1),
                None,
                0,
                crate::client::CacheBackendKind::Moka,
            )
            .unwrap(),
        );
        let tvf = QwAggTvf::new(client, None, true, Some(json!("big-history")), Some(3));
        let lit = |v: i64| Expr::Literal(ScalarValue::Int64(Some(v)), None);
        let s = |v: &str| Expr::Literal(ScalarValue::Utf8(Some(v.to_string())), None);
        let provider = tvf
            .call(&[
                s("big"),
                s("[count(field=host, id=1)]"),
                lit(i64::MIN),
                lit(i64::MAX),
            ])
            .expect("extreme window must not fail or panic");
        let p = provider.as_any().downcast_ref::<QwAggProvider>().unwrap();
        assert_eq!(p.qwindex, "big-history");
    }

    // ── Nesting limit (pinned): deep JSON aggs is a Plan error, not a panic ──

    #[test]
    fn nesting_deep_json_aggs_argument_is_a_plan_error() {
        let client = Arc::new(
            QuickwitClient::new(
                "http://127.0.0.1:9",
                std::time::Duration::from_secs(1),
                std::time::Duration::from_secs(1),
                None,
                0,
                crate::client::CacheBackendKind::Moka,
            )
            .unwrap(),
        );
        let tvf = QwAggTvf::new(client, None, false, None, None);
        let deep = format!("{}1{}", r#"{"a":"#.repeat(300), "}".repeat(300));
        let s = |v: &str| Expr::Literal(ScalarValue::Utf8(Some(v.to_string())), None);
        let lit = |v: i64| Expr::Literal(ScalarValue::Int64(Some(v)), None);
        let err = tvf
            .call(&[s("big"), s(&deep), lit(0), lit(100)])
            .unwrap_err();
        assert!(matches!(err, DataFusionError::Plan(_)), "{err}");
        assert!(err.to_string().contains("recursion limit"), "{err}");
    }

    #[test]
    fn empty_record_batch_typed_columns() {
        use crate::schema::build_empty_record_batch;
        use datafusion::arrow::datatypes::DataType;
        let cols = vec![
            ("date".to_string(), DataType::Int64),
            ("h".to_string(), DataType::Utf8),
            ("m".to_string(), DataType::Float64),
        ];
        let batch = build_empty_record_batch(&cols).expect("build empty");
        assert_eq!(batch.num_rows(), 0);
        assert_eq!(batch.num_columns(), 3);
        let schema = batch.schema();
        assert_eq!(schema.field(0).name(), "date");
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
        assert_eq!(schema.field(2).name(), "m");
        assert_eq!(schema.field(2).data_type(), &DataType::Float64);
    }
}

#[cfg(test)]
mod rollup_remap_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn rollup_name_pattern() {
        assert!(is_rollup_of("metrics_idx", "metrics_idx_15"));
        assert!(is_rollup_of("metrics_idx", "metrics_idx_60"));
        assert!(!is_rollup_of("metrics_idx", "metrics_idx"));
        assert!(!is_rollup_of("metrics_idx", "metrics_idx_hist"));
        assert!(!is_rollup_of("metrics_idx", "metrics_idx_"));
        assert!(!is_rollup_of("metrics_idx", "other_15"));
        assert!(!is_rollup_of("metrics_idx", "big-history"));
    }

    #[test]
    fn min_max_on_counters_are_remapped_through_sub_aggs() {
        let mut v = json!({
            "6": {"histogram": {"field": "span_start_timestamp_nanos", "interval": 900000},
                  "aggs": {
                    "2": {"min": {"field": "span_attributes.tx"}},
                    "21": {"max": {"field": "span_attributes.tx"}},
                    "3": {"min": {"field": "span_attributes.rx"}},
                    "4": {"max": {"field": "span_attributes.rx"}},
                    "41": {"max": {"field": "span_start_timestamp_nanos"}},
                    "5": {"terms": {"field": "span_attributes.h", "size": 9}}
                  }}
        });
        let bad = remap_counter_fields_for_rollup(&mut v);
        assert!(bad.is_empty());
        let a = &v["6"]["aggs"];
        assert_eq!(a["2"]["min"]["field"], "span_attributes.tx_min");
        assert_eq!(a["21"]["max"]["field"], "span_attributes.tx_max");
        assert_eq!(a["3"]["min"]["field"], "span_attributes.rx_min");
        assert_eq!(a["4"]["max"]["field"], "span_attributes.rx_max");
        assert_eq!(a["41"]["max"]["field"], "span_start_timestamp_nanos");
        assert_eq!(a["5"]["terms"]["field"], "span_attributes.h");
    }

    #[test]
    fn unmappable_aggregations_are_reported_and_untouched() {
        let mut v = json!({"1": {"avg": {"field": "span_attributes.tx"}},
                           "2": {"sum": {"field": "span_attributes.rx"}}});
        let mut bad = remap_counter_fields_for_rollup(&mut v);
        bad.sort();
        assert_eq!(
            bad,
            vec!["avg:span_attributes.tx", "sum:span_attributes.rx"]
        );
        assert_eq!(v["1"]["avg"]["field"], "span_attributes.tx");
    }
}
