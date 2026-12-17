//! R09a: lazy `TableProvider` — `prom_instant` / `prom_query` TVF'leri için
//! filter-aware fetch. Eski TVF'ler `MemTable`'ı sync `block_in_place` ile
//! eager kuruyordu; bu provider fetch'i `scan()` async yoluna taşır ve
//! `metric_name = 'X'` Eq filter'ı + `labels LIKE '%"k":"v"%'` JSON
//! pattern'lerini PromQL'e push eder.
//!
//! **Pushdown kuralları**:
//! - `metric_name Eq Lit` filter'ı `__name__="X"` olarak matcher
//!   listesine eklenir.
//! - `labels LIKE '%"<key>":"<value>"%'` (negated/case-insensitive
//!   olmayan) JSON pattern'i `<key>="<value>"` matcher'ı olarak
//!   eklenir. `labels` kolonu BTreeMap → sıralı JSON üretiyor;
//!   pattern'in ortada olduğu durumlar Grafana panel SQL'leri için
//!   yaygın.
//! - Augmentation **sadece** kullanıcı PromQL'i pure `{...}` matcher
//!   (function call yok) şeklindeyse uygulanır. Diğer şekillerde
//!   (`up`, `up{job="api"}`, `rate(...)`, `sum(...)`) augmentation
//!   atlanır — yanlış server-side filtreye yol açmasın.
//! - Filter her halükârda `Inexact` olarak rapor edilir → DataFusion
//!   downstream'de re-apply eder; augmentation isabet etmediyse veriyi
//!   doğru filtreler.
//!
//! Provider iki varyant: `PromInstantProvider` (vector) ve
//! `PromRangeProvider` (matrix). Schema her ikisinde de
//! `tvf::prom_schema()` (4 kolon: metric_name, labels, timestamp, value).

use std::any::Any;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::ScalarValue;
use datafusion::datasource::{MemTable, TableType};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::{Expr, Operator, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;

use crate::client::PrometheusClient;
use crate::tvf::{prom_schema, to_record_batch};

#[derive(Debug)]
pub struct PromInstantProvider {
    client: Arc<PrometheusClient>,
    query: String,
    time_secs: Option<f64>,
}

impl PromInstantProvider {
    pub fn new(client: Arc<PrometheusClient>, query: String, time_secs: Option<f64>) -> Self {
        Self {
            client,
            query,
            time_secs,
        }
    }
}

#[async_trait]
impl TableProvider for PromInstantProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn schema(&self) -> SchemaRef {
        prom_schema()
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
        let augmented = augment_query(&self.query, filters);
        let data = self
            .client
            .instant_query(&augmented, self.time_secs)
            .await
            .map_err(|e| DataFusionError::External(e.into()))?;
        let batch = to_record_batch(data)?;
        let mem = MemTable::try_new(batch.schema(), vec![vec![batch]])?;
        mem.scan(state, projection, filters, limit).await
    }
}

#[derive(Debug)]
pub struct PromRangeProvider {
    client: Arc<PrometheusClient>,
    query: String,
    start_secs: f64,
    end_secs: f64,
    step: String,
}

impl PromRangeProvider {
    pub fn new(
        client: Arc<PrometheusClient>,
        query: String,
        start_secs: f64,
        end_secs: f64,
        step: String,
    ) -> Self {
        Self {
            client,
            query,
            start_secs,
            end_secs,
            step,
        }
    }
}

#[async_trait]
impl TableProvider for PromRangeProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn schema(&self) -> SchemaRef {
        prom_schema()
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
        let augmented = augment_query(&self.query, filters);
        let data = self
            .client
            .range_query(&augmented, self.start_secs, self.end_secs, &self.step)
            .await
            .map_err(|e| DataFusionError::External(e.into()))?;
        let batch = to_record_batch(data)?;
        let mem = MemTable::try_new(batch.schema(), vec![vec![batch]])?;
        mem.scan(state, projection, filters, limit).await
    }
}

/// `metric_name = '<lit>'` (sol/sağ literal toleranslı) filter'ı tanı.
fn match_metric_name_eq(expr: &Expr) -> Option<String> {
    let (col, lit) = match expr {
        Expr::BinaryExpr(b) if b.op == Operator::Eq => match (&*b.left, &*b.right) {
            (Expr::Column(c), Expr::Literal(s, _)) => (c.name.as_str(), s),
            (Expr::Literal(s, _), Expr::Column(c)) => (c.name.as_str(), s),
            _ => return None,
        },
        _ => return None,
    };
    if col != "metric_name" {
        return None;
    }
    match lit {
        ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) => Some(s.clone()),
        _ => None,
    }
}

/// `labels LIKE '%"<key>":"<value>"%'` JSON pattern'ini tanı; `(key,
/// value)` döndürür. Negated/case-insensitive LIKE veya `<key>`/`<value>`
/// içinde `"` olan pattern'ler kabul edilmez.
fn match_labels_like_for_label(expr: &Expr) -> Option<(String, String)> {
    let Expr::Like(like) = expr else {
        return None;
    };
    if like.negated || like.case_insensitive {
        return None;
    }
    match like.expr.as_ref() {
        Expr::Column(c) if c.name == "labels" => {}
        _ => return None,
    }
    let pattern = match like.pattern.as_ref() {
        Expr::Literal(ScalarValue::Utf8(Some(s)), _)
        | Expr::Literal(ScalarValue::LargeUtf8(Some(s)), _) => s.as_str(),
        _ => return None,
    };
    // %"key":"value"%  — `key` ve `value` `"` içermemeli.
    let inner = pattern.strip_prefix('%')?.strip_suffix('%')?;
    let inner = inner.strip_prefix('"')?;
    let (key, rest) = inner.split_once("\":\"")?;
    let value = rest.strip_suffix('"')?;
    if key.contains('"') || value.contains('"') {
        return None;
    }
    Some((key.to_string(), value.to_string()))
}

/// PromQL'de pure `{...}` matcher (function call yok) şartını sağlıyorsa
/// `metric_name = 'X'` ve `labels LIKE '%"k":"v"%'` filter'larından
/// türeyen matcher'ları enjekte et; aksi halde orijinal query'i
/// değiştirme.
fn augment_query(query: &str, filters: &[Expr]) -> String {
    let metric = filters.iter().find_map(match_metric_name_eq);
    let label_pairs: Vec<(String, String)> = filters
        .iter()
        .filter_map(match_labels_like_for_label)
        .collect();
    if metric.is_none() && label_pairs.is_empty() {
        return query.to_string();
    }
    let trimmed = query.trim();
    let augmentable = trimmed.starts_with('{')
        && trimmed.ends_with('}')
        && !trimmed.contains('(')
        && !trimmed.contains(')');
    if !augmentable {
        return query.to_string();
    }
    let inner = trimmed[1..trimmed.len() - 1].trim();
    let mut new_matchers: Vec<String> = Vec::new();
    if let Some(name) = metric {
        new_matchers.push(format!("__name__=\"{}\"", promql_escape_string(&name)));
    }
    for (k, v) in &label_pairs {
        new_matchers.push(format!("{}=\"{}\"", k, promql_escape_string(v)));
    }
    if !inner.is_empty() {
        new_matchers.push(inner.to_string());
    }
    format!("{{{}}}", new_matchers.join(", "))
}

/// PromQL string literal kaçışı: `\` ve `"` escape edilir.
fn promql_escape_string(s: &str) -> String {
    s.replace('\\', "\\\\").replace('"', "\\\"")
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::logical_expr::{col, lit};

    #[test]
    fn match_metric_name_eq_recognizes_pattern() {
        let e = col("metric_name").eq(lit("up"));
        assert_eq!(match_metric_name_eq(&e), Some("up".to_string()));
    }

    #[test]
    fn match_metric_name_eq_rejects_other_column() {
        let e = col("labels").eq(lit("x"));
        assert!(match_metric_name_eq(&e).is_none());
    }

    #[test]
    fn augment_pure_matcher_inserts_name() {
        let f = vec![col("metric_name").eq(lit("up"))];
        assert_eq!(
            augment_query(r#"{job="api"}"#, &f),
            r#"{__name__="up", job="api"}"#
        );
    }

    #[test]
    fn augment_empty_matcher_inserts_name() {
        let f = vec![col("metric_name").eq(lit("up"))];
        assert_eq!(augment_query("{}", &f), r#"{__name__="up"}"#);
    }

    #[test]
    fn augment_skips_function_call() {
        let f = vec![col("metric_name").eq(lit("up"))];
        assert_eq!(
            augment_query("rate(http_requests[5m])", &f),
            "rate(http_requests[5m])"
        );
    }

    #[test]
    fn augment_skips_metric_selector() {
        // `up{job="api"}` — already metric-bound; augmentation could
        // contradict, skip.
        let f = vec![col("metric_name").eq(lit("up"))];
        assert_eq!(augment_query(r#"up{job="api"}"#, &f), r#"up{job="api"}"#);
    }

    #[test]
    fn augment_no_filter_keeps_query() {
        assert_eq!(augment_query("up", &[]), "up");
    }

    #[test]
    fn promql_escape_quotes_and_backslashes() {
        assert_eq!(promql_escape_string(r#"a"b\c"#), r#"a\"b\\c"#);
    }

    #[test]
    fn match_labels_like_recognizes_simple_pattern() {
        let e = col("labels").like(lit(r#"%"job":"api"%"#));
        assert_eq!(
            match_labels_like_for_label(&e),
            Some(("job".to_string(), "api".to_string()))
        );
    }

    #[test]
    fn match_labels_like_rejects_other_column() {
        let e = col("metric_name").like(lit(r#"%"job":"api"%"#));
        assert!(match_labels_like_for_label(&e).is_none());
    }

    #[test]
    fn match_labels_like_rejects_negated() {
        let e = col("labels").not_like(lit(r#"%"job":"api"%"#));
        assert!(match_labels_like_for_label(&e).is_none());
    }

    #[test]
    fn augment_combines_metric_name_and_labels_like() {
        let f = vec![
            col("metric_name").eq(lit("up")),
            col("labels").like(lit(r#"%"job":"api"%"#)),
        ];
        assert_eq!(augment_query("{}", &f), r#"{__name__="up", job="api"}"#);
    }

    #[test]
    fn augment_two_label_likes() {
        let f = vec![
            col("labels").like(lit(r#"%"job":"api"%"#)),
            col("labels").like(lit(r#"%"instance":"a"%"#)),
        ];
        assert_eq!(augment_query("{}", &f), r#"{job="api", instance="a"}"#);
    }
}
