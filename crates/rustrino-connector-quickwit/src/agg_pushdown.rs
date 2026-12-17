//! R07 — Quickwit aggregation pushdown `OptimizerRule`.
//!
//! Düz SQL `SELECT proto, count(*) FROM qw.default."idx" WHERE ... GROUP BY proto`
//! sorgusunu, `Aggregate → [Projection] → [Filter] → TableScan(QwIndexProvider)`
//! desenini yakalayıp Quickwit'in **server-side aggregation** request'ine
//! çevirir. Böylece 10k ham doc çekip DataFusion belleğinde aggregate etmek
//! yerine (sessizce yanlış olabilir) aggregation Quickwit'e iner.
//!
//! ## Mekanik
//! 1. `find_qw_scan` — Aggregate'in altındaki QwIndexProvider TableScan'i bulur,
//!    araya giren `Filter` predicate'lerini + `scan.filters`'ı toplar.
//! 2. `extract_spec` — `group_expr` → terms/date_histogram, `aggr_expr` →
//!    sum/avg/min/max/count, WHERE → Tantivy query + start/end timestamp.
//!    fast-field/timestamp güvenlik kapısı; çevrilemeyen → `Unsupported`.
//! 3. `aggs_dsl` mini-language string'i üret → mevcut `QwAggProvider`'ı (DSL →
//!    schema + scan) doğrudan kullan. Yeni HTTP/flatten kodu yok.
//! 4. Replacement: `Projection(rename+cast id-kolonları → aggregate çıktı adları)
//!    → TableScan(QwAggProvider)`. `projection.schema() == aggregate.schema()`
//!    assert edilir (asla yanlış-schema plan üretilmez).
//!
//! Push edilemeyen aggregate (count(distinct), non-fast field, çevrilemeyen
//! WHERE, computed group key) → `RUSTRINO_QW_AGG_FALLBACK` (default `error`):
//! net plan-time hatası veya `scan` ile 10k-capped yaklaşık yola düşüş.

use std::sync::Arc;

use datafusion::catalog::TableProvider;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchemaRef, DataFusionError, Result as DfResult, ScalarValue};
use datafusion::datasource::default_table_source::DefaultTableSource;
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::{
    Aggregate, BinaryExpr, Cast, Expr, FetchType, Limit, LogicalPlan, LogicalPlanBuilder, Operator,
    TableScan, TableSource,
};
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};
use datafusion::prelude::{col, lit};
use serde_json::{json, Value};

use crate::agg_provider::QwAggProvider;
use crate::aggs_dsl::normalize_aggs;
use crate::index_provider::QwIndexProvider;
use crate::raw_provider::match_filter;
use crate::udf::{parse_qw_terms_hints, QW_TERMS_NAME};

/// Push edilemeyen aggregate'lerde davranış (`RUSTRINO_QW_AGG_FALLBACK`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FallbackMode {
    /// Net plan-time hatası (default) — correctness-first.
    Error,
    /// 10k-capped raw scan'e düş (opt-in yaklaşık sonuç).
    CappedScan,
}

impl FallbackMode {
    fn from_env() -> Self {
        match std::env::var("RUSTRINO_QW_AGG_FALLBACK")
            .unwrap_or_default()
            .to_ascii_lowercase()
            .as_str()
        {
            "scan" | "capped" | "capped_scan" | "cappedscan" => FallbackMode::CappedScan,
            _ => FallbackMode::Error,
        }
    }
}

/// R07 aggregation-pushdown optimizer kuralı.
#[derive(Debug)]
pub struct QwAggPushdownRule {
    fallback: FallbackMode,
    terms_size: i64,
}

impl Default for QwAggPushdownRule {
    fn default() -> Self {
        Self {
            fallback: FallbackMode::Error,
            terms_size: 10_000,
        }
    }
}

impl QwAggPushdownRule {
    /// Env'den yapılandır: `RUSTRINO_QW_AGG_FALLBACK` + `RUSTRINO_QW_AGG_TERMS_SIZE`.
    pub fn from_env() -> Self {
        let terms_size = std::env::var("RUSTRINO_QW_AGG_TERMS_SIZE")
            .ok()
            .and_then(|v| v.parse::<i64>().ok())
            .filter(|n| *n > 0)
            .unwrap_or(10_000);
        Self {
            fallback: FallbackMode::from_env(),
            terms_size,
        }
    }

    #[cfg(test)]
    fn with(fallback: FallbackMode, terms_size: i64) -> Self {
        Self {
            fallback,
            terms_size,
        }
    }
}

/// Pushdown başarısız olma nedeni.
enum PushdownReject {
    /// Bu plan/şekil bizim ilgi alanımız değil — planı **değiştirmeden** geç,
    /// asla hata verme (ör. Quickwit tablosu değil, computed Projection).
    NotApplicable,
    /// Quickwit tablosu üstünde aggregate ama Tier-1 sadık çeviremiyor —
    /// fallback moduna göre hata ver veya capped-scan'e düş.
    Unsupported(String),
}

/// Çıkarımın iç sonucu (node borrow'larını owned hale getirmek için).
enum Outcome {
    Replaced(Box<LogicalPlan>),
    NotApplicable,
    Unsupported { qwindex: String, reason: String },
}

#[derive(Debug, Clone)]
enum GroupKind {
    Terms,
    DateHistogram { interval: String },
}

#[derive(Debug, Clone)]
struct GroupKey {
    field: String,
    kind: GroupKind,
    id: String,
    /// Per-key terms `size` override from `qw_terms(col, 'size=N')`.
    terms_size_hint: Option<i64>,
    /// Per-key `min_doc_count` from `qw_terms(col, 'min=M')`.
    terms_min_count: Option<i64>,
    terms_missing: Option<String>,
}

#[derive(Debug, Clone)]
struct MetricSpec {
    dsl_fn: &'static str, // sum|avg|min|max|count
    field: String,
    id: String,
}

struct AggSpec {
    groups: Vec<GroupKey>,
    metrics: Vec<MetricSpec>,
    query: String,
    start_ts: Option<i64>,
    end_ts: Option<i64>,
    /// Predicates that could not be translated to Tantivy; re-applied as a
    /// Filter node on top of the pushed-down result (correct but less efficient).
    residual: Vec<Expr>,
}

impl OptimizerRule for QwAggPushdownRule {
    fn name(&self) -> &str {
        "rustrino_qw_agg_pushdown"
    }
    fn supports_rewrite(&self) -> bool {
        true
    }
    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> DfResult<Transformed<LogicalPlan>> {
        plan.transform_down(|node| self.try_rewrite_node(node))
    }
}

impl QwAggPushdownRule {
    fn try_rewrite_node(&self, node: LogicalPlan) -> DfResult<Transformed<LogicalPlan>> {
        if let Some(result) = try_repair_stranded_qw_terms_filter(&node)? {
            return Ok(result);
        }
        // Detect node kind and extract limit_hint before any borrows.
        // Two patterns we handle:
        //   A) Aggregate(...)                      — direct aggregate pushdown
        //   B) Limit(fetch=n, Aggregate(...))       — embed n as first terms size
        enum NodeKind {
            DirectAggregate,
            LimitWrapped(i64),
        }
        let kind = match &node {
            LogicalPlan::Aggregate(_) => NodeKind::DirectAggregate,
            LogicalPlan::Limit(lim) if matches!(lim.input.as_ref(), LogicalPlan::Aggregate(_)) => {
                match lim.get_fetch_type() {
                    Ok(FetchType::Literal(Some(n))) if n > 0 => NodeKind::LimitWrapped(n as i64),
                    _ => return Ok(Transformed::no(node)),
                }
            }
            _ => return Ok(Transformed::no(node)),
        };
        let limit_hint: Option<i64> = match &kind {
            NodeKind::LimitWrapped(n) => Some(*n),
            NodeKind::DirectAggregate => None,
        };

        // Borrow the inner Aggregate; all borrows end before `node` is moved below.
        let outcome = {
            let agg = match &node {
                LogicalPlan::Aggregate(a) => a,
                LogicalPlan::Limit(lim) => match lim.input.as_ref() {
                    LogicalPlan::Aggregate(a) => a,
                    _ => unreachable!(),
                },
                _ => unreachable!(),
            };
            let Some((scan, predicates)) = find_qw_scan(&agg.input) else {
                return Ok(Transformed::no(node));
            };
            let Some(provider_arc) = downcast_qw_provider(scan) else {
                return Ok(Transformed::no(node));
            };
            let provider = provider_arc
                .as_any()
                .downcast_ref::<QwIndexProvider>()
                .expect("downcast_qw_provider QwIndexProvider doğruladı");

            let qwindex = provider.qwindex().to_string();
            match self.build_replacement(agg, scan, &predicates, provider, limit_hint) {
                Ok(plan) => Outcome::Replaced(Box::new(plan)),
                Err(PushdownReject::NotApplicable) => Outcome::NotApplicable,
                Err(PushdownReject::Unsupported(reason)) => {
                    Outcome::Unsupported { qwindex, reason }
                }
            }
        };

        match outcome {
            Outcome::Replaced(pushed) => {
                // For Limit(Aggregate), wrap the pushed plan back in the Limit.
                // The terms size already ≤ fetch, so Limit is effectively a no-op,
                // but we preserve it for query-plan correctness.
                let result = match node {
                    LogicalPlan::Limit(lim) => LogicalPlan::Limit(Limit {
                        skip: lim.skip,
                        fetch: lim.fetch,
                        input: std::sync::Arc::new(*pushed),
                    }),
                    other_node => {
                        drop(other_node); // was Aggregate — discard
                        *pushed
                    }
                };
                Ok(Transformed::yes(result))
            }
            Outcome::NotApplicable => Ok(Transformed::no(node)),
            Outcome::Unsupported { qwindex, reason } => match self.fallback {
                FallbackMode::CappedScan => Ok(Transformed::no(node)),
                FallbackMode::Error => Err(DataFusionError::Plan(format!(
                    "aggregation over Quickwit index `{qwindex}` cannot be pushed down: {reason}. \
                     Rewrite using qw_agg('{qwindex}', '<dsl>'), reduce GROUP BY cardinality, or \
                     set RUSTRINO_QW_AGG_FALLBACK=scan to allow the 10k-capped in-memory path."
                ))),
            },
        }
    }

    fn build_replacement(
        &self,
        agg: &Aggregate,
        scan: &TableScan,
        predicates: &[Expr],
        provider: &QwIndexProvider,
        limit_hint: Option<i64>,
    ) -> Result<LogicalPlan, PushdownReject> {
        let mut spec = self.extract_spec(agg, predicates, provider)?;

        // --- DSL üret + her group/metric'e deterministik id ata ---
        let mut dsl_parts: Vec<String> = Vec::new();
        let mut next_id = 1i64;
        // Histogram önce (Quickwit'te en dış bucket).
        for gk in spec.groups.iter_mut() {
            if let GroupKind::DateHistogram { interval } = &gk.kind {
                gk.id = next_id.to_string();
                next_id += 1;
                dsl_parts.push(format!(
                    "histogram(field={}, interval={}, id={})",
                    gk.field, interval, gk.id
                ));
            }
        }
        // Sonra terms (group sırasını koruyarak).
        // Size önceliği: per-key qw_terms() hint > LIMIT hint (ilk terms) > env default.
        let mut first_terms = true;
        for gk in spec.groups.iter_mut() {
            if matches!(gk.kind, GroupKind::Terms) {
                gk.id = next_id.to_string();
                next_id += 1;
                let size = gk
                    .terms_size_hint
                    .or(if first_terms { limit_hint } else { None })
                    .unwrap_or(self.terms_size);
                first_terms = false;
                let min_part = gk
                    .terms_min_count
                    .map(|m| format!(", min={m}"))
                    .unwrap_or_default();
                let missing_part = gk
                    .terms_missing
                    .as_ref()
                    .map(|m| format!(", missing='{m}'"))
                    .unwrap_or_default();
                dsl_parts.push(format!(
                    "terms(field={}, size={}{}{}, id={})",
                    gk.field, size, min_part, missing_part, gk.id
                ));
            }
        }
        // Sonra metrikler.
        for m in spec.metrics.iter_mut() {
            m.id = next_id.to_string();
            next_id += 1;
            dsl_parts.push(format!("{}(field={}, id={})", m.dsl_fn, m.field, m.id));
        }
        if dsl_parts.is_empty() {
            return Err(PushdownReject::NotApplicable);
        }
        let dsl = format!("[{}]", dsl_parts.join(", "));

        let normalized = normalize_aggs(&dsl)
            .map_err(|e| PushdownReject::Unsupported(format!("DSL derleme hatası: {e}")))?;
        let aggs_json: Value = serde_json::from_str(&normalized)
            .map_err(|e| PushdownReject::Unsupported(format!("aggs JSON parse: {e}")))?;

        // --- request body (time-range varsa ekle, yoksa tam retention) ---
        let mut body = json!({
            "query": spec.query,
            "max_hits": 0,
            "aggs": aggs_json,
        });
        if let Some(s) = spec.start_ts {
            body["start_timestamp"] = json!(s);
        }
        if let Some(e) = spec.end_ts {
            body["end_timestamp"] = json!(e);
        }

        // --- mevcut QwAggProvider'ı reuse et (strip_suffixes=true → id-isimli) ---
        let agg_provider = QwAggProvider::new(
            provider.client(),
            provider.qwindex().to_string(),
            body,
            dsl,
            true,
            false,
            provider.cache_enabled(),
        )
        .map_err(|e| PushdownReject::Unsupported(format!("agg provider: {e}")))?;

        let source: Arc<dyn TableSource> = Arc::new(DefaultTableSource::new(
            Arc::new(agg_provider) as Arc<dyn TableProvider>,
        ));
        let scan_plan = LogicalPlanBuilder::scan(scan.table_name.clone(), source, None)
            .and_then(|b| b.build())
            .map_err(|e| PushdownReject::Unsupported(format!("scan build: {e}")))?;

        // --- Projection: id-kolonları → aggregate çıktı kolonları ---
        // Çıktı adı/qualifier/tip'i doğrudan aggregate schema'sından al; böylece
        // üstteki düğümler (HAVING, dış Projection, count(*) yeniden adlandırması)
        // `idx.proto` gibi qualified referansları çözebilir.
        let mut proj_exprs: Vec<Expr> = Vec::with_capacity(spec.groups.len() + spec.metrics.len());
        // Raw pre-aggregation scan field name (e.g. "span_attributes.h", the name
        // a residual WHERE/JOIN predicate pushed down from outside this subquery
        // would still reference) -> the aliased output column name this key
        // projects to (e.g. "qw_terms(qw.default.metrics_idx.span_attributes.h,...)",
        // DataFusion's default name for an un-aliased GROUP BY expression). A
        // residual predicate's Column leaf needs this rename, not just qualifier
        // stripping, or it resolves against a schema that no longer has a field
        // with the raw name — see `field_rename` use below.
        let mut field_rename: std::collections::HashMap<String, String> =
            std::collections::HashMap::new();
        let mut out_idx = 0usize;
        for gk in &spec.groups {
            let (qualifier, field) = agg.schema.qualified_field(out_idx);
            let out_type = field.data_type().clone();
            let src = col(gk.id.as_str());
            let expr = match &gk.kind {
                // histogram key Int64-ms → Timestamp: ms*1e6 = ns.
                GroupKind::DateHistogram { .. } => cast_expr(src * lit(1_000_000i64), out_type),
                // terms key Utf8 → out_type (text=Utf8 no-op / numeric=parse).
                GroupKind::Terms => cast_expr(src, out_type),
            };
            proj_exprs.push(expr.alias_qualified(qualifier.cloned(), field.name()));
            field_rename.insert(gk.field.clone(), field.name().clone());
            out_idx += 1;
        }
        for m in &spec.metrics {
            let (qualifier, field) = agg.schema.qualified_field(out_idx);
            // metric Float64 → out_type (count/sum-int=Int64, avg/f64=Float64).
            let expr = cast_expr(col(m.id.as_str()), field.data_type().clone());
            proj_exprs.push(expr.alias_qualified(qualifier.cloned(), field.name()));
            out_idx += 1;
        }

        let projected = LogicalPlanBuilder::from(scan_plan)
            .project(proj_exprs)
            .and_then(|b| b.build())
            .map_err(|e| PushdownReject::Unsupported(format!("projection build: {e}")))?;

        // --- güvenlik kapısı: çıktı schema'sı aggregate ile birebir olmalı ---
        if !schema_matches(projected.schema(), &agg.schema) {
            return Err(PushdownReject::Unsupported(
                "internal: pushed-down projection schema != aggregate schema".into(),
            ));
        }

        // --- residual predicates: wrap in Filter for post-scan evaluation ---
        if spec.residual.is_empty() {
            return Ok(projected);
        }
        // The residual predicates were collected from Filter nodes below the
        // original Aggregate — including ones DataFusion's own predicate
        // pushdown pushed down from *outside* this subquery (e.g. through a
        // `... AS i) LEFT JOIN ... ON x.host = i.span_attributes_h` style join
        // condition), which still reference the raw pre-aggregation scan
        // column. Column references may also carry the inner scan's table
        // qualifier (e.g. "qw.default.metrics_idx"). After pushdown the
        // Projection output only has the aliased GROUP BY output names, so
        // both qualifiers must be stripped AND any raw group-key field name
        // renamed to its projected alias, or resolution fails with a
        // "No field named ..." planning error even though the predicate is
        // semantically still valid against the post-aggregation output.
        let stripped: Vec<Expr> = spec
            .residual
            .into_iter()
            .map(|e| rename_and_strip_columns(e, &field_rename))
            .collect();
        let combined = stripped
            .into_iter()
            .reduce(|a, b| {
                Expr::BinaryExpr(BinaryExpr {
                    left: Box::new(a),
                    op: Operator::And,
                    right: Box::new(b),
                })
            })
            .expect("non-empty residual");
        LogicalPlanBuilder::from(projected)
            .filter(combined)
            .and_then(|b| b.build())
            .map_err(|e| PushdownReject::Unsupported(format!("residual filter build: {e}")))
    }

    fn extract_spec(
        &self,
        agg: &Aggregate,
        predicates: &[Expr],
        provider: &QwIndexProvider,
    ) -> Result<AggSpec, PushdownReject> {
        // GROUPING SETS/ROLLUP/CUBE → output arity group+aggr'den farklı; reject.
        if agg.group_expr.len() + agg.aggr_expr.len() != agg.schema.fields().len() {
            return Err(PushdownReject::Unsupported(
                "GROUPING SETS/ROLLUP/CUBE not supported".into(),
            ));
        }

        let fast = provider.fast_fields();
        let ts_field = provider.timestamp_field();

        let mut groups: Vec<GroupKey> = Vec::with_capacity(agg.group_expr.len());
        let mut hist_seen = false;
        for g in &agg.group_expr {
            let key = extract_group_key(g, fast)?;
            if matches!(key.kind, GroupKind::DateHistogram { .. }) {
                if hist_seen {
                    return Err(PushdownReject::Unsupported(
                        "multiple time-bucket (date_histogram) group keys".into(),
                    ));
                }
                hist_seen = true;
            }
            groups.push(key);
        }

        let mut metrics: Vec<MetricSpec> = Vec::with_capacity(agg.aggr_expr.len());
        for a in &agg.aggr_expr {
            metrics.push(extract_metric(a, ts_field, fast)?);
        }

        let (query, start_ts, end_ts, residual) = extract_filters(predicates, ts_field)?;

        Ok(AggSpec {
            groups,
            metrics,
            query,
            start_ts,
            end_ts,
            residual,
        })
    }
}

// ─── group / metric extraction ────────────────────────────────────────────────

fn extract_group_key(
    g: &Expr,
    fast: &std::collections::HashSet<String>,
) -> Result<GroupKey, PushdownReject> {
    match strip_alias(g) {
        Expr::Column(c) => {
            if !fast.contains(&c.name) {
                return Err(PushdownReject::Unsupported(format!(
                    "GROUP BY field `{}` is not a Quickwit fast field",
                    c.name
                )));
            }
            Ok(GroupKey {
                field: c.name.clone(),
                kind: GroupKind::Terms,
                id: String::new(),
                terms_size_hint: None,
                terms_min_count: None,
                terms_missing: None,
            })
        }
        Expr::ScalarFunction(sf) if sf.func.name() == QW_TERMS_NAME => {
            // qw_terms(field_col, 'size=N,min=M') — extract field + hints
            let field = match sf.args.first().map(strip_alias) {
                Some(Expr::Column(c)) => {
                    if !fast.contains(&c.name) {
                        return Err(PushdownReject::Unsupported(format!(
                            "qw_terms field `{}` is not a Quickwit fast field",
                            c.name
                        )));
                    }
                    c.name.clone()
                }
                _ => {
                    return Err(PushdownReject::Unsupported(
                        "qw_terms first argument must be a bare column reference".into(),
                    ))
                }
            };
            let hints = sf.args.get(1).and_then(string_lit).unwrap_or_default();
            let (terms_size_hint, terms_min_count, terms_missing) = parse_qw_terms_hints(&hints);
            Ok(GroupKey {
                field,
                kind: GroupKind::Terms,
                id: String::new(),
                terms_size_hint,
                terms_min_count,
                terms_missing,
            })
        }
        Expr::ScalarFunction(sf) => {
            let fname = sf.func.name();
            let (field, interval) = if fname == "date_bin" {
                parse_date_bin(&sf.args)?
            } else if fname == "date_trunc" || fname == "datetrunc" {
                parse_date_trunc(&sf.args)?
            } else {
                return Err(PushdownReject::Unsupported(format!(
                    "GROUP BY function `{fname}` not pushable (only date_bin/date_trunc/qw_terms)"
                )));
            };
            // Tier-1.5: date_histogram herhangi bir **fast datetime** alanı
            // üstünde çalışır (Quickwit kabiliyeti) — `timestamp_field` zorunlu
            // değil. Alanın datetime'lığı zaten date_bin/date_trunc'ın
            // DataFusion imzasıyla (arg Timestamp olmalı) garanti.
            if !fast.contains(&field) {
                return Err(PushdownReject::Unsupported(format!(
                    "date_histogram field `{field}` is not a Quickwit fast field"
                )));
            }
            Ok(GroupKey {
                field,
                kind: GroupKind::DateHistogram { interval },
                id: String::new(),
                terms_size_hint: None,
                terms_min_count: None,
                terms_missing: None,
            })
        }
        _ => Err(PushdownReject::Unsupported(
            "GROUP BY expression not supported (only a column, qw_terms(), or date_bin/date_trunc on a datetime)".into(),
        )),
    }
}

fn extract_metric(
    a: &Expr,
    ts_field: Option<&str>,
    fast: &std::collections::HashSet<String>,
) -> Result<MetricSpec, PushdownReject> {
    let Expr::AggregateFunction(AggregateFunction { func, params }) = strip_alias(a) else {
        return Err(PushdownReject::Unsupported(
            "aggregate expression is not a plain aggregate function".into(),
        ));
    };
    if params.distinct {
        return Err(PushdownReject::Unsupported(
            "DISTINCT aggregates (count(distinct)) not pushable; use qw_agg or approx".into(),
        ));
    }
    if params.filter.is_some() || !params.order_by.is_empty() {
        return Err(PushdownReject::Unsupported(
            "FILTER / ORDER BY inside an aggregate is not pushable".into(),
        ));
    }
    let fname = func.name().to_ascii_lowercase();
    let (dsl_fn, field): (&'static str, String) = match fname.as_str() {
        "count" => {
            let field = match params.args.as_slice() {
                // count(*) — count_wildcard_rule sonrası genelde count(Int64(1)).
                [] => count_star_field(ts_field)?,
                [single] => match strip_alias(single) {
                    Expr::Column(c) => c.name.clone(),
                    Expr::Literal(_, _) => count_star_field(ts_field)?,
                    _ => {
                        return Err(PushdownReject::Unsupported(
                            "count over an expression is not pushable".into(),
                        ))
                    }
                },
                _ => {
                    return Err(PushdownReject::Unsupported(
                        "count with multiple arguments".into(),
                    ))
                }
            };
            ("count", field)
        }
        "sum" | "avg" | "min" | "max" => {
            let field = match params.args.as_slice() {
                [single] => match strip_alias(single) {
                    Expr::Column(c) => c.name.clone(),
                    _ => {
                        return Err(PushdownReject::Unsupported(format!(
                            "{fname} over an expression (not a bare column) is not pushable"
                        )))
                    }
                },
                _ => {
                    return Err(PushdownReject::Unsupported(format!(
                        "{fname} argument count not supported"
                    )))
                }
            };
            let dsl_fn = match fname.as_str() {
                "sum" => "sum",
                "avg" => "avg",
                "min" => "min",
                "max" => "max",
                _ => unreachable!(),
            };
            (dsl_fn, field)
        }
        other => {
            return Err(PushdownReject::Unsupported(format!(
                "aggregate `{other}` not pushable to Quickwit"
            )))
        }
    };

    if !fast.contains(&field) {
        return Err(PushdownReject::Unsupported(format!(
            "aggregate field `{field}` is not a Quickwit fast field"
        )));
    }
    Ok(MetricSpec {
        dsl_fn,
        field,
        id: String::new(),
    })
}

/// `count(*)` → `value_count(timestamp_field)`. Timestamp her docta var →
/// value_count == satır sayısı. Timestamp yoksa faithful count(*) imkansız.
fn count_star_field(ts_field: Option<&str>) -> Result<String, PushdownReject> {
    ts_field.map(str::to_string).ok_or_else(|| {
        PushdownReject::Unsupported(
            "count(*) over a Quickwit index without a timestamp field cannot be pushed down".into(),
        )
    })
}

fn parse_date_bin(args: &[Expr]) -> Result<(String, String), PushdownReject> {
    if args.len() < 2 {
        return Err(PushdownReject::Unsupported(
            "date_bin requires (interval, timestamp_column)".into(),
        ));
    }
    let interval = interval_to_fixed(&args[0])?;
    let field = column_name(&args[1]).ok_or_else(|| {
        PushdownReject::Unsupported("date_bin 2nd argument must be the timestamp column".into())
    })?;
    Ok((field, interval))
}

fn parse_date_trunc(args: &[Expr]) -> Result<(String, String), PushdownReject> {
    if args.len() < 2 {
        return Err(PushdownReject::Unsupported(
            "date_trunc requires (unit, timestamp_column)".into(),
        ));
    }
    let unit = string_lit(&args[0]).ok_or_else(|| {
        PushdownReject::Unsupported("date_trunc 1st argument must be a string unit".into())
    })?;
    let secs: i64 = match unit.to_ascii_lowercase().as_str() {
        "second" | "seconds" => 1,
        "minute" | "minutes" => 60,
        "hour" | "hours" => 3600,
        "day" | "days" => 86_400,
        "week" | "weeks" => 604_800,
        other => {
            return Err(PushdownReject::Unsupported(format!(
                "date_trunc unit `{other}` not supported by Quickwit fixed_interval"
            )))
        }
    };
    let field = column_name(&args[1]).ok_or_else(|| {
        PushdownReject::Unsupported("date_trunc 2nd argument must be the timestamp column".into())
    })?;
    Ok((field, format!("{secs}s")))
}

/// DataFusion interval literal'ini Quickwit `fixed_interval` ("{secs}s")'e çevir.
/// Sadece gün/saat/dakika/saniye (sabit süre); ay/yıl (takvim) → `Unsupported`.
fn interval_to_fixed(expr: &Expr) -> Result<String, PushdownReject> {
    let Expr::Literal(sv, _) = strip_alias(expr) else {
        return Err(PushdownReject::Unsupported(
            "date_bin interval must be a literal".into(),
        ));
    };
    let total_secs: i64 = match sv {
        ScalarValue::IntervalMonthDayNano(Some(v)) => {
            if v.months != 0 {
                return Err(PushdownReject::Unsupported(
                    "calendar (month/year) interval not supported by Quickwit fixed_interval"
                        .into(),
                ));
            }
            (v.days as i64) * 86_400 + v.nanoseconds / 1_000_000_000
        }
        ScalarValue::IntervalDayTime(Some(v)) => {
            (v.days as i64) * 86_400 + (v.milliseconds as i64) / 1000
        }
        ScalarValue::IntervalYearMonth(Some(_)) => {
            return Err(PushdownReject::Unsupported(
                "year/month interval not supported by Quickwit fixed_interval".into(),
            ))
        }
        _ => {
            return Err(PushdownReject::Unsupported(
                "unsupported date_bin interval type".into(),
            ))
        }
    };
    if total_secs <= 0 {
        return Err(PushdownReject::Unsupported(
            "date_bin interval must be a positive whole-second duration".into(),
        ));
    }
    Ok(format!("{total_secs}s"))
}

// ─── WHERE → Tantivy query + time range ───────────────────────────────────────

type FiltersResult = Result<(String, Option<i64>, Option<i64>, Vec<Expr>), PushdownReject>;

/// TBD-31 #7: `IsNotNull(qw_terms(col, '…missing=…'))` (Cast/Alias tolerant).
fn is_missing_key_is_not_null(p: &Expr) -> bool {
    let Expr::IsNotNull(inner) = p else {
        return false;
    };
    let mut e = inner.as_ref();
    loop {
        match e {
            Expr::Cast(c) => e = &c.expr,
            Expr::Alias(a) => e = &a.expr,
            _ => break,
        }
    }
    matches!(e, Expr::ScalarFunction(sf) if sf.func.name() == QW_TERMS_NAME
        && crate::raw_provider::qw_terms_has_missing(sf))
}

fn extract_filters(predicates: &[Expr], ts_field: Option<&str>) -> FiltersResult {
    let mut frags: Vec<String> = Vec::new();
    let mut start_ts: Option<i64> = None;
    let mut end_ts: Option<i64> = None;
    let mut residual: Vec<Expr> = Vec::new();

    let mut flat: Vec<&Expr> = Vec::new();
    for pred in predicates {
        split_and(pred, &mut flat);
    }
    for p in flat {
        // TBD-31 #7: `qw_terms(col,'…missing=M…') IS NOT NULL` is a post-agg
        // tautology (the bucket key is never NULL) — neither push nor keep it.
        if is_missing_key_is_not_null(p) {
            continue;
        }
        if let Some((is_start, secs)) = as_time_bound(p, ts_field) {
            if is_start {
                start_ts = Some(start_ts.map_or(secs, |e| e.max(secs)));
            } else {
                end_ts = Some(end_ts.map_or(secs, |e| e.min(secs)));
            }
        } else if let Some(frag) = match_filter(p) {
            frags.push(frag);
        } else {
            // Cannot translate to Tantivy — keep for post-scan DataFusion evaluation.
            residual.push(p.clone());
        }
    }

    // Inexact pushdown nedeniyle aynı predicate hem `Filter` düğümünde hem
    // `scan.filters`'ta görünebilir → fragment'leri dedup et (sıra korunur).
    let mut seen = std::collections::HashSet::new();
    frags.retain(|f| seen.insert(f.clone()));

    let query = if frags.is_empty() {
        "*".to_string()
    } else {
        frags.join(" AND ")
    };
    Ok((query, start_ts, end_ts, residual))
}

/// `ts <op> literal` (ts == timestamp_field, op ∈ {>,>=,<,<=}) → (is_start, epoch_secs).
/// Kolon ve literal tarafı `Cast`/`Alias` ile sarılı olabilir (Grafana time
/// predicate'leri sıklıkla cast'li gelir) → peel ederek tanı.
fn as_time_bound(pred: &Expr, ts_field: Option<&str>) -> Option<(bool, i64)> {
    let ts = ts_field?;
    let Expr::BinaryExpr(b) = pred else {
        return None;
    };
    let (col_name, op, lit_val) =
        if let (Some(c), Some(l)) = (peel_column(&b.left), peel_scalar(&b.right)) {
            (c, b.op, l)
        } else if let (Some(l), Some(c)) = (peel_scalar(&b.left), peel_column(&b.right)) {
            (c, flip_comparison(b.op)?, l)
        } else {
            return None;
        };
    if col_name != ts {
        return None;
    }
    let secs = scalar_to_epoch_secs(lit_val)?;
    match op {
        Operator::Gt | Operator::GtEq => Some((true, secs)),
        Operator::Lt | Operator::LtEq => Some((false, secs)),
        _ => None,
    }
}

/// `Alias`/`Cast` katmanlarını soyarak alttaki kolon adını bul.
fn peel_column(e: &Expr) -> Option<&str> {
    match e {
        Expr::Column(c) => Some(c.name.as_str()),
        Expr::Alias(a) => peel_column(&a.expr),
        Expr::Cast(c) => peel_column(&c.expr),
        _ => None,
    }
}

/// `Alias`/`Cast` katmanlarını soyarak alttaki scalar literal'i bul.
fn peel_scalar(e: &Expr) -> Option<&ScalarValue> {
    match e {
        Expr::Literal(s, _) => Some(s),
        Expr::Alias(a) => peel_scalar(&a.expr),
        Expr::Cast(c) => peel_scalar(&c.expr),
        _ => None,
    }
}

fn scalar_to_epoch_secs(lit: &ScalarValue) -> Option<i64> {
    match lit {
        ScalarValue::TimestampSecond(Some(v), _) => Some(*v),
        ScalarValue::TimestampMillisecond(Some(v), _) => Some(v / 1000),
        ScalarValue::TimestampMicrosecond(Some(v), _) => Some(v / 1_000_000),
        ScalarValue::TimestampNanosecond(Some(v), _) => Some(v / 1_000_000_000),
        // Çıplak integer → epoch saniye varsayımı (Grafana ${__from:date:seconds} paritesi).
        ScalarValue::Int64(Some(v)) => Some(*v),
        ScalarValue::Int32(Some(v)) => Some(*v as i64),
        ScalarValue::UInt64(Some(v)) => Some(*v as i64),
        ScalarValue::UInt32(Some(v)) => Some(*v as i64),
        _ => None,
    }
}

fn flip_comparison(op: Operator) -> Option<Operator> {
    match op {
        Operator::Gt => Some(Operator::Lt),
        Operator::GtEq => Some(Operator::LtEq),
        Operator::Lt => Some(Operator::Gt),
        Operator::LtEq => Some(Operator::GtEq),
        _ => None,
    }
}

// ─── plan-walk helpers ────────────────────────────────────────────────────────

/// Aggregate input'unu soyarak QwIndexProvider TableScan'i bul.
/// Araya giren `Filter` predicate'leri + `Projection` katmanları (pruning
/// veya computed) + `scan.filters` toplanır. Bir computed `Projection`'dan
/// geçerken, o ana kadar toplanmış predicate'lerin bu projection'ın KENDİ
/// çıktı adlarına yaptığı referanslar, projection'ın tanımlayıcı
/// ifadeleriyle değiştirilir (DataFusion'ın kendi ortak-alt-ifade
/// optimizasyonunun `qw_terms(...) AS __common_expr_N` gibi bir alias
/// üretip pushdown'ı tamamen engellemesini önler — TBD-31 #8, Overlay'in
/// `peers_sec`'inde bir self-join'in JOIN koşulu parçası Aggregate'in
/// altına computed-Projection arkasında itildiğinde bulundu). Substitute
/// edilemeyen bir düğümle karşılaşılırsa `None`.
fn find_qw_scan(input: &LogicalPlan) -> Option<(&TableScan, Vec<Expr>)> {
    let mut cur = input;
    let mut predicates: Vec<Expr> = Vec::new();
    loop {
        match cur {
            LogicalPlan::TableScan(ts) => {
                predicates.extend(ts.filters.iter().cloned());
                return Some((ts, predicates));
            }
            LogicalPlan::Filter(f) => {
                predicates.push(f.predicate.clone());
                cur = f.input.as_ref();
            }
            LogicalPlan::Projection(p) => {
                if p.expr
                    .iter()
                    .all(|e| matches!(strip_alias(e), Expr::Column(_)))
                {
                    cur = p.input.as_ref();
                } else {
                    let mut replace_map: std::collections::HashMap<String, Expr> =
                        std::collections::HashMap::new();
                    for (i, e) in p.expr.iter().enumerate() {
                        let field = p.schema.field(i);
                        replace_map.insert(field.name().clone(), strip_alias(e).clone());
                    }
                    predicates = predicates
                        .into_iter()
                        .map(|pred| substitute_columns(pred, &replace_map))
                        .collect::<DfResult<Vec<_>>>()
                        .ok()?;
                    cur = p.input.as_ref();
                }
            }
            _ => return None,
        }
    }
}

fn downcast_qw_provider(scan: &TableScan) -> Option<Arc<dyn TableProvider>> {
    let dts = scan.source.as_any().downcast_ref::<DefaultTableSource>()?;
    let provider = dts.table_provider.clone();
    if provider.as_any().is::<QwIndexProvider>() {
        Some(provider)
    } else {
        None
    }
}

// ─── small expr helpers ───────────────────────────────────────────────────────

/// Strip table/catalog qualifiers from all `Column` leaves, and rename any
/// leaf matching a raw GROUP BY key field name (per `rename`) to that key's
/// projected output alias, so residual predicates resolve against the
/// unqualified, post-aggregation Projection output schema instead of the
/// pre-aggregation scan schema they were originally written against.
fn rename_and_strip_columns(
    expr: Expr,
    rename: &std::collections::HashMap<String, String>,
) -> Expr {
    expr.transform(|e| {
        if let Expr::Column(c) = e {
            let name = rename.get(&c.name).cloned().unwrap_or(c.name);
            Ok(Transformed::yes(Expr::Column(
                datafusion::common::Column::new_unqualified(name),
            )))
        } else {
            Ok(Transformed::no(e))
        }
    })
    .map(|t| t.data)
    .unwrap_or_else(|_| Expr::Literal(ScalarValue::Boolean(Some(true)), None))
}

/// `qw_terms(col, hints)` → `col`, applied throughout an expression tree.
/// Safe for filter predicates: at runtime `qw_terms` is a passthrough on its
/// first argument (see `udf.rs`'s `invoke_with_args`) — the hints only
/// affect aggregation-time bucket sizing, never a single row's filtered
/// value. Used by `try_repair_stranded_qw_terms_filter` to turn a stranded
/// filter's `qw_terms(...)`-wrapped expression back into a plain
/// `Column op Literal` shape `extract_filters`/`match_filter` already know
/// how to translate.
fn unwrap_qw_terms(e: Expr) -> DfResult<Expr> {
    Ok(e.transform_up(|expr| {
        if let Expr::ScalarFunction(sf) = &expr {
            if sf.func.name() == QW_TERMS_NAME {
                if let Some(first) = sf.args.first() {
                    return Ok(Transformed::yes(first.clone()));
                }
            }
        }
        Ok(Transformed::no(expr))
    })?
    .data)
}

/// Substitutes each `Column` leaf matching a key in `replace_map` (by
/// unqualified name, or `qualifier.name`) with its mapped expression — used
/// by `find_qw_scan` to see through a computed `Projection` layer (e.g.
/// DataFusion's own common-subexpression hoisting introducing `qw_terms(...)
/// AS __common_expr_N`) by rewriting already-collected predicates to
/// reference what's actually underneath, instead of giving up.
fn substitute_columns(
    e: Expr,
    replace_map: &std::collections::HashMap<String, Expr>,
) -> DfResult<Expr> {
    Ok(e.transform_up(|expr| {
        if let Expr::Column(c) = &expr {
            if let Some(new_e) = replace_map.get(&c.flat_name()) {
                return Ok(Transformed::yes(new_e.clone()));
            }
            if let Some(new_e) = replace_map.get(&c.name) {
                return Ok(Transformed::yes(new_e.clone()));
            }
        }
        Ok(Transformed::no(expr))
    })?
    .data)
}

/// Repairs the leftover shape DataFusion's own built-in `PushDownFilter`
/// produces when it relocates an outer-alias filter on a re-aliased
/// `qw_terms(...)` GROUP BY output through this rule's already-pushed-down
/// replacement: `Filter(qw_terms(<col-ref into an already-pushed
/// QwAggProvider scan>, hints) op literal) -> [Projection] ->
/// TableScan(QwAggProvider)`.
///
/// `ctx.add_optimizer_rule` always *appends* — `SessionContext::
/// add_optimizer_rule` → `append_optimizer_rule` — so `PushDownFilter`
/// (a default built-in rule, registered before any connector-supplied
/// rule) gets first crack at the ORIGINAL `Filter -> SubqueryAlias ->
/// Projection -> Aggregate` shape on every optimizer pass, before this
/// rule's own Aggregate-matching branch ever sees it. `PushDownFilter`
/// substitutes the outer alias with its defining `qw_terms(...)`-wrapped
/// expression and pushes it below the Aggregate boundary (valid for it —
/// generically, filtering a pure per-row function of a GROUP BY key before
/// or after aggregating is equivalent — but `qw_terms` isn't really a
/// per-row function; its meaning depends on this rule's own aggregation
/// pushdown, which `PushDownFilter` has no way to know about). By the time
/// this rule's Aggregate branch replaces the Aggregate with a pushed-down
/// `QwAggProvider` scan, the relocated filter is stranded one level above
/// it, still referencing the pre-rewrite expression shape — nothing
/// downstream ever resolves it into a Quickwit-side fragment, so it's
/// silently dropped (the pushed query becomes unfiltered `"*"`). That's far
/// worse than an error: multi-level `terms` aggregations truncate to
/// `size` *per level*, so a genuinely matching row can vanish from the
/// top-N result before any client-side filter would ever see it. Confirmed
/// live 2026-08-26 as the root cause of TBD-31 #3 (Endpoint/Overlay empty
/// self-join panels).
///
/// Rather than trying to win a race with `PushDownFilter` for the pristine
/// shape (verified empirically not to work — this rule runs strictly
/// after it, every pass), this repairs the *damage* once it's happened:
/// recovers the DSL id → real field name mapping from the already-built
/// provider's own request body (`{"aggs":{"<id>":{"terms":{"field":
/// "<real>"},"aggs":{...}}}}`, walked recursively), renames the filter's
/// stranded id-column reference back to that real field, and — now that
/// it resolves to an ordinary `Column op Literal` shape `match_filter`
/// already knows how to translate — merges it into the provider's own
/// Quickwit query string, rebuilding a fresh `QwAggProvider` with the same
/// DSL/schema and the corrected `query`. Best-effort: any predicate this
/// can't resolve leaves the plan untouched (`Ok(None)`) rather than
/// erroring — no worse than the pre-fix behavior for shapes this doesn't
/// (yet) understand.
fn try_repair_stranded_qw_terms_filter(
    node: &LogicalPlan,
) -> DfResult<Option<Transformed<LogicalPlan>>> {
    let LogicalPlan::Filter(filter) = node else {
        return Ok(None);
    };
    let scan = match filter.input.as_ref() {
        LogicalPlan::TableScan(ts) => ts,
        LogicalPlan::Projection(p) => match p.input.as_ref() {
            LogicalPlan::TableScan(ts) => ts,
            _ => return Ok(None),
        },
        _ => return Ok(None),
    };
    let Some(dts) = scan.source.as_any().downcast_ref::<DefaultTableSource>() else {
        return Ok(None);
    };
    let Some(provider) = dts.table_provider.as_any().downcast_ref::<QwAggProvider>() else {
        return Ok(None);
    };
    // TBD-31 #7 (+HAVING sibling): only `terms` bucket-key ids may be
    // turned into pre-aggregation doc filters. Metric ids (sum/avg/count/...) and
    // histogram ids are post-aggregation values; `terms` with `missing=` has key
    // coalesce(field, M). Those conjuncts stay in a post-aggregation Filter.
    let mut keys: std::collections::HashMap<String, (String, Option<String>)> =
        std::collections::HashMap::new();
    if let Some(aggs) = provider.body.get("aggs") {
        collect_terms_keys(aggs, &mut keys);
    }
    if keys.is_empty() {
        return Ok(None);
    }
    let base_id = |c: &str| -> String {
        c.strip_suffix("/key_as_string")
            .or_else(|| c.strip_suffix("/key"))
            .or_else(|| c.strip_suffix("_str"))
            .unwrap_or(c)
            .to_string()
    };
    let mut id_to_field: std::collections::HashMap<String, String> =
        std::collections::HashMap::new();
    for (id, (field, _)) in &keys {
        for name in [
            id.clone(),
            format!("{id}_str"),
            format!("{id}/key"),
            format!("{id}/key_as_string"),
        ] {
            id_to_field.insert(name, field.clone());
        }
    }

    let mut flat: Vec<&Expr> = Vec::new();
    split_and(&filter.predicate, &mut flat);
    let mut new_frags: Vec<String> = Vec::with_capacity(flat.len());
    let mut kept: Vec<Expr> = Vec::new();
    let mut changed = false;
    for p in &flat {
        let unwrapped = unwrap_qw_terms((*p).clone())?;
        let cols: Vec<String> = unwrapped
            .column_refs()
            .into_iter()
            .map(|c| c.name.clone())
            .collect();
        let mut all_terms_keys = !cols.is_empty();
        let mut missing_vals: Vec<String> = Vec::new();
        for c in &cols {
            match keys.get(&base_id(c)) {
                Some((_, Some(m))) => missing_vals.push(m.clone()),
                Some((_, None)) => {}
                None => all_terms_keys = false,
            }
        }
        let any_missing = !missing_vals.is_empty();
        if all_terms_keys && any_missing && matches!(unwrapped, Expr::IsNotNull(_)) {
            changed = true; // post-agg tautology: bucket key of a `missing=` terms is never NULL
            continue;
        }
        // On a `missing=M` key, `=`/`!=`/`IN` whose literals all differ from M translate
        // EXACTLY to the raw field (a doc lacking the field lands in bucket M != v).
        // Anything touching M, NULL-ness, LIKE, ranges... stays post-aggregation.
        if !all_terms_keys || (any_missing && !eq_family_avoiding(&unwrapped, &missing_vals)) {
            kept.push((*p).clone());
            continue;
        }
        let renamed = rename_scan_id_to_field(unwrapped, &id_to_field);
        match match_filter(&renamed) {
            Some(frag) => {
                new_frags.push(frag);
                changed = true;
            }
            None => kept.push((*p).clone()),
        }
    }
    if !changed {
        return Ok(None);
    }
    let kept_pred = kept.into_iter().reduce(|a, b| {
        Expr::BinaryExpr(BinaryExpr {
            left: Box::new(a),
            op: Operator::And,
            right: Box::new(b),
        })
    });
    if new_frags.is_empty() {
        // Only tautologies were removed; the scan itself is unchanged.
        let input = filter.input.as_ref().clone();
        let result = match kept_pred {
            Some(pred) => LogicalPlanBuilder::from(input)
                .filter(pred)
                .and_then(|b| b.build())?,
            None => input,
        };
        if !qualified_schema_matches(result.schema(), node.schema()) {
            return Ok(None);
        }
        return Ok(Some(Transformed::yes(result)));
    }

    let mut new_body = provider.body.clone();
    let existing_query = new_body
        .get("query")
        .and_then(|q| q.as_str())
        .unwrap_or("*")
        .to_string();
    let combined = if existing_query == "*" {
        new_frags.join(" AND ")
    } else {
        format!("{existing_query} AND {}", new_frags.join(" AND "))
    };
    new_body["query"] = json!(combined);

    let new_provider = QwAggProvider::new(
        provider.client.clone(),
        provider.qwindex.clone(),
        new_body,
        provider.dsl.clone(),
        provider.strip_suffixes,
        provider.compat,
        provider.use_cache,
    )
    .map_err(|e| DataFusionError::External(e.into()))?;

    // Reusing the original scan's `projection` (index list) below is only sound
    // if the rebuilt provider exposes the identical schema. It does by
    // construction — only `body["query"]` changed, and `QwAggProvider`'s schema
    // is a pure function of `dsl`/`strip_suffixes`/`compat`, all cloned — but
    // assert it rather than silently re-pointing indices at different columns.
    if new_provider.schema != provider.schema {
        return Ok(None);
    }

    let source: Arc<dyn TableSource> = Arc::new(DefaultTableSource::new(
        Arc::new(new_provider) as Arc<dyn TableProvider>
    ));
    // ⚠️ TBD-31 #8: the scan MUST be rebuilt with the original's
    // `projection`/`filters`/`fetch`, not as a bare full-width scan.
    // This function replaces a `Filter` node, whose output schema equals its
    // input's. Ancestors (`SubqueryAlias`, `Projection`, `Join`, ...) cache
    // their own `DFSchema` and are NOT recomputed by the `transform_down`
    // driving this rule, so the replacement has to be schema-identical to what
    // it replaces. Passing `None` here widened an already-pruned
    // `TableScan: qw_agg() projection=[2]` (1 field) back to the provider's full
    // 9-field schema while the parent `SubqueryAlias: i` kept claiming 1 field —
    // an internally inconsistent plan. The optimizer's *next* pass then died in
    // `optimize_projections` with `Schema error: No field named i."N". Valid
    // fields are ...`, the production signature that took down 5 dashboards.
    // Preserving the projection keeps the schemas equal by construction.
    let new_scan = LogicalPlanBuilder::scan_with_filters_fetch(
        scan.table_name.clone(),
        source,
        scan.projection.clone(),
        scan.filters.clone(),
        scan.fetch,
    )
    .and_then(|b| b.build())?;

    let result = match filter.input.as_ref() {
        LogicalPlan::TableScan(_) => new_scan,
        LogicalPlan::Projection(p) => LogicalPlanBuilder::from(new_scan)
            .project(p.expr.clone())
            .and_then(|b| b.build())?,
        _ => unreachable!("matched above"),
    };
    // Conjuncts that must stay post-aggregation are re-applied on top.
    let result = match kept_pred {
        Some(pred) => LogicalPlanBuilder::from(result)
            .filter(pred)
            .and_then(|b| b.build())?,
        None => result,
    };
    // Safety net for the invariant the comment above spells out: if a future
    // shape ever rebuilds to a different schema, leave the plan untouched
    // (this function is explicitly best-effort) rather than emit one whose
    // ancestors' cached schemas no longer describe their children.
    if !qualified_schema_matches(result.schema(), node.schema()) {
        return Ok(None);
    }
    Ok(Some(Transformed::yes(result)))
}

/// `col = lit` / `col != lit` / `col IN (lits)` (not negated), every literal
/// different from all of `sentinels` (compared as strings).
fn eq_family_avoiding(e: &Expr, sentinels: &[String]) -> bool {
    let lit_str = |x: &Expr| -> Option<String> {
        let mut x = x;
        loop {
            match x {
                Expr::Cast(c) => x = &c.expr,
                Expr::Alias(a) => x = &a.expr,
                _ => break,
            }
        }
        match x {
            Expr::Literal(ScalarValue::Utf8(Some(s)), _)
            | Expr::Literal(ScalarValue::LargeUtf8(Some(s)), _)
            | Expr::Literal(ScalarValue::Utf8View(Some(s)), _) => Some(s.clone()),
            Expr::Literal(v, _) if !v.is_null() => Some(v.to_string()),
            _ => None,
        }
    };
    let ok = |l: Option<String>| l.map(|s| !sentinels.contains(&s)).unwrap_or(false);
    match e {
        Expr::BinaryExpr(b) if matches!(b.op, Operator::Eq | Operator::NotEq) => {
            ok(lit_str(&b.right)) || ok(lit_str(&b.left))
        }
        Expr::InList(il) if !il.negated && !il.list.is_empty() => {
            il.list.iter().all(|x| ok(lit_str(x)))
        }
        _ => false,
    }
}

/// `terms` bucket ids only → (field, has `missing`), recursive.
fn collect_terms_keys(
    aggs: &Value,
    out: &mut std::collections::HashMap<String, (String, Option<String>)>,
) {
    let Some(obj) = aggs.as_object() else { return };
    for (id, spec) in obj {
        let Some(spec_obj) = spec.as_object() else {
            continue;
        };
        if let Some(t) = spec_obj.get("terms").and_then(|t| t.as_object()) {
            if let Some(field) = t.get("field").and_then(|f| f.as_str()) {
                let missing = t.get("missing").map(|m| match m {
                    Value::String(s) => s.clone(),
                    other => other.to_string(),
                });
                out.insert(id.clone(), (field.to_string(), missing));
            }
        }
        if let Some(sub) = spec_obj.get("aggs") {
            collect_terms_keys(sub, out);
        }
    }
}

/// Renames any `Column` leaf whose name is a DSL id string present in
/// `id_to_field` (e.g. `"2"`) to a plain unqualified `Column` named after
/// its real field (e.g. `"dport"`) — leaves any wrapping `Cast`/
/// `ScalarFunction` layer in place, `match_filter`'s own peeling already
/// tolerates those.
fn rename_scan_id_to_field(
    e: Expr,
    id_to_field: &std::collections::HashMap<String, String>,
) -> Expr {
    e.transform_up(|expr| {
        if let Expr::Column(c) = &expr {
            if let Some(field) = id_to_field.get(&c.name) {
                return Ok(Transformed::yes(Expr::Column(
                    datafusion::common::Column::new_unqualified(field),
                )));
            }
        }
        Ok(Transformed::no(expr))
    })
    .expect("transform_up over Expr is infallible here")
    .data
}

fn strip_alias(e: &Expr) -> &Expr {
    match e {
        Expr::Alias(a) => strip_alias(&a.expr),
        other => other,
    }
}

fn column_name(e: &Expr) -> Option<String> {
    match strip_alias(e) {
        Expr::Column(c) => Some(c.name.clone()),
        _ => None,
    }
}

fn string_lit(e: &Expr) -> Option<String> {
    match strip_alias(e) {
        Expr::Literal(ScalarValue::Utf8(Some(s)), _)
        | Expr::Literal(ScalarValue::LargeUtf8(Some(s)), _) => Some(s.clone()),
        _ => None,
    }
}

fn split_and<'a>(e: &'a Expr, out: &mut Vec<&'a Expr>) {
    if let Expr::BinaryExpr(b) = e {
        if b.op == Operator::And {
            split_and(&b.left, out);
            split_and(&b.right, out);
            return;
        }
    }
    out.push(e);
}

fn cast_expr(inner: Expr, dt: datafusion::arrow::datatypes::DataType) -> Expr {
    Expr::Cast(Cast::new(Box::new(inner), dt))
}

/// Two schemas describe the *same* columns as far as any ancestor node's own
/// cached `DFSchema` is concerned: same arity, same qualifier, same
/// name/type/nullability per position. Deliberately ignores
/// `functional_dependencies` (derived metadata, not part of what an ancestor
/// resolves column references against).
fn qualified_schema_matches(a: &DFSchemaRef, b: &DFSchemaRef) -> bool {
    a.fields().len() == b.fields().len()
        && (0..a.fields().len()).all(|i| a.qualified_field(i) == b.qualified_field(i))
}

/// Çıktı kolonları (unqualified ad + tip) hedef aggregate schema ile eşleşiyor mu.
fn schema_matches(projected: &DFSchemaRef, target: &DFSchemaRef) -> bool {
    let pf = projected.fields();
    let tf = target.fields();
    pf.len() == tf.len()
        && pf
            .iter()
            .zip(tf.iter())
            .all(|(a, b)| a.name() == b.name() && a.data_type() == b.data_type())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::sync::Arc;
    use std::time::Duration;

    use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use datafusion::prelude::SessionContext;

    use crate::agg_provider::QwAggProvider;
    use crate::client::{CacheBackendKind, QuickwitClient};
    use crate::doc_mapping::IndexMeta;
    use crate::index_provider::QwIndexProvider;

    fn dummy_client() -> Arc<QuickwitClient> {
        // Cache kapalı (None) — planlama HTTP yapmaz; URL hiç kullanılmaz.
        Arc::new(
            QuickwitClient::new(
                "http://127.0.0.1:0",
                Duration::from_secs(1),
                Duration::from_secs(1),
                None,
                0,
                CacheBackendKind::Moka,
            )
            .unwrap(),
        )
    }

    fn meta_with(fast: &[&str]) -> IndexMeta {
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                true,
            ),
            // scored_at: ikinci bir datetime alan (timestamp_field DEĞİL) —
            // date_histogram Tier-1.5 testi için.
            Field::new(
                "scored_at",
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                true,
            ),
            Field::new("proto", DataType::Utf8, true),
            Field::new("dport", DataType::Int64, true),
            Field::new("bytes", DataType::Int64, true),
        ]));
        let fast_fields: HashSet<String> = fast.iter().map(|s| s.to_string()).collect();
        IndexMeta {
            schema,
            timestamp_field: Some("ts".into()),
            fast_fields,
            json_fields: Vec::new(),
            timestamp_is_alias: false,
            nested_pending: false,
        }
    }

    /// `idx` tablosunu QwIndexProvider ile kaydet + pushdown kuralını ekle.
    fn ctx_with(meta: IndexMeta, fallback: FallbackMode) -> SessionContext {
        let ctx = SessionContext::new();
        let provider = Arc::new(QwIndexProvider::new_with_meta(
            dummy_client(),
            "idx".into(),
            Arc::new(meta),
        ));
        ctx.register_table("idx", provider).unwrap();
        ctx.add_optimizer_rule(Arc::new(QwAggPushdownRule::with(fallback, 10_000)));
        ctx
    }

    async fn optimized(ctx: &SessionContext, sql: &str) -> DfResult<LogicalPlan> {
        ctx.sql(sql).await?.into_optimized_plan()
    }

    fn has_aggregate(plan: &LogicalPlan) -> bool {
        matches!(plan, LogicalPlan::Aggregate(_)) || plan.inputs().iter().any(|i| has_aggregate(i))
    }

    fn find_agg_body(plan: &LogicalPlan) -> Option<Value> {
        if let LogicalPlan::TableScan(ts) = plan {
            if let Some(dts) = ts.source.as_any().downcast_ref::<DefaultTableSource>() {
                if let Some(ap) = dts.table_provider.as_any().downcast_ref::<QwAggProvider>() {
                    return Some(ap.body.clone());
                }
            }
        }
        plan.inputs().iter().find_map(|i| find_agg_body(i))
    }

    #[tokio::test]
    async fn pushdown_terms_count_with_eq_filter() {
        let ctx = ctx_with(
            meta_with(&["ts", "proto", "dport", "bytes"]),
            FallbackMode::Error,
        );
        let plan = optimized(
            &ctx,
            "SELECT proto, count(*) FROM idx WHERE dport = 443 GROUP BY proto",
        )
        .await
        .expect("pushdown should succeed");

        // Aggregate düğümü kalmamalı (pushdown oldu).
        assert!(!has_aggregate(&plan), "aggregate pushed down");

        // Çıktı şeması: proto Utf8 + count Int64 (DF count(*)'ı dahili
        // count(Int64(1)) olarak adlandırabilir).
        let fields = plan.schema().fields();
        assert_eq!(fields[0].name(), "proto");
        assert_eq!(fields[0].data_type(), &DataType::Utf8);
        assert!(
            fields[1].name().contains("count"),
            "metric col: {}",
            fields[1].name()
        );
        assert_eq!(fields[1].data_type(), &DataType::Int64);

        // Quickwit request body: terms(proto) + value_count(ts), query dport:443.
        let body = find_agg_body(&plan).expect("QwAggProvider in plan");
        assert_eq!(body["query"], Value::String("dport:443".into()));
        assert_eq!(body["max_hits"], Value::from(0));
        assert_eq!(
            body["aggs"]["1"]["terms"]["field"],
            Value::String("proto".into())
        );
        assert_eq!(
            body["aggs"]["1"]["aggs"]["2"]["value_count"]["field"],
            Value::String("ts".into())
        );
        // Zaman bound'u yok → start/end timestamp eklenmemeli.
        assert!(body.get("start_timestamp").is_none());
    }

    /// Regression: a residual predicate (untranslatable to Tantivy) that
    /// references the same raw field a `qw_terms(...)` GROUP BY key groups
    /// on must resolve against that key's projected output alias, not the
    /// raw pre-aggregation scan column — which no longer exists once the
    /// key is un-aliased and DataFusion names it after the full
    /// `qw_terms(...)` expression. Before the fix this failed planning with
    /// "No field named ...". Found via a real dashboard where the WHERE
    /// predicate on the same field as the GROUP BY key came from an outer
    /// JOIN condition DataFusion pushed down into this subquery.
    #[tokio::test]
    async fn residual_filter_on_grouped_field_resolves_to_projected_alias() {
        let ctx = ctx_with_udf(
            meta_with(&["ts", "proto", "dport", "bytes"]),
            FallbackMode::Error,
        );
        // No alias on the GROUP BY expression, matching the real bug case —
        // DataFusion names the output column after the full expression
        // string, not the bare field. REGEXP_LIKE isn't translatable to a
        // Tantivy fragment, so it lands in `residual` referencing `proto`.
        let plan = optimized(
            &ctx,
            "SELECT qw_terms(proto, 'size=10'), count(*) FROM idx \
             WHERE REGEXP_LIKE(proto, '^t.*') \
             GROUP BY qw_terms(proto, 'size=10')",
        )
        .await
        .expect("pushdown with residual filter on a grouped field should succeed");

        // Before the fix, planning itself failed with "No field named
        // `proto`" — reaching this point at all is the regression check.
        // DataFusion's own downstream PushDownFilter rule is then free to
        // relocate the (now-resolvable) residual predicate anywhere
        // semantically equivalent, including below the projection, so the
        // exact plan shape isn't asserted here — just that pushdown
        // succeeded and no bare Aggregate remains.
        assert!(!has_aggregate(&plan), "aggregate pushed down");
    }

    /// Regression for TBD-31 #3 (Endpoint/Overlay empty self-join panels):
    /// an outer `WHERE` filtering one of 2+ `qw_terms(...)`-derived columns
    /// re-aliased through a wrapping `SELECT ... FROM (...) t` — the shape
    /// `WITH main AS (SELECT qw_terms(h,..) AS host, qw_terms(ip,..) AS ip,
    /// ... GROUP BY ...) SELECT ... WHERE ip = 'x'` desugars to. Before the
    /// fix, DataFusion's own `PushDownFilter` (registered before any
    /// connector rule, since `add_optimizer_rule` always appends) relocates
    /// this filter using the *original* `qw_terms(...)`-wrapped defining
    /// expression, landing it stranded one level above this rule's own
    /// already-pushed-down replacement — nothing downstream translates it,
    /// so it's silently dropped and the pushed Quickwit query becomes
    /// unfiltered `"*"`. Confirmed live 2026-08-26 that this is worse than
    /// an error: multi-level `terms` aggregations truncate to `size` per
    /// level, so a row that would have matched the filter can vanish from
    /// the top-N result before any client-side check ever sees it.
    #[tokio::test]
    async fn outer_alias_filter_on_multi_group_resolves_and_pushes() {
        let ctx = ctx_with_udf(
            meta_with(&["ts", "proto", "dport", "bytes"]),
            FallbackMode::Error,
        );
        let plan = optimized(
            &ctx,
            "SELECT * FROM ( \
               SELECT qw_terms(proto, 'size=9999') AS proto_alias, \
                      qw_terms(dport, 'size=9999') AS dport_alias, \
                      count(*) AS cnt \
               FROM idx \
               GROUP BY qw_terms(proto, 'size=9999'), qw_terms(dport, 'size=9999') \
             ) t WHERE dport_alias = 443",
        )
        .await
        .expect("pushdown with outer-aliased multi-group filter should succeed");

        assert!(!has_aggregate(&plan), "aggregate pushed down");
        let body = find_agg_body(&plan).expect("QwAggProvider in plan");
        assert_eq!(
            body["query"],
            Value::String("dport:443".into()),
            "filter must reach the Quickwit query, not be stranded above the pushed scan \
             (full body: {body})"
        );
        assert_eq!(
            body["aggs"]["1"]["terms"]["field"],
            Value::String("proto".into())
        );
        assert_eq!(
            body["aggs"]["1"]["aggs"]["2"]["terms"]["field"],
            Value::String("dport".into())
        );
    }

    /// Control for the regression above: same 2-group shape, but WITHOUT
    /// the outer wrapping subquery — the filter sits in the SAME `SELECT`
    /// as the `GROUP BY`, so `PushDownFilter` never needs to substitute it
    /// through a Projection at all. This already worked before the fix;
    /// asserts the new `try_repair_stranded_qw_terms_filter` check (which
    /// now runs first on every node) doesn't change this shape's behavior.
    #[tokio::test]
    async fn same_level_filter_on_multi_group_still_pushes() {
        let ctx = ctx_with_udf(
            meta_with(&["ts", "proto", "dport", "bytes"]),
            FallbackMode::Error,
        );
        let plan = optimized(
            &ctx,
            "SELECT qw_terms(proto, 'size=9999') AS proto_alias, \
                    qw_terms(dport, 'size=9999') AS dport_alias, \
                    count(*) AS cnt \
             FROM idx \
             WHERE dport = 443 \
             GROUP BY qw_terms(proto, 'size=9999'), qw_terms(dport, 'size=9999')",
        )
        .await
        .expect("pushdown with same-level multi-group filter should succeed");

        assert!(!has_aggregate(&plan), "aggregate pushed down");
        let body = find_agg_body(&plan).expect("QwAggProvider in plan");
        assert_eq!(body["query"], Value::String("dport:443".into()));
    }

    /// Deeper nesting: 3 group keys (Endpoint's real panel has 5), to check
    /// `collect_terms_keys`'s recursive walk of the DSL body's nested
    /// `"aggs"` isn't accidentally only-2-levels-deep, and that the repair
    /// correctly targets whichever id the stranded filter's column names,
    /// not just the outermost one.
    #[tokio::test]
    async fn outer_alias_filter_on_three_group_resolves_correct_field() {
        let ctx = ctx_with_udf(
            meta_with(&["ts", "proto", "dport", "bytes"]),
            FallbackMode::Error,
        );
        let plan = optimized(
            &ctx,
            "SELECT * FROM ( \
               SELECT qw_terms(proto, 'size=9999') AS proto_alias, \
                      qw_terms(dport, 'size=9999') AS dport_alias, \
                      qw_terms(bytes, 'size=9999') AS bytes_alias, \
                      count(*) AS cnt \
               FROM idx \
               GROUP BY qw_terms(proto, 'size=9999'), qw_terms(dport, 'size=9999'), \
                        qw_terms(bytes, 'size=9999') \
             ) t WHERE bytes_alias = 1024",
        )
        .await
        .expect("pushdown with outer-aliased 3-group filter should succeed");

        assert!(!has_aggregate(&plan), "aggregate pushed down");
        let body = find_agg_body(&plan).expect("QwAggProvider in plan");
        assert_eq!(
            body["query"],
            Value::String("bytes:1024".into()),
            "filter must resolve to the THIRD-level nested id's real field, not a wrong one \
             (full body: {body})"
        );
    }

    /// Matches Endpoint's real shape (TBD-31 #3): a self-join comparing two
    /// differently-derived columns (mirroring `split_part(m1.endpoint,':',1)
    /// = m2.ip`) of the same outer-aliased, multi-group `main`-style CTE.
    /// Structural check only — DataFusion represents a `JOIN ... ON`
    /// condition as the `Join` node's own predicate, not a `Filter`, so
    /// this shape was never actually exposed to the bug the tests above
    /// guard (confirmed: both sides already pushed down cleanly, with or
    /// without this fix) — kept as a regression check that self-joins on
    /// this shape keep working, not as a demonstration of the fix itself.
    #[tokio::test]
    async fn self_join_on_outer_aliased_multi_group_still_pushes_both_sides() {
        let ctx = ctx_with_udf(
            meta_with(&["ts", "proto", "dport", "bytes"]),
            FallbackMode::Error,
        );
        let plan = optimized(
            &ctx,
            "WITH main AS ( \
               SELECT qw_terms(proto, 'size=9999') AS host, \
                      qw_terms(dport, 'size=9999') AS port_col \
               FROM idx \
               GROUP BY qw_terms(proto, 'size=9999'), qw_terms(dport, 'size=9999') \
             ) \
             SELECT m1.host, m2.port_col \
             FROM main m1 JOIN main m2 ON CAST(m1.port_col AS VARCHAR) = m2.host",
        )
        .await
        .expect("pushdown with self-join on outer-aliased group should succeed");

        assert!(!has_aggregate(&plan), "both sides pushed down");
        fn count_qw_agg_scans(plan: &LogicalPlan) -> usize {
            let here = usize::from(
                find_agg_body(plan).is_some() && matches!(plan, LogicalPlan::TableScan(_)),
            );
            here + plan
                .inputs()
                .iter()
                .map(|i| count_qw_agg_scans(i))
                .sum::<usize>()
        }
        assert_eq!(
            count_qw_agg_scans(&plan),
            2,
            "both self-join branches should be independently pushed down: {}",
            plan.display_indent()
        );
    }

    /// Regression for one mechanism behind TBD-31 #8 (Overlay's `peers_sec`
    /// self-join, confirmed live 2026-08-26: `Optimizer rule
    /// 'optimize_projections' failed: Schema error: No field named
    /// i."10"...`). This shape — a self-join whose JOIN condition pushes a
    /// predicate into one branch, combined with a second, nested
    /// `qw_terms(...)` aggregate LEFT JOINed inside the same CTE — makes
    /// DataFusion's own filter/predicate pushdown introduce an
    /// intermediate `Projection` that computes a shared subexpression
    /// under a synthetic name (`__common_expr_N`) rather than a bare
    /// column. Before this fix, `find_qw_scan`'s Projection-passthrough
    /// only tolerated bare-column projections and gave up on anything
    /// computed — silently leaving that branch's Aggregate un-pushed-down
    /// (a raw, in-memory aggregate over the full unfiltered scan) instead
    /// of erroring OR pushing down correctly. `find_qw_scan` now
    /// substitutes through a computed Projection's own output names
    /// instead of giving up. Confirmed this specific "one branch silently
    /// never gets pushed down" symptom is fixed by this change (assertion
    /// below); the live `Schema error` itself involves more layers
    /// (postgres joins, deeper nesting) not fully reproduced here — see
    /// internal notes TBD-31 #8 for what's independently live-verified.
    #[tokio::test]
    async fn self_join_with_nested_aggregate_pushes_down_both_branches() {
        let ctx = ctx_with_udf(
            meta_with(&["ts", "proto", "dport", "bytes"]),
            FallbackMode::Error,
        );
        let sql = "WITH main AS ( \
               SELECT i.host, i.iface, second.tag \
               FROM ( \
                 SELECT qw_terms(proto, 'size=9999,min=1') AS host, \
                        qw_terms(dport, 'size=9999,min=1') AS iface \
                 FROM idx GROUP BY qw_terms(proto, 'size=9999,min=1'), \
                                   qw_terms(dport, 'size=9999,min=1') \
               ) AS i \
               LEFT JOIN ( \
                 SELECT DISTINCT iface2, host2, \
                        FIRST_VALUE(tag) AS tag \
                 FROM ( \
                   SELECT qw_terms(proto, 'size=9999,min=1') AS host2, \
                          qw_terms(bytes, 'size=9999,min=1') AS iface2, \
                          qw_terms(proto, 'size=1,min=1') AS tag \
                   FROM idx GROUP BY qw_terms(proto, 'size=9999,min=1'), \
                                     qw_terms(bytes, 'size=9999,min=1'), \
                                     qw_terms(proto, 'size=1,min=1') \
                 ) AS j \
                 GROUP BY iface2, host2 \
               ) AS second ON i.host = second.host2 AND i.iface = second.iface2 \
             ) \
             SELECT DISTINCT m2.tag \
             FROM main m1 INNER JOIN main m2 ON \
                 m1.host != 'NO_DATA' AND SPLIT_PART(m1.host, ':', 1) = m2.host \
             WHERE REGEXP_LIKE(m1.host, '.*') \
             AND m2.iface IS NOT NULL \
             AND m2.tag != ''";

        let plan = optimized(&ctx, sql)
            .await
            .expect("self-join with a nested second aggregate should plan successfully");
        // The `second`/`j` side's own outer `DISTINCT ... GROUP BY` (a regular
        // SQL aggregate layered on top of the pushed-down qw_terms result,
        // exactly like the real `bfd_state` view's array_agg/group-by layer)
        // is expected to survive — it is NOT a Quickwit-pushable aggregate.
        // What must NOT survive is a raw `QwIndexProvider` scan sitting
        // directly under an Aggregate — that means `find_qw_scan` gave up on
        // that branch again and it silently fell back to an in-memory scan.
        fn find_unpushed_qw_aggregate(plan: &LogicalPlan) -> bool {
            if let LogicalPlan::Aggregate(a) = plan {
                if let Some((scan, _)) = find_qw_scan(&a.input) {
                    if downcast_qw_provider(scan).is_some() {
                        return true;
                    }
                }
            }
            plan.inputs().iter().any(|i| find_unpushed_qw_aggregate(i))
        }
        assert!(
            !find_unpushed_qw_aggregate(&plan),
            "a raw, un-pushed-down Quickwit aggregate survived — find_qw_scan gave up \
             on some branch: {}",
            plan.display_indent()
        );
        // Both self-join branches (m1, m2) each pushed down both their own
        // `i` and nested `second`/`j` aggregates: 4 QwAggProvider scans total.
        fn count_qw_agg_scans(plan: &LogicalPlan) -> usize {
            let here = usize::from(
                find_agg_body(plan).is_some() && matches!(plan, LogicalPlan::TableScan(_)),
            );
            here + plan
                .inputs()
                .iter()
                .map(|i| count_qw_agg_scans(i))
                .sum::<usize>()
        }
        assert_eq!(
            count_qw_agg_scans(&plan),
            4,
            "expected 4 pushed-down scans (i + second, on each of m1/m2): {}",
            plan.display_indent()
        );
    }

    #[tokio::test]
    async fn pushdown_date_histogram_sum() {
        let ctx = ctx_with(
            meta_with(&["ts", "proto", "dport", "bytes"]),
            FallbackMode::Error,
        );
        let plan = optimized(
            &ctx,
            "SELECT date_bin(INTERVAL '1' HOUR, ts) AS t, sum(bytes) AS total \
             FROM idx GROUP BY date_bin(INTERVAL '1' HOUR, ts)",
        )
        .await
        .expect("histogram pushdown should succeed");

        assert!(!has_aggregate(&plan), "aggregate pushed down");
        let body = find_agg_body(&plan).expect("QwAggProvider in plan");
        // histogram id=1 (date_histogram fixed_interval 3600s) + sum(bytes) id=2.
        assert_eq!(
            body["aggs"]["1"]["date_histogram"]["field"],
            Value::String("ts".into())
        );
        assert_eq!(
            body["aggs"]["1"]["date_histogram"]["fixed_interval"],
            Value::String("3600s".into())
        );
        assert_eq!(
            body["aggs"]["1"]["aggs"]["2"]["sum"]["field"],
            Value::String("bytes".into())
        );

        // Çıktı: t Timestamp(ns,UTC), total Int64 (sum of Int64).
        let fields = plan.schema().fields();
        assert_eq!(fields[0].name(), "t");
        assert_eq!(
            fields[0].data_type(),
            &DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
        );
        assert_eq!(fields[1].name(), "total");
        assert_eq!(fields[1].data_type(), &DataType::Int64);
    }

    #[tokio::test]
    async fn unsupported_aggregate_errors_by_default() {
        // stddev → count/sum/avg/min/max dışı → push edilemez → hata.
        let ctx = ctx_with(
            meta_with(&["ts", "proto", "dport", "bytes"]),
            FallbackMode::Error,
        );
        let err = optimized(&ctx, "SELECT stddev(bytes) FROM idx")
            .await
            .expect_err("stddev cannot push down → error")
            .to_string();
        assert!(
            err.contains("cannot be pushed down"),
            "actionable error: {err}"
        );
    }

    #[tokio::test]
    async fn unsupported_aggregate_falls_back_to_scan() {
        let ctx = ctx_with(
            meta_with(&["ts", "proto", "dport", "bytes"]),
            FallbackMode::CappedScan,
        );
        let plan = optimized(&ctx, "SELECT stddev(bytes) FROM idx")
            .await
            .expect("scan fallback → no error");
        // capped-scan: aggregate düğümü korunur (in-memory), pushdown yok.
        assert!(
            has_aggregate(&plan),
            "aggregate retained under scan fallback"
        );
        assert!(
            find_agg_body(&plan).is_none(),
            "no QwAggProvider — raw scan path"
        );
    }

    #[tokio::test]
    async fn count_distinct_pushes_inner_terms() {
        // count(DISTINCT proto): DataFusion single_distinct_to_groupby ile iç
        // `GROUP BY proto`'ya rewrite eder → kuralımız bunu terms olarak push
        // eder (terms_size ile sınırlı, low-cardinality'de exact). Hata YOK.
        let ctx = ctx_with(
            meta_with(&["ts", "proto", "dport", "bytes"]),
            FallbackMode::Error,
        );
        let plan = optimized(&ctx, "SELECT count(DISTINCT proto) FROM idx")
            .await
            .expect("count(distinct) → inner terms pushdown, no error");
        let body = find_agg_body(&plan).expect("inner GROUP BY proto pushed as terms");
        assert_eq!(
            body["aggs"]["1"]["terms"]["field"],
            Value::String("proto".into())
        );
    }

    #[tokio::test]
    async fn reject_non_fast_group_field() {
        // proto fast değil → GROUP BY proto push edilemez.
        let ctx = ctx_with(meta_with(&["ts", "dport", "bytes"]), FallbackMode::Error);
        let err = optimized(&ctx, "SELECT proto, count(*) FROM idx GROUP BY proto")
            .await
            .expect_err("non-fast group field → error")
            .to_string();
        assert!(err.contains("not a Quickwit fast field"), "reason: {err}");
    }

    #[tokio::test]
    async fn reject_computed_group_key() {
        let ctx = ctx_with(
            meta_with(&["ts", "proto", "dport", "bytes"]),
            FallbackMode::Error,
        );
        // GROUP BY substr(proto,1,2) — scripted key, Quickwit yapamaz.
        let err = optimized(
            &ctx,
            "SELECT substr(proto, 1, 2) AS p, count(*) FROM idx GROUP BY substr(proto, 1, 2)",
        )
        .await
        .expect_err("computed group key → error")
        .to_string();
        assert!(err.contains("cannot be pushed down"), "error: {err}");
    }

    #[tokio::test]
    async fn other_table_untouched() {
        // QwIndexProvider olmayan tablo: kural inert, normal aggregate kalır.
        let ctx = SessionContext::new();
        ctx.add_optimizer_rule(Arc::new(QwAggPushdownRule::with(
            FallbackMode::Error,
            10_000,
        )));
        ctx.sql("CREATE TABLE t(a INT, b INT)").await.unwrap();
        let plan = optimized(&ctx, "SELECT a, count(*) FROM t GROUP BY a")
            .await
            .expect("non-quickwit aggregate untouched");
        assert!(has_aggregate(&plan), "normal aggregate preserved");
    }

    #[tokio::test]
    async fn idempotent_no_reapply() {
        // Optimizer fixpoint'e kadar koşar; kural kendi çıktısında tekrar
        // tetiklenmemeli (sonsuz döngü/çökme olmamalı) → optimize başarılı + tek scan.
        let ctx = ctx_with(
            meta_with(&["ts", "proto", "dport", "bytes"]),
            FallbackMode::Error,
        );
        let plan = optimized(&ctx, "SELECT proto, count(*) FROM idx GROUP BY proto")
            .await
            .expect("converges");
        assert!(find_agg_body(&plan).is_some());
        assert!(!has_aggregate(&plan));
    }

    #[tokio::test]
    async fn date_histogram_on_non_timestamp_fast_field() {
        // scored_at fast datetime ama timestamp_field değil (ts). Tier-1.5:
        // yine de date_histogram push edilmeli.
        let ctx = ctx_with(
            meta_with(&["ts", "scored_at", "proto", "dport", "bytes"]),
            FallbackMode::Error,
        );
        let plan = optimized(
            &ctx,
            "SELECT date_bin(INTERVAL '5' MINUTE, scored_at) AS t, count(*) \
             FROM idx GROUP BY date_bin(INTERVAL '5' MINUTE, scored_at)",
        )
        .await
        .expect("date_histogram on non-timestamp fast field pushes");
        let body = find_agg_body(&plan).expect("pushed");
        assert_eq!(
            body["aggs"]["1"]["date_histogram"]["field"],
            Value::String("scored_at".into())
        );
        assert_eq!(
            body["aggs"]["1"]["date_histogram"]["fixed_interval"],
            Value::String("300s".into())
        );
        // count(*) hâlâ timestamp_field (ts) value_count'ı.
        assert_eq!(
            body["aggs"]["1"]["aggs"]["2"]["value_count"]["field"],
            Value::String("ts".into())
        );
    }

    #[tokio::test]
    async fn reject_calendar_interval() {
        // INTERVAL '1' MONTH → Quickwit fixed_interval ile ifade edilemez → error.
        let ctx = ctx_with(
            meta_with(&["ts", "proto", "dport", "bytes"]),
            FallbackMode::Error,
        );
        let err = optimized(
            &ctx,
            "SELECT date_bin(INTERVAL '1' MONTH, ts) AS t, count(*) \
             FROM idx GROUP BY date_bin(INTERVAL '1' MONTH, ts)",
        )
        .await
        .expect_err("calendar month interval → error")
        .to_string();
        assert!(err.contains("cannot be pushed down"), "error: {err}");
    }

    #[tokio::test]
    async fn time_range_to_start_end_timestamp() {
        let ctx = ctx_with(
            meta_with(&["ts", "proto", "dport", "bytes"]),
            FallbackMode::Error,
        );
        let plan = optimized(
            &ctx,
            "SELECT proto, count(*) FROM idx \
             WHERE ts >= TIMESTAMP '2026-01-01T00:00:00Z' \
               AND ts <  TIMESTAMP '2026-01-02T00:00:00Z' \
             GROUP BY proto",
        )
        .await
        .expect("time-range pushdown");
        let body = find_agg_body(&plan).expect("QwAggProvider in plan");
        // 2026-01-01Z = 1767225600, 2026-01-02Z = 1767312000 (epoch seconds).
        assert_eq!(body["start_timestamp"], Value::from(1_767_225_600_i64));
        assert_eq!(body["end_timestamp"], Value::from(1_767_312_000_i64));
        // Zaman predicate'leri query'ye girmemeli (yalnız time-range).
        assert_eq!(body["query"], Value::String("*".into()));
    }

    /// Helper: register qw_terms UDF in a context.
    fn ctx_with_udf(meta: IndexMeta, fallback: FallbackMode) -> SessionContext {
        let ctx = ctx_with(meta, fallback);
        crate::udf::register_qw_terms_udf(&ctx);
        ctx
    }

    #[tokio::test]
    async fn qw_terms_hint_size_and_min() {
        // GROUP BY qw_terms(proto, 'size=50,min=2') → terms size=50, min_doc_count=2
        let ctx = ctx_with_udf(
            meta_with(&["ts", "proto", "dport", "bytes"]),
            FallbackMode::Error,
        );
        let plan = optimized(
            &ctx,
            "SELECT qw_terms(proto, 'size=50,min=2') AS proto, count(*) \
             FROM idx GROUP BY qw_terms(proto, 'size=50,min=2')",
        )
        .await
        .expect("qw_terms hint pushdown");

        assert!(!has_aggregate(&plan), "aggregate pushed down");
        let body = find_agg_body(&plan).expect("QwAggProvider");
        assert_eq!(
            body["aggs"]["1"]["terms"]["field"],
            Value::String("proto".into())
        );
        assert_eq!(body["aggs"]["1"]["terms"]["size"], Value::from(50_i64));
        assert_eq!(
            body["aggs"]["1"]["terms"]["min_doc_count"],
            Value::from(2_i64)
        );
    }

    #[tokio::test]
    async fn limit_sets_first_terms_size() {
        // LIMIT 25 on terms query → first terms size=25
        let ctx = ctx_with(
            meta_with(&["ts", "proto", "dport", "bytes"]),
            FallbackMode::Error,
        );
        let plan = optimized(
            &ctx,
            "SELECT proto, count(*) FROM idx GROUP BY proto LIMIT 25",
        )
        .await
        .expect("LIMIT terms size pushdown");

        assert!(!has_aggregate(&plan), "aggregate pushed down");
        let body = find_agg_body(&plan).expect("QwAggProvider");
        assert_eq!(
            body["aggs"]["1"]["terms"]["field"],
            Value::String("proto".into())
        );
        assert_eq!(body["aggs"]["1"]["terms"]["size"], Value::from(25_i64));
    }

    #[tokio::test]
    async fn qw_terms_hint_overrides_limit() {
        // qw_terms size=50 takes precedence over LIMIT 10 for that key
        let ctx = ctx_with_udf(
            meta_with(&["ts", "proto", "dport", "bytes"]),
            FallbackMode::Error,
        );
        let plan = optimized(
            &ctx,
            "SELECT qw_terms(proto, 'size=50') AS proto, count(*) \
             FROM idx GROUP BY qw_terms(proto, 'size=50') LIMIT 10",
        )
        .await
        .expect("qw_terms overrides LIMIT");

        let body = find_agg_body(&plan).expect("QwAggProvider");
        // qw_terms hint wins — size=50, not 10
        assert_eq!(body["aggs"]["1"]["terms"]["size"], Value::from(50_i64));
    }

    #[tokio::test]
    async fn limit_only_first_terms_affected() {
        // Two GROUP BY terms: LIMIT applies to first key only; second gets default
        let ctx = ctx_with(
            meta_with(&["ts", "proto", "dport", "bytes"]),
            FallbackMode::Error,
        );
        let plan = optimized(
            &ctx,
            "SELECT proto, dport, count(*) FROM idx GROUP BY proto, dport LIMIT 5",
        )
        .await
        .expect("LIMIT first terms only");

        let body = find_agg_body(&plan).expect("QwAggProvider");
        // First terms (proto) → size=5
        assert_eq!(body["aggs"]["1"]["terms"]["size"], Value::from(5_i64));
        // Second terms (dport) → default 10_000
        assert_eq!(
            body["aggs"]["1"]["aggs"]["2"]["terms"]["size"],
            Value::from(10_000_i64)
        );
    }

    // ── TBD-31 #8 ────────────────────────────────────────────────────────
    //
    // STATUS: ROOT-CAUSED AND FIXED (2026-08-28, investigation #3). These
    // tests were canaries asserting the bug still reproduced; they now
    // assert the opposite — that these shapes optimize cleanly and produce
    // an internally consistent plan. If one starts failing again, the fix in
    // `try_repair_stranded_qw_terms_filter` has regressed.
    //
    // ⚠️ Investigations #1 and #2 both concluded this was "almost certainly
    // a genuine DataFusion-core `optimize_projections` bug, NOT this
    // project's own rule". That conclusion was WRONG, and the reasoning that
    // produced it ("`try_repair_stranded_qw_terms_filter` requires a
    // Filter's child to be a bare `TableScan`, and the trigger shape always
    // has `SubqueryAlias` layers, so it can never match") was wrong because
    // it reasoned about the *parsed* plan: DataFusion's own `PushDownFilter`
    // pushes the Filter below those `SubqueryAlias` layers long before this
    // rule ever runs, so the shape it actually sees IS `Filter -> [Projection]
    // -> TableScan`. Lesson recorded because it cost two full investigations:
    // reason about the plan the rule *receives*, dumped rule-by-rule, not the
    // one the SQL text suggests.
    //
    // THE ACTUAL DEFECT (proven by a rule-by-rule optimizer dump):
    // DataFusion runs the rule pipeline in repeated passes. In pass 1,
    // `optimize_projections` (step 24) narrows the qw_agg scan to
    // `TableScan: qw_agg() projection=[2]`; then `rustrino_qw_agg_pushdown`
    // (step 25, appended last by `add_optimizer_rule`) hits the Filter above
    // it, absorbs the predicate into the Quickwit query — and rebuilt the
    // replacement scan with `LogicalPlanBuilder::scan(..., None)`, i.e. with
    // the projection thrown away. The Filter node it replaced had a 1-field
    // schema; the replacement scan had the provider's full 9. Ancestors
    // (`SubqueryAlias: i`, `Projection`, `Join`) cache their own `DFSchema`
    // and are NOT recomputed by the `transform_down` driving this rule, so
    // `SubqueryAlias: i [2:Utf8;N]` was left sitting directly on top of a
    // 9-field scan — a structurally invalid plan. Pass 2's
    // `optimize_projections` then walked it and emitted the production
    // signature: `Schema error: No field named i."10". Valid fields are
    // i."3", i."3_str", i."2", i."2_str".` — the "valid fields" list being
    // literally the stale cached alias schema.
    //
    // THE FIX: rebuild the scan with the original's
    // `projection`/`filters`/`fetch` (`scan_with_filters_fetch`), which makes
    // the replacement schema-identical to the `Filter` it replaces *by
    // construction*, plus a schema-equality guard that bails out
    // (`Ok(None)`, leaving the plan untouched) rather than ever emitting an
    // inconsistent plan again. Discarding the projection was also a
    // correctness-adjacent pessimization in its own right — it re-widened an
    // already-pruned scan back to full width on every repair.
    //
    // COVERAGE PROVEN BY THE TESTS BELOW: both real-world casualty families
    // turn out to be the SAME defect, contrary to the two-distinct-bugs
    // hypothesis in internal notes:
    //   Family A (self-join present)   — `Overlay`'s `peers_sec`:
    //       `tbd31_8_full_main_plus_bfd_self_join`,
    //       `tbd31_8_bisect_two_projections_plus_filter`,
    //       `tbd31_8_bisect_left_join_outer`.
    //   Family B (NO self-join anywhere) — `an SLA dashboard` p11 /
    //       `a device dashboard` p9 / QoS `interfaces_trino`:
    //       `tbd31_8_family_b_qos_interfaces_trino_left_join`,
    //       `tbd31_8_family_b_sla_graph_outer_reaggregation`.
    // What united them was never the join topology; it was "a `Filter` that
    // `PushDownFilter` relocated onto a `QwAggProvider` scan, under at least
    // one schema-caching ancestor". Both families always had one: Family A
    // from the inner `WHERE ... IS NOT NULL` in the CTE, Family B from the
    // `where "2" IS NOT NULL` / `where overlay != 'None'` inside the
    // `view_*_rustrino` definitions themselves.
    //
    // STILL OPEN / NOT PROVEN HERE: (a) TBD-31 #7 (a filter stranded above a
    // self-`JOIN` rather than above a Projection) is a genuinely different
    // gap and is NOT addressed by this fix; (b) the "why does `Endpoint.json`
    // work today?" puzzle from investigation #2 is now moot as a diagnostic
    // (the bug is fixed for every shape tested) but was never explained;
    // (c) these are logical-plan tests only — no live Quickwit round-trip is
    // exercised, so "the panel now returns the right rows" needs live
    // verification against the 5 dashboards before TBD-31 #8 is closed.

    /// Walks every node of a plan and asserts its cached `DFSchema` still
    /// describes what the node would compute from its (possibly rewritten)
    /// children — i.e. no ancestor is left holding a schema that no longer
    /// matches its subtree. This is *exactly* the invariant TBD-31 #8
    /// violated, and it fails on the pre-fix plans while `into_optimized_plan`
    /// itself would only blow up later inside `optimize_projections`.
    fn assert_no_stale_schemas(plan: &LogicalPlan, ctx: &str) {
        use datafusion::common::tree_node::TreeNodeRecursion;
        plan.apply(|node| {
            let cached = Arc::clone(node.schema());
            let recomputed = node
                .clone()
                .recompute_schema()
                .unwrap_or_else(|e| panic!("{ctx}: recompute_schema failed on {node:?}: {e}"));
            assert!(
                qualified_schema_matches(&cached, recomputed.schema()),
                "{ctx}: stale cached schema on `{}`\n  cached:     {:?}\n  recomputed: {:?}\n\
                 full plan:\n{}",
                node.display(),
                cached.fields(),
                recomputed.schema().fields(),
                plan.display_indent_schema(),
            );
            Ok(TreeNodeRecursion::Continue)
        })
        .expect("plan walk");
    }

    /// Every `TableScan(QwAggProvider)` node's `projection`, in plan order —
    /// used to assert the repair keeps a scan pruned instead of re-widening it
    /// back to the provider's full column list (the second half of the
    /// TBD-31 #8 defect).
    fn qw_agg_scan_projections(plan: &LogicalPlan) -> Vec<Option<Vec<usize>>> {
        walk_qw_agg_scans(plan, |ts, _| ts.projection.clone())
    }

    /// Every `QwAggProvider` scan's Quickwit `query` string, in plan order —
    /// used to prove an absorbed `Filter` actually reached the Quickwit request
    /// instead of being silently dropped (the TBD-31 #3 failure mode this
    /// repair exists to prevent).
    fn qw_agg_scan_queries(plan: &LogicalPlan) -> Vec<String> {
        walk_qw_agg_scans(plan, |_, p| {
            p.body
                .get("query")
                .and_then(|q| q.as_str())
                .unwrap_or("<none>")
                .to_string()
        })
    }

    fn walk_qw_agg_scans<T>(
        plan: &LogicalPlan,
        f: impl Fn(&TableScan, &QwAggProvider) -> T,
    ) -> Vec<T> {
        use datafusion::common::tree_node::TreeNodeRecursion;
        let mut out = Vec::new();
        plan.apply(|node| {
            if let LogicalPlan::TableScan(ts) = node {
                if let Some(dts) = ts.source.as_any().downcast_ref::<DefaultTableSource>() {
                    if let Some(p) = dts.table_provider.as_any().downcast_ref::<QwAggProvider>() {
                        out.push(f(ts, p));
                    }
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .expect("plan walk");
        out
    }

    /// Bisection B (is the Filter actually essential, or does bare nesting
    /// depth alone break it?): identical to bisection A minus the
    /// `WHERE b.host IS NOT NULL` — just two stacked Projections over the
    /// TableScan, then self-joined, no Filter node anywhere. This passes
    /// cleanly, isolating the Filter (not the extra Projection layer) as
    /// the essential ingredient.
    #[tokio::test]
    async fn tbd31_8_bisect_double_projection_no_filter() {
        let ctx = SessionContext::new();
        ctx.register_udtf(
            "qw_agg",
            Arc::new(crate::agg::QwAggTvf::new(
                dummy_client(),
                Some("metrics_idx".into()),
                false,
                None,
                None,
            )),
        );
        ctx.add_optimizer_rule(Arc::new(QwAggPushdownRule::with(
            FallbackMode::Error,
            10_000,
        )));

        let dsl = "[\
            histogram(id=3, field=span_start_timestamp_nanos, interval=1h, min=1), \
            terms(id=2, field=span_attributes.h, size=9999, min=1), \
            terms(id=4, field=span_attributes.m_iface, size=9999, min=1), \
            terms(id=10, field=span_attributes.m_status_text, size=1, order=id:11:desc, min=1), \
            max(id=11, field=span_start_timestamp_nanos)\
        ]";
        let sql = format!(
            r#"WITH wrapped AS (
                SELECT b.host, b.iface, b.status_text
                FROM (
                    select "10" status_text, "4" iface, "2" host
                    from qw_agg('metrics_idx', '{dsl}', 0, 1, 'span_attributes.p:demo_bfd') as i
                ) AS b
            )
            SELECT w1.host, w2.status_text
            FROM wrapped w1
            JOIN wrapped w2 ON w1.host = w2.host
            WHERE w2.iface IS NOT NULL"#
        );

        let plan = optimized(&ctx, &sql).await.unwrap_or_else(|e| {
            panic!(
                "a bare double-Projection self-join (no Filter) should not error — if it \
                 now does, TBD-31 #8's trigger condition has changed, re-investigate: {e}"
            )
        });
        // Negative control: with no Filter there is nothing for
        // `try_repair_stranded_qw_terms_filter` to rewrite, so this shape was
        // always fine — it stays the "the fix didn't break the healthy path"
        // reference point.
        assert_no_stale_schemas(&plan, "tbd31_8_bisect_double_projection_no_filter");
    }

    /// Bisection C — real-world puzzle: `Endpoint.json`'s live, deployed,
    /// already-live-verified-working panel (TBD-31 #3/#7) has the SAME
    /// `main` LEFT JOIN `bfd` + self-join shape as `peers_sec` — including
    /// an inner `WHERE span_attributes_m_ip_addr IS NOT NULL` filter — yet
    /// it demonstrably works in production. This test isolates one
    /// candidate difference: Endpoint's outer self-join is `LEFT JOIN`, not
    /// `INNER JOIN` like `peers_sec`'s. Identical to bisection A/B's shape
    /// otherwise (same DSL, same inner Filter). If this succeeds where
    /// bisection A failed, outer JOIN type is a real factor and worth
    /// following up; if it also fails, JOIN type is ruled out and the real
    /// differentiator (still unexplained) lies elsewhere — e.g. the second
    /// `sites` join, the outer-SELECT's exact reference pattern, or
    /// something about `main`'s own qw_terms-pushdown Aggregate specifically
    /// (present in Endpoint/peers_sec, absent from this whole bisection
    /// series) interacting differently once real (not synthetic) field
    /// counts/positions are involved.
    #[tokio::test]
    async fn tbd31_8_bisect_left_join_outer() {
        let ctx = SessionContext::new();
        ctx.register_udtf(
            "qw_agg",
            Arc::new(crate::agg::QwAggTvf::new(
                dummy_client(),
                Some("metrics_idx".into()),
                false,
                None,
                None,
            )),
        );
        ctx.add_optimizer_rule(Arc::new(QwAggPushdownRule::with(
            FallbackMode::Error,
            10_000,
        )));

        let dsl = "[\
            histogram(id=3, field=span_start_timestamp_nanos, interval=1h, min=1), \
            terms(id=2, field=span_attributes.h, size=9999, min=1), \
            terms(id=4, field=span_attributes.m_iface, size=9999, min=1), \
            terms(id=10, field=span_attributes.m_status_text, size=1, order=id:11:desc, min=1), \
            max(id=11, field=span_start_timestamp_nanos)\
        ]";
        let sql = format!(
            r#"WITH wrapped AS (
                SELECT b.host, b.iface, b.status_text
                FROM (
                    select "10" status_text, "4" iface, "2" host
                    from qw_agg('metrics_idx', '{dsl}', 0, 1, 'span_attributes.p:demo_bfd') as i
                ) AS b
                WHERE b.host IS NOT NULL
            )
            SELECT w1.host, w2.status_text
            FROM wrapped w1
            LEFT JOIN wrapped w2 ON w1.host = w2.host
            WHERE w2.iface IS NOT NULL"#
        );

        // Historical note: LEFT vs INNER at the outer self-join made no
        // difference — both failed identically pre-fix, and both pass now.
        // Consistent with the real root cause, which has nothing to do with
        // join topology.
        let plan = optimized(&ctx, &sql).await.unwrap_or_else(|e| {
            panic!("TBD-31 #8 REGRESSED on bisection C (LEFT JOIN outer): {e}")
        });
        assert_no_stale_schemas(&plan, "tbd31_8_bisect_left_join_outer");
    }

    /// Shared `metrics_idx` `QwIndexProvider` for the Family B repros: the field
    /// set the real dashboards' `qw_terms(...)` auto-pushdown side uses, all
    /// declared fast so pushdown is never rejected for an unrelated reason.
    fn metrics_idx_index_provider() -> Arc<QwIndexProvider> {
        let str_fields = [
            "span_attributes.h",
            "span_attributes.pi",
            "span_attributes.ti",
            "span_attributes.t",
            "span_attributes.p",
            "span_attributes.m_name",
        ];
        let mut fields: Vec<Field> = vec![Field::new(
            "span_start_timestamp_nanos",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            true,
        )];
        fields.extend(
            str_fields
                .iter()
                .map(|f| Field::new(*f, DataType::Utf8, true)),
        );
        fields.push(Field::new("span_attributes.value", DataType::Float64, true));
        let mut fast_fields: HashSet<String> = str_fields.iter().map(|s| s.to_string()).collect();
        fast_fields.insert("span_start_timestamp_nanos".to_string());
        fast_fields.insert("span_attributes.value".to_string());
        Arc::new(QwIndexProvider::new_with_meta(
            dummy_client(),
            "metrics_idx".into(),
            Arc::new(IndexMeta {
                schema: Arc::new(Schema::new(fields)),
                timestamp_field: Some("span_start_timestamp_nanos".into()),
                fast_fields,
                json_fields: Vec::new(),
                timestamp_is_alias: false,
                nested_pending: false,
            }),
        ))
    }
}
