//! `qw_raw` TVF — Quickwit `/api/v1/<index>/search` ham hits → Arrow.
//!
//! Java `RawQuery` tam parametre paritesi (3c-v). Pozisyonel argümanlar:
//!
//! 1. `qwindex`           (VARCHAR, zorunlu — config'te `default_index` varsa atlanabilir)
//! 2. `query`             (VARCHAR, default `'*'`)
//! 3. `max_hits`          (BIGINT/VARCHAR, default 1000)
//! 4. `start_timestamp`   (BIGINT/VARCHAR, epoch sn, default now-15min)
//! 5. `end_timestamp`     (BIGINT/VARCHAR, epoch sn, default now)
//! 6. `compat`            (BOOL/VARCHAR, default false — true→tüm kolonlar Utf8)
//! 7. `cache`             (BOOL/VARCHAR, default true — false→cache read bypass)
//! 8. `columns`           (VARCHAR, optional — `'parent.child,...'` nested flatten)
//! 9. `aggs`              (VARCHAR, default `''` — Quickwit agg DSL JSON; boşsa atlanır)
//! 10. `name`             (VARCHAR, no-op — Java compat metadata)
//! 11. `dbtype`           (VARCHAR, no-op — Java compat metadata)
//! 12. `replacefromcolumns` (VARCHAR, no-op — Java compat metadata)
//! 13. `hasjs`            (VARCHAR, no-op — Java compat metadata; Rustrino'da JS eval yok)
//! 14. `sqlversion`       (VARCHAR, no-op — Java compat metadata)

use std::sync::Arc;

use chrono::Utc;
use datafusion::catalog::TableFunctionImpl;
use datafusion::catalog::TableProvider;
use datafusion::common::ScalarValue;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::Expr;
use tracing::debug;

use crate::client::QuickwitClient;
use crate::raw_provider::QwRawProvider;

#[derive(Debug)]
pub struct QwRawTvf {
    client: Arc<QuickwitClient>,
    default_index: Option<String>,
    enable_history: bool,
    history_index: Option<serde_json::Value>,
    history_cutoff_hours: Option<u64>,
}

impl QwRawTvf {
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
struct RawArgs {
    qwindex: String,
    query: String,
    max_hits: u64,
    start_ts: i64,
    end_ts: i64,
    compat: bool,
    cache: bool,
    /// `(parent, child, alias)` tuple per requested column.
    columns: Vec<(String, String, String)>,
    /// Quickwit aggregation DSL JSON (arg 9). Boşsa search body'ye eklenmez.
    aggs: Option<String>,
    /// Optional per-query history overrides (args 15, 16, 17).
    enable_history: Option<bool>,
    history_index: Option<String>,
    history_cutoff_hours: Option<u64>,
}

impl RawArgs {
    fn from_exprs(args: &[Expr], default_index: Option<&str>) -> DfResult<Self> {
        let mut iter = args.iter();

        let qwindex = match iter.next() {
            Some(Expr::Literal(ScalarValue::Utf8(Some(s)), _))
            | Some(Expr::Literal(ScalarValue::LargeUtf8(Some(s)), _))
            | Some(Expr::Literal(ScalarValue::Utf8View(Some(s)), _)) => s.clone(),
            Some(other) => {
                return Err(DataFusionError::Plan(format!(
                    "qw_raw: 1. argüman qwindex (VARCHAR) olmalı, got {other:?}"
                )))
            }
            None => default_index.map(str::to_string).ok_or_else(|| {
                DataFusionError::Plan(
                    "qw_raw: qwindex zorunlu (config'te default_index de yok)".into(),
                )
            })?,
        };

        let query = match iter.next() {
            Some(Expr::Literal(ScalarValue::Utf8(Some(s)), _))
            | Some(Expr::Literal(ScalarValue::LargeUtf8(Some(s)), _))
            | Some(Expr::Literal(ScalarValue::Utf8View(Some(s)), _)) => s.clone(),
            None => "*".to_string(),
            Some(other) => {
                return Err(DataFusionError::Plan(format!(
                    "qw_raw: 2. argüman query (VARCHAR), got {other:?}"
                )))
            }
        };

        let max_hits = match iter.next() {
            Some(e) => extract_int(e, "max_hits")? as u64,
            None => 1000,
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
                    "qw_raw: compat argümanı boolean/VARCHAR olmalı, got {other:?}"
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
                    "qw_raw: cache argümanı boolean/VARCHAR olmalı, got {other:?}"
                )))
            }
        };

        let columns = match iter.next() {
            Some(Expr::Literal(ScalarValue::Utf8(Some(s)), _))
            | Some(Expr::Literal(ScalarValue::LargeUtf8(Some(s)), _))
            | Some(Expr::Literal(ScalarValue::Utf8View(Some(s)), _)) => parse_columns_arg(s)?,
            None => Vec::new(),
            Some(other) => {
                return Err(DataFusionError::Plan(format!(
                    "qw_raw: columns argümanı VARCHAR olmalı, got {other:?}"
                )))
            }
        };

        // Arg 9: aggs — Quickwit agg DSL JSON (functional; boşsa atlanır)
        // grok #22: JSON that does not parse is a Plan error (it used to be
        // dropped silently in `scan`), as in `qw_agg`.
        let aggs = match iter.next() {
            Some(Expr::Literal(ScalarValue::Utf8(Some(s)), _))
            | Some(Expr::Literal(ScalarValue::LargeUtf8(Some(s)), _))
            | Some(Expr::Literal(ScalarValue::Utf8View(Some(s)), _)) => {
                let t = s.trim();
                if t.is_empty() {
                    None
                } else {
                    serde_json::from_str::<serde_json::Value>(t).map_err(|e| {
                        DataFusionError::Plan(format!("qw_raw: aggs JSON parse: {e}"))
                    })?;
                    Some(t.to_string())
                }
            }
            None => None,
            Some(_) => None,
        };

        // Args 10–14: name, dbtype, replacefromcolumns, hasjs, sqlversion
        // Java compat — accepted, silently ignored.
        for _ in 0..5 {
            iter.next();
        }

        // Arg 15: enable_history (BOOL/VARCHAR, optional per-query override)
        let enable_history = match iter.next() {
            Some(Expr::Literal(ScalarValue::Boolean(Some(b)), _)) => Some(*b),
            Some(Expr::Literal(ScalarValue::Utf8(Some(s)), _))
            | Some(Expr::Literal(ScalarValue::LargeUtf8(Some(s)), _))
            | Some(Expr::Literal(ScalarValue::Utf8View(Some(s)), _)) => {
                Some(s.eq_ignore_ascii_case("true"))
            }
            _ => None,
        };

        // Arg 16: history_index (VARCHAR, optional per-query override)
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

        // Arg 17: history_cutoff_hours (BIGINT/VARCHAR, optional per-query override)
        let history_cutoff_hours = match iter.next() {
            Some(e) => extract_int(e, "history_cutoff_hours")
                .ok()
                .map(|v| v as u64),
            _ => None,
        };

        Ok(RawArgs {
            qwindex,
            query,
            max_hits,
            start_ts,
            end_ts,
            compat,
            cache,
            columns,
            aggs,
            enable_history,
            history_index,
            history_cutoff_hours,
        })
    }
}

/// Parse the `columns` arg into `(parent, child, alias)` tuples.
///
/// Two forms supported (TBD-11):
/// - `<parent>.<child>` — nested key flatten (OpenTelemetry-style). The
///   alias = leaf basename after last dot (e.g. `attributes.host.uuid` → alias `uuid`).
/// - `<name>` — single segment, top-level field. parent is empty string,
///   child=alias=name. Used for dynamic-mode indexes (Quickwit `mode: dynamic`)
///   where doc-mapping declares no explicit field but the index accepts any
///   top-level key (e.g. `userinfo.eventid`, `userinfo.targetusername`).
///
/// Empty string → empty Vec (no extras). Whitespace-only entries skipped.
fn parse_columns_arg(s: &str) -> DfResult<Vec<(String, String, String)>> {
    let mut out = Vec::new();
    for raw in s.split(',') {
        let item = raw.trim();
        if item.is_empty() {
            continue;
        }
        // First dot wins — parent is a single JSON column name (attributes,
        // resource_attributes, span_attributes). Children can have dots
        // themselves (OpenTelemetry-style `host.uuid`, `log.file.name`).
        // Alias = basename after last dot (to keep field names short for SQL refs).
        match item.split_once('.') {
            Some((parent, child)) if !parent.is_empty() && !child.is_empty() => {
                let alias = child
                    .rsplit_once('.')
                    .map(|(_, tail)| tail)
                    .unwrap_or(child);
                out.push((parent.to_string(), child.to_string(), alias.to_string()));
            }
            _ if !item.contains('.') => {
                // Single-segment: top-level field (dynamic-mode index)
                out.push((String::new(), item.to_string(), item.to_string()));
            }
            _ => {
                return Err(DataFusionError::Plan(format!(
                    "qw_raw: columns entry '{item}' must be '<parent>.<child>' or '<name>'"
                )));
            }
        }
    }
    // grok #28: one alias must name one path. Repeating the same path is a
    // harmless duplicate; two different paths under one alias used to be
    // resolved silently (first wins, or a nested path replaced a top-level
    // one), so the column held values the user did not ask for.
    let mut deduped: Vec<(String, String, String)> = Vec::new();
    for (p, c, a) in out {
        match deduped.iter().find(|(_, _, existing_a)| existing_a == &a) {
            Some((ep, ec, _)) if ep == &p && ec == &c => {}
            Some((ep, ec, _)) => {
                return Err(DataFusionError::Plan(format!(
                    "qw_raw: columns alias '{a}' is used by two different paths ('{}' and '{}'); \
                     an alias is the last path segment, so hint at most one of them",
                    hint_path(ep, ec),
                    hint_path(&p, &c)
                )));
            }
            None => deduped.push((p, c, a)),
        }
    }
    Ok(deduped)
}

/// `(parent, child)` of a columns hint -> the Quickwit field path it reads.
fn hint_path(parent: &str, child: &str) -> String {
    if parent.is_empty() {
        child.to_string()
    } else {
        format!("{parent}.{child}")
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
            .map_err(|e| DataFusionError::Plan(format!("qw_raw: {name} string-to-int parse: {e}"))),
        other => Err(DataFusionError::Plan(format!(
            "qw_raw: {name} integer/VARCHAR olmalı, got {other:?}"
        ))),
    }
}

impl TableFunctionImpl for QwRawTvf {
    fn call(&self, args: &[Expr]) -> DfResult<Arc<dyn TableProvider>> {
        let raw = RawArgs::from_exprs(args, self.default_index.as_deref())?;
        debug!(?raw, "qw_raw çağrısı");

        let mut qwindex = raw.qwindex.clone();
        let effective_enable_history = raw.enable_history.unwrap_or(self.enable_history);
        let effective_cutoff_hours = raw.history_cutoff_hours.or(self.history_cutoff_hours);

        // N11: saturate, an i64-extreme window must not overflow.
        if effective_enable_history
            && crate::connector::should_route_to_history(
                raw.end_ts.saturating_sub(raw.start_ts),
                effective_cutoff_hours,
            )
        {
            if let Some(query_hist_idx) = &raw.history_index {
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

        // Schema discovery (small, cached): planning'i bu adımda blokluyoruz
        // — küçük HTTP çağrısı, `read_timeout_ms` ile sınırlı. Asıl data
        // fetch (`/search`) provider'ın async `scan()`'ında — server
        // `RUSTRINO_QUERY_TIMEOUT_SECS` ile cancellable.
        let client = self.client.clone();
        let qwindex_for_schema = qwindex.clone();
        let compat = raw.compat;
        let meta = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current()
                .block_on(async move { client.index_meta_for(&qwindex_for_schema, compat).await })
        })
        .map_err(|e| DataFusionError::External(e.into()))?;

        let base_schema = meta.schema.clone();
        // Q17: only the synthetic `timestamp` alias is filled from / filtered
        // as the timestamp field; a REAL stored `timestamp` field is left alone.
        let ts_field = meta.timestamp_field.clone().filter(|_| {
            meta.timestamp_is_alias || raw.columns.iter().any(|(_, c, _)| c == "timestamp")
        });

        // Augment schema with extra columns (M-rust-01 — `columns` hint).
        let schema = if raw.columns.is_empty() {
            base_schema
        } else {
            use datafusion::arrow::datatypes::{DataType, Field, Schema};
            let mut fields: Vec<Field> = base_schema
                .fields()
                .iter()
                .map(|f| f.as_ref().clone())
                .collect();
            let existing: std::collections::HashSet<String> =
                fields.iter().map(|f| f.name().clone()).collect();
            // A hint may take over the synthetic `timestamp` column (an alias
            // of the timestamp field, not a stored field): `field_paths` and
            // `ts_field` above already handle that case. A REAL stored
            // `timestamp` field (Q17) is protected like any other field.
            let synthetic_timestamp = meta.timestamp_is_alias;
            for (parent, child, alias) in &raw.columns {
                if existing.contains(alias) {
                    // N10: the hint would replace a different base field's
                    // values (and retarget its filters) under the same name.
                    let path = hint_path(parent, child);
                    if &path != alias && !(alias == "timestamp" && synthetic_timestamp) {
                        return Err(DataFusionError::Plan(format!(
                            "qw_raw: columns hint '{path}' would be exposed as '{alias}', but index \
                             '{qwindex}' already has a field '{alias}'; select the dotted column \
                             \"{path}\" instead of hinting it"
                        )));
                    }
                    continue; // base schema already exposes; skip dup add
                }
                fields.push(Field::new(alias, DataType::Utf8, true));
            }
            Arc::new(Schema::new(fields))
        };

        Ok(Arc::new(QwRawProvider::new(
            self.client.clone(),
            qwindex,
            raw.query,
            raw.max_hits,
            raw.start_ts,
            raw.end_ts,
            raw.compat,
            raw.cache,
            schema,
            raw.columns,
            raw.aggs,
            ts_field,
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_columns_empty_returns_empty() {
        assert!(parse_columns_arg("").unwrap().is_empty());
        assert!(parse_columns_arg("  ").unwrap().is_empty());
    }

    #[test]
    fn parse_columns_single_pair() {
        let r = parse_columns_arg("attributes.src_ip").unwrap();
        assert_eq!(
            r,
            vec![("attributes".into(), "src_ip".into(), "src_ip".into())]
        );
    }

    #[test]
    fn parse_columns_multiple_with_whitespace() {
        // OpenTelemetry-style dotted child key (e.g., host.uuid) — first
        // dot defines parent boundary, rest is the child.
        let r = parse_columns_arg(
            "span_attributes.h, attributes.message ,resource_attributes.host.uuid",
        )
        .unwrap();
        assert_eq!(r.len(), 3);
        assert_eq!(r[0], ("span_attributes".into(), "h".into(), "h".into()));
        assert_eq!(
            r[1],
            ("attributes".into(), "message".into(), "message".into())
        );
        // child has dots → child string preserved, alias = leaf basename
        assert_eq!(
            r[2],
            (
                "resource_attributes".into(),
                "host.uuid".into(),
                "uuid".into()
            )
        );
    }

    #[test]
    fn parse_columns_top_level_single_segment() {
        // TBD-11: dynamic-mode index — single-segment names map to top-level
        // fields (parent="") so the SQL can reference them directly.
        let r = parse_columns_arg("eventid,targetusername,ipaddress").unwrap();
        assert_eq!(r.len(), 3);
        assert_eq!(r[0], ("".into(), "eventid".into(), "eventid".into()));
        assert_eq!(
            r[1],
            ("".into(), "targetusername".into(), "targetusername".into())
        );
        assert_eq!(r[2], ("".into(), "ipaddress".into(), "ipaddress".into()));
    }

    #[test]
    fn parse_columns_mixed_top_level_and_nested() {
        let r = parse_columns_arg("eventid, attributes.host_name, systemtime").unwrap();
        assert_eq!(r.len(), 3);
        assert_eq!(r[0].0, ""); // top-level
        assert_eq!(r[0].2, "eventid");
        assert_eq!(r[1].0, "attributes"); // nested
        assert_eq!(r[2].0, ""); // top-level
    }

    #[test]
    fn parse_columns_malformed_errors() {
        // Still reject malformed entries (leading/trailing dot)
        assert!(parse_columns_arg(".child").is_err());
        assert!(parse_columns_arg("parent.").is_err());
    }

    // ── grok #28: one alias, two different paths -> error, not first-wins ──

    #[test]
    fn grok28_same_alias_for_two_paths_is_a_plan_error() {
        for hint in [
            "attributes.host,resource_attributes.host", // was: first wins
            "host,attributes.host",                     // was: nested silently preferred
            "attributes.host.name, resource_attributes.name",
        ] {
            let err = parse_columns_arg(hint).expect_err(hint).to_string();
            assert!(err.contains("alias"), "{hint}: {err}");
        }
    }

    #[test]
    fn grok28_repeating_the_same_path_is_still_deduplicated() {
        let r = parse_columns_arg("attributes.host, attributes.host").unwrap();
        assert_eq!(r, vec![("attributes".into(), "host".into(), "host".into())]);
        let r = parse_columns_arg("eventid,eventid").unwrap();
        assert_eq!(r, vec![("".into(), "eventid".into(), "eventid".into())]);
    }

    // ── N10: a hint alias may not shadow a different base field ──

    /// Index `nest`: base fields `ts`, `host` and json `attributes` (nested
    /// discovery samples `attributes.host`). Returns the `qw_raw` TVF.
    async fn nest_tvf(server: &mut mockito::ServerGuard) -> QwRawTvf {
        use crate::client::CacheBackendKind;
        server
            .mock("GET", "/api/v1/indexes/nest")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                serde_json::json!({"index_config": {"doc_mapping": {
                    "mode": "strict",
                    "timestamp_field": "ts",
                    "field_mappings": [
                        {"name": "ts", "type": "datetime", "fast": true},
                        {"name": "host", "type": "text", "fast": true},
                        {"name": "attributes", "type": "json", "fast": true}
                    ]
                }}})
                .to_string(),
            )
            .create_async()
            .await;
        server
            .mock("POST", "/api/v1/nest/search")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                serde_json::json!({"num_hits": 1, "hits": [
                    {"ts": "2026-09-30T10:00:00Z", "host": "TOP", "attributes": {"host": "NESTED", "other": "o"}}
                ]})
                .to_string(),
            )
            .create_async()
            .await;
        let client = Arc::new(
            QuickwitClient::new(
                server.url(),
                std::time::Duration::from_secs(5),
                std::time::Duration::from_secs(10),
                None,
                0,
                CacheBackendKind::Moka,
            )
            .unwrap(),
        );
        QwRawTvf::new(client, None, false, None, None)
    }

    fn raw_args(columns: &str) -> Vec<Expr> {
        let s = |v: &str| Expr::Literal(ScalarValue::Utf8(Some(v.to_string())), None);
        let i = |v: i64| Expr::Literal(ScalarValue::Int64(Some(v)), None);
        vec![
            s("nest"),
            s("*"),
            i(10),
            i(0),
            i(2_000_000_000),
            s("false"),
            s("true"),
            s(columns),
        ]
    }

    /// `attributes.host` (alias `host`) used to replace the real `host`
    /// column's values with the nested ones and retarget `WHERE host = ..`
    /// to `attributes.host`, silently.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn n10_hint_alias_equal_to_a_base_field_is_a_plan_error() {
        let mut server = mockito::Server::new_async().await;
        let tvf = nest_tvf(&mut server).await;
        let err = tvf
            .call(&raw_args("attributes.host"))
            .expect_err("alias shadows base `host`");
        let msg = err.to_string();
        assert!(
            msg.contains("host") && msg.contains("attributes.host"),
            "{msg}"
        );
    }

    /// Controls: the base field itself (TBD-11 top-level form), a
    /// non-colliding nested alias, and the synthetic `timestamp` column (a
    /// hint may take it over; `field_paths` already handles that case).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn n10_non_colliding_hints_still_plan() {
        let mut server = mockito::Server::new_async().await;
        let tvf = nest_tvf(&mut server).await;
        for hint in ["host", "attributes.other", "attributes.timestamp", ""] {
            tvf.call(&raw_args(hint))
                .unwrap_or_else(|e| panic!("`{hint}`: {e}"));
        }
    }

    // ── Q17: a REAL `timestamp` field is not the timestamp-field alias ──

    /// `qw_raw` twin of `index_provider::tests::q17_catalog_real_timestamp_field_is_not_redirected`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn q17_qw_raw_real_timestamp_field_is_not_redirected() {
        use crate::client::CacheBackendKind;
        use crate::index_provider::tests::{tsidx_hits, tsidx_mapping};
        let mut server = mockito::Server::new_async().await;
        server
            .mock("GET", "/api/v1/indexes/tsidx")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(tsidx_mapping())
            .create_async()
            .await;
        let bodies = Arc::new(std::sync::Mutex::new(Vec::<serde_json::Value>::new()));
        let log = bodies.clone();
        server
            .mock("POST", "/api/v1/tsidx/search")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body_from_request(move |req| {
                log.lock()
                    .unwrap()
                    .push(serde_json::from_slice(req.body().unwrap()).unwrap());
                tsidx_hits()
            })
            .create_async()
            .await;
        let client = Arc::new(
            QuickwitClient::new(
                server.url(),
                std::time::Duration::from_secs(5),
                std::time::Duration::from_secs(10),
                None,
                0,
                CacheBackendKind::Moka,
            )
            .unwrap(),
        );
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.register_udtf(
            "qw_raw",
            Arc::new(QwRawTvf::new(client, None, false, None, None)),
        );

        let from = "qw_raw('tsidx', '*', 10, 0, 2000000000)";
        ctx.sql(&format!(
            "SELECT host FROM {from} WHERE timestamp >= to_timestamp(1790766000)"
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
        let sent: Vec<String> = bodies
            .lock()
            .unwrap()
            .iter()
            .map(|b| b["query"].to_string())
            .collect();
        assert_eq!(sent, vec![r#""timestamp:[1790766000 TO *}""#.to_string()]);

        let batches = ctx
            .sql(&format!("SELECT host, timestamp FROM {from} ORDER BY host"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        datafusion::assert_batches_eq!(
            [
                "+------+----------------------+",
                "| host | timestamp            |",
                "+------+----------------------+",
                "| h0   | 2026-09-30T12:00:00Z |",
                "| h1   |                      |",
                "+------+----------------------+",
            ],
            &batches
        );
    }

    // ── grok #22: an aggs argument that is not JSON is a Plan error ──

    fn args_with_aggs(aggs: &str) -> Vec<Expr> {
        let s = |v: &str| Expr::Literal(ScalarValue::Utf8(Some(v.to_string())), None);
        let i = |v: i64| Expr::Literal(ScalarValue::Int64(Some(v)), None);
        vec![
            s("idx"),
            s("*"),
            i(10),
            i(0),
            i(100),
            s("false"),
            s("true"),
            s(""),
            s(aggs),
        ]
    }

    /// It used to be dropped silently in `scan` (`if let Ok(..)`), like a
    /// `qw_agg` aggs parse error is not (`agg.rs`, Plan error).
    #[test]
    fn grok22_unparseable_aggs_argument_is_a_plan_error() {
        for bad in [
            r#"{"h":{"terms":{"field":*"host"}}}"#, // the ingress rewrite's output today (N5)
            "{not json",
            "[terms(field=host)]", // the qw_agg DSL is not a qw_raw aggs value
        ] {
            let err = RawArgs::from_exprs(&args_with_aggs(bad), None).expect_err(bad);
            assert!(
                matches!(err, DataFusionError::Plan(_)) && err.to_string().contains("aggs"),
                "{bad}: {err}"
            );
        }
        let ok = RawArgs::from_exprs(&args_with_aggs(r#"{"h":{"terms":{"field":"host"}}}"#), None)
            .unwrap();
        assert_eq!(
            ok.aggs.as_deref(),
            Some(r#"{"h":{"terms":{"field":"host"}}}"#)
        );
        assert!(RawArgs::from_exprs(&args_with_aggs("  "), None)
            .unwrap()
            .aggs
            .is_none());
    }

    /// Nesting limit: aggs JSON 300 levels deep hits `serde_json`'s 128-level
    /// limit and is a Plan error (it used to be dropped silently, like any
    /// other unparseable aggs).
    #[test]
    fn nesting_deep_qw_raw_aggs_argument_is_a_plan_error() {
        let deep = format!("{}1{}", r#"{"a":"#.repeat(300), "}".repeat(300));
        let err = RawArgs::from_exprs(&args_with_aggs(&deep), None).expect_err("deep aggs");
        assert!(err.to_string().contains("recursion limit"), "{err}");
    }

    // ── N11: history routing on an i64-extreme window ──

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn n11_qw_raw_extreme_window_routes_without_overflow() {
        use crate::client::CacheBackendKind;
        let mut server = mockito::Server::new_async().await;
        let history = server
            .mock("GET", "/api/v1/indexes/big-history")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                serde_json::json!({"index_config": {"doc_mapping": {
                    "mode": "strict", "field_mappings": [{"name": "msg", "type": "text"}]
                }}})
                .to_string(),
            )
            .create_async()
            .await;
        let client = Arc::new(
            QuickwitClient::new(
                server.url(),
                std::time::Duration::from_secs(5),
                std::time::Duration::from_secs(10),
                None,
                0,
                CacheBackendKind::Moka,
            )
            .unwrap(),
        );
        let tvf = QwRawTvf::new(
            client,
            None,
            true,
            Some(serde_json::json!("big-history")),
            Some(3),
        );
        let s = |v: &str| Expr::Literal(ScalarValue::Utf8(Some(v.to_string())), None);
        let i = |v: i64| Expr::Literal(ScalarValue::Int64(Some(v)), None);
        tvf.call(&[s("big"), s("*"), i(10), i(i64::MIN), i(i64::MAX)])
            .expect("extreme window must not fail or panic");
        history.assert_async().await; // saturated window > cutoff -> routed
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_qw_raw_history_routing() {
        use crate::client::CacheBackendKind;
        use datafusion::common::ScalarValue;
        use datafusion::logical_expr::Expr;
        use mockito::Server;
        use std::time::Duration;

        let mut server = Server::new_async().await;

        let _active_mock = server
            .mock("GET", "/api/v1/indexes/active")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                serde_json::json!({
                    "index_config": {
                        "doc_mapping": {
                            "mode": "strict",
                            "field_mappings": [{"name": "msg", "type": "text"}]
                        }
                    }
                })
                .to_string(),
            )
            .create_async()
            .await;

        let history_mock = server
            .mock("GET", "/api/v1/indexes/history")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                serde_json::json!({
                    "index_config": {
                        "doc_mapping": {
                            "mode": "strict",
                            "field_mappings": [{"name": "msg", "type": "text"}]
                        }
                    }
                })
                .to_string(),
            )
            .create_async()
            .await;

        let client = Arc::new(
            QuickwitClient::new(
                server.url(),
                Duration::from_secs(5),
                Duration::from_secs(10),
                None,
                64,
                CacheBackendKind::Moka,
            )
            .unwrap(),
        );

        let tvf = QwRawTvf::new(
            client,
            Some("active".to_string()),
            true,                               // enable_history
            Some(serde_json::json!("history")), // history_index
            Some(3),                            // 3 hours cutoff
        );

        // Scenario A: range is 2 hours -> should query active index
        let args_active = vec![
            Expr::Literal(ScalarValue::Utf8(Some("active".to_string())), None),
            Expr::Literal(ScalarValue::Utf8(Some("*".to_string())), None),
            Expr::Literal(ScalarValue::Int64(Some(1000)), None),
            Expr::Literal(ScalarValue::Int64(Some(1000000000)), None),
            Expr::Literal(ScalarValue::Int64(Some(1000000000 + 2 * 3600)), None), // 2 hours
        ];
        let _provider = tvf.call(&args_active).unwrap();

        // Scenario B: range is 4 hours -> should route to history index
        let args_history = vec![
            Expr::Literal(ScalarValue::Utf8(Some("active".to_string())), None),
            Expr::Literal(ScalarValue::Utf8(Some("*".to_string())), None),
            Expr::Literal(ScalarValue::Int64(Some(1000)), None),
            Expr::Literal(ScalarValue::Int64(Some(1000000000)), None),
            Expr::Literal(ScalarValue::Int64(Some(1000000000 + 4 * 3600)), None), // 4 hours
        ];
        let _provider_hist = tvf.call(&args_history).unwrap();

        // Check that history_mock was hit because Scenario B routed to history index
        history_mock.assert_async().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_qw_raw_per_query_history_override() {
        use crate::client::CacheBackendKind;
        use datafusion::common::ScalarValue;
        use datafusion::logical_expr::Expr;
        use mockito::Server;
        use std::time::Duration;

        let mut server = Server::new_async().await;

        let custom_history_mock = server
            .mock("GET", "/api/v1/indexes/custom_history")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                serde_json::json!({
                    "index_config": {
                        "doc_mapping": {
                            "mode": "strict",
                            "field_mappings": [{"name": "msg", "type": "text"}]
                        }
                    }
                })
                .to_string(),
            )
            .create_async()
            .await;

        let client = Arc::new(
            QuickwitClient::new(
                server.url(),
                Duration::from_secs(5),
                Duration::from_secs(10),
                None,
                64,
                CacheBackendKind::Moka,
            )
            .unwrap(),
        );

        // Connector config has enable_history = false globally
        let tvf = QwRawTvf::new(client, Some("active".to_string()), false, None, None);

        // Per-query args override enable_history=true, history_index="custom_history", history_cutoff_hours=1
        let mut args = vec![
            Expr::Literal(ScalarValue::Utf8(Some("active".to_string())), None),
            Expr::Literal(ScalarValue::Utf8(Some("*".to_string())), None),
            Expr::Literal(ScalarValue::Int64(Some(1000)), None),
            Expr::Literal(ScalarValue::Int64(Some(1000000000)), None),
            Expr::Literal(ScalarValue::Int64(Some(1000000000 + 2 * 3600)), None),
            Expr::Literal(ScalarValue::Boolean(Some(false)), None),
            Expr::Literal(ScalarValue::Boolean(Some(true)), None),
            Expr::Literal(ScalarValue::Utf8(Some("".to_string())), None),
            Expr::Literal(ScalarValue::Utf8(Some("".to_string())), None),
        ];
        for _ in 0..5 {
            args.push(Expr::Literal(ScalarValue::Utf8(Some("".to_string())), None));
        }
        args.push(Expr::Literal(ScalarValue::Boolean(Some(true)), None));
        args.push(Expr::Literal(
            ScalarValue::Utf8(Some("custom_history".to_string())),
            None,
        ));
        args.push(Expr::Literal(ScalarValue::Int64(Some(1)), None));

        let _provider = tvf.call(&args).unwrap();

        custom_history_mock.assert_async().await;
    }
}
