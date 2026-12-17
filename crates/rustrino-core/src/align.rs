//! Runtime `RecordBatch` ↔ declared `Schema` align — generic helper.
//!
//! Shared between connector'ların lazy `TableProvider`'ları için: provider
//! schema'yı eager olarak (spec / doc-mapping / vs.) declare eder; runtime
//! fetch + flatten ile gelen batch'in kolonları farklılık gösterebilir:
//!
//! - **Eksik kolon**: declared'da var, runtime'da yok → declared tipte
//!   tüm-null kolon eklenir.
//! - **Fazla kolon**: runtime'da var, declared'da yok → drop edilir.
//! - **Tip farklı**: declared `Int64`, runtime `Utf8` → arrow `cast`.
//!   - `strict=false` (varsayılan): safe cast — parse fail değer null'a
//!     düşer (permissive).
//!   - `strict=true`: unsafe cast — parse fail External error olarak
//!     yukarı taşınır (API drift'i sessizce gizlemek yerine fail-fast).
//!
//! Sonuç batch'in schema'sı tam declared schema (aynı sıralamada).

use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result};
use datafusion::arrow::array::{new_null_array, ArrayRef};
use datafusion::arrow::compute::{cast_with_options, CastOptions};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;

/// grok #25: non-null values that a `strict=false` (safe) cast turned into
/// NULL, summed over every align call in the process (all connectors).
static CAST_NULLED_VALUES: AtomicU64 = AtomicU64::new(0);

/// Total non-null values nulled by safe casts so far (monotonic, for `/metrics`).
pub fn cast_nulled_values_total() -> u64 {
    CAST_NULLED_VALUES.load(Ordering::Relaxed)
}

pub fn align_batch_to_schema(
    batch: &RecordBatch,
    declared: SchemaRef,
    strict: bool,
) -> Result<RecordBatch> {
    let runtime = batch.schema();
    let row_count = batch.num_rows();
    let opts = CastOptions {
        safe: !strict,
        ..Default::default()
    };
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(declared.fields().len());
    for field in declared.fields() {
        match runtime.index_of(field.name()) {
            Ok(i) => {
                let arr = batch.column(i).clone();
                let aligned = if arr.data_type() == field.data_type() {
                    arr
                } else {
                    let cast =
                        cast_with_options(&arr, field.data_type(), &opts).with_context(|| {
                            format!(
                                "schema align: kolon `{}` cast {:?} → {:?} fail (strict={strict})",
                                field.name(),
                                arr.data_type(),
                                field.data_type()
                            )
                        })?;
                    if !strict {
                        // grok #25: a safe cast never turns NULL into a value,
                        // so every extra NULL is a value it could not convert.
                        // Counted per value, logged once per batch/column.
                        let nulled = cast
                            .logical_null_count()
                            .saturating_sub(arr.logical_null_count());
                        if nulled > 0 {
                            CAST_NULLED_VALUES.fetch_add(
                                u64::try_from(nulled).unwrap_or(u64::MAX),
                                Ordering::Relaxed,
                            );
                            tracing::warn!(
                                column = field.name().as_str(),
                                from = %arr.data_type(),
                                to = %field.data_type(),
                                nulled,
                                rows = row_count,
                                "schema align: safe cast turned non-null values into NULL"
                            );
                        }
                    }
                    cast
                };
                columns.push(aligned);
            }
            Err(_) => {
                // Eksik kolon → null array (declared tipinde).
                columns.push(new_null_array(field.data_type(), row_count));
            }
        }
    }
    RecordBatch::try_new(declared, columns).context("schema align: RecordBatch::try_new")
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Array, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use std::sync::Arc;

    fn batch_from(fields: Vec<(&str, DataType, ArrayRef)>) -> RecordBatch {
        let schema = Arc::new(Schema::new(
            fields
                .iter()
                .map(|(n, t, _)| Field::new(*n, t.clone(), true))
                .collect::<Vec<_>>(),
        ));
        let cols: Vec<ArrayRef> = fields.into_iter().map(|(_, _, a)| a).collect();
        RecordBatch::try_new(schema, cols).unwrap()
    }

    #[test]
    fn missing_column_filled_with_nulls() {
        let runtime = batch_from(vec![(
            "id",
            DataType::Int64,
            Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
        )]);
        let declared = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
        ]));
        let aligned = align_batch_to_schema(&runtime, declared.clone(), false).unwrap();
        assert_eq!(aligned.schema(), declared);
        assert_eq!(aligned.num_rows(), 3);
        let name = aligned
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(name.null_count(), 3);
    }

    #[test]
    fn extra_column_dropped() {
        let runtime = batch_from(vec![
            (
                "id",
                DataType::Int64,
                Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
            ),
            (
                "extra",
                DataType::Utf8,
                Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef,
            ),
        ]);
        let declared = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let aligned = align_batch_to_schema(&runtime, declared.clone(), false).unwrap();
        assert_eq!(aligned.schema(), declared);
        assert_eq!(aligned.num_columns(), 1);
        assert_eq!(aligned.num_rows(), 2);
    }

    #[test]
    fn type_mismatch_is_cast() {
        let runtime = batch_from(vec![(
            "id",
            DataType::Utf8,
            Arc::new(StringArray::from(vec!["1", "2", "3"])) as ArrayRef,
        )]);
        let declared = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let aligned = align_batch_to_schema(&runtime, declared, false).unwrap();
        let id = aligned
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(id.value(0), 1);
        assert_eq!(id.value(2), 3);
    }

    #[test]
    fn unparseable_value_becomes_null_via_safe_cast() {
        // `strict=false` → safe cast; parse fail değer null'a düşer.
        let runtime = batch_from(vec![(
            "id",
            DataType::Utf8,
            Arc::new(StringArray::from(vec![Some("1"), Some("not-an-int")])) as ArrayRef,
        )]);
        let declared = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let aligned = align_batch_to_schema(&runtime, declared, false).unwrap();
        let id = aligned
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(id.value(0), 1);
        assert!(id.is_null(1));
    }

    #[test]
    fn strict_cast_errors_on_unparseable_value() {
        // `strict=true` → unsafe cast; parse fail External error.
        let runtime = batch_from(vec![(
            "id",
            DataType::Utf8,
            Arc::new(StringArray::from(vec![Some("1"), Some("not-an-int")])) as ArrayRef,
        )]);
        let declared = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let res = align_batch_to_schema(&runtime, declared, true);
        assert!(res.is_err(), "strict cast unparseable → error");
        let msg = format!("{:#}", res.unwrap_err());
        assert!(msg.contains("strict=true"), "msg={msg}");
    }

    #[test]
    fn declared_field_order_preserved() {
        let runtime = batch_from(vec![
            (
                "name",
                DataType::Utf8,
                Arc::new(StringArray::from(vec!["a"])) as ArrayRef,
            ),
            (
                "id",
                DataType::Int64,
                Arc::new(Int64Array::from(vec![1])) as ArrayRef,
            ),
        ]);
        let declared = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
        ]));
        let aligned = align_batch_to_schema(&runtime, declared.clone(), false).unwrap();
        assert_eq!(aligned.schema(), declared);
        let id = aligned
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(id.value(0), 1);
    }

    // ── grok #25: safe-cast nulling is counted and logged ──

    thread_local! {
        static CAPTURED: std::cell::RefCell<Option<Vec<String>>> =
            const { std::cell::RefCell::new(None) };
    }

    /// One process-wide subscriber that records the WARN events of the
    /// thread inside `with_warns` (a per-thread `with_default` subscriber can
    /// miss a callsite another test thread registers first).
    struct WarnLog;

    impl tracing::Subscriber for WarnLog {
        fn enabled(&self, m: &tracing::Metadata<'_>) -> bool {
            *m.level() <= tracing::Level::WARN
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, e: &tracing::Event<'_>) {
            struct Render(String);
            impl tracing::field::Visit for Render {
                fn record_debug(&mut self, f: &tracing::field::Field, v: &dyn std::fmt::Debug) {
                    use std::fmt::Write;
                    let _ = write!(self.0, "{}={:?} ", f.name(), v);
                }
            }
            if *e.metadata().level() == tracing::Level::WARN {
                CAPTURED.with(|c| {
                    if let Some(events) = c.borrow_mut().as_mut() {
                        let mut r = Render(String::new());
                        e.record(&mut r);
                        events.push(r.0);
                    }
                });
            }
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    fn with_warns<T>(f: impl FnOnce() -> T) -> (T, Vec<String>) {
        static INSTALL: std::sync::Once = std::sync::Once::new();
        INSTALL.call_once(|| {
            tracing::subscriber::set_global_default(WarnLog).expect("single global subscriber");
        });
        tracing::callsite::rebuild_interest_cache();
        CAPTURED.with(|c| *c.borrow_mut() = Some(Vec::new()));
        let out = f();
        let warns = CAPTURED.with(|c| c.borrow_mut().take()).unwrap_or_default();
        (out, warns)
    }

    /// Two columns lose values to the safe cast (`x`, `y` are not Int64;
    /// `maybe` is not Boolean). The pre-existing NULL is not counted. Exactly
    /// one WARN per affected column (not per value), and the counter moves by
    /// the number of nulled values. Results are unchanged (still NULL).
    #[test]
    fn grok25_safe_cast_nulls_are_counted_and_warned_once_per_column() {
        use datafusion::arrow::array::BooleanArray;
        let runtime = batch_from(vec![
            (
                "id",
                DataType::Utf8,
                Arc::new(StringArray::from(vec![
                    Some("1"),
                    Some("x"),
                    Some("y"),
                    None,
                ])) as ArrayRef,
            ),
            (
                "ok",
                DataType::Utf8,
                Arc::new(StringArray::from(vec![
                    Some("true"),
                    Some("maybe"),
                    None,
                    Some("false"),
                ])) as ArrayRef,
            ),
            (
                "clean",
                DataType::Utf8,
                Arc::new(StringArray::from(vec![
                    Some("1"),
                    Some("2"),
                    Some("3"),
                    None,
                ])) as ArrayRef,
            ),
        ]);
        let declared = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("ok", DataType::Boolean, true),
            Field::new("clean", DataType::Int64, true),
        ]));
        let before = cast_nulled_values_total();
        let (aligned, warns) =
            with_warns(|| align_batch_to_schema(&runtime, declared, false).unwrap());

        let id = aligned
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(id.value(0), 1);
        assert!(id.is_null(1) && id.is_null(2) && id.is_null(3));
        let ok = aligned
            .column(1)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert!(ok.value(0) && ok.is_null(1) && ok.is_null(2) && !ok.value(3));

        assert_eq!(warns.len(), 2, "{warns:?}");
        assert!(
            warns[0].contains("column=\"id\"") && warns[0].contains("nulled=2"),
            "{}",
            warns[0]
        );
        assert!(
            warns[1].contains("column=\"ok\"") && warns[1].contains("nulled=1"),
            "{}",
            warns[1]
        );
        let after = cast_nulled_values_total();
        assert!(
            after >= before + 3,
            "counter: before={before} after={after}"
        );
    }

    /// Lossless casts and `strict=true` (which errors instead) never warn.
    #[test]
    fn grok25_no_warn_for_lossless_cast_or_strict_mode() {
        let runtime = batch_from(vec![(
            "id",
            DataType::Utf8,
            Arc::new(StringArray::from(vec![Some("1"), None, Some("3")])) as ArrayRef,
        )]);
        let declared = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let (res, warns) = with_warns(|| align_batch_to_schema(&runtime, declared.clone(), false));
        assert_eq!(res.unwrap().column(0).null_count(), 1);
        assert!(warns.is_empty(), "{warns:?}");

        let bad = batch_from(vec![(
            "id",
            DataType::Utf8,
            Arc::new(StringArray::from(vec![Some("x")])) as ArrayRef,
        )]);
        let (res, warns) = with_warns(|| align_batch_to_schema(&bad, declared, true));
        assert!(res.is_err());
        assert!(warns.is_empty(), "{warns:?}");
    }
}
