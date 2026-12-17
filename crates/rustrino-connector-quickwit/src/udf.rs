/// qw_terms(field, hints) — R07a per-key aggregation hint UDF.
///
/// Execution: passthrough (returns first argument unchanged).
/// Planning: R07a's `QwAggPushdownRule` intercepts this in GROUP BY expressions
/// and extracts `size`, `min` hints to inject into the Quickwit terms DSL.
///
/// Usage: `GROUP BY qw_terms("fast_field", 'size=5000,min=1')`
use std::any::Any;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::prelude::SessionContext;

pub const QW_TERMS_NAME: &str = "qw_terms";

/// See module-level doc.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct QwTermsUdf {
    signature: Signature,
}

impl Default for QwTermsUdf {
    fn default() -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for QwTermsUdf {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        QW_TERMS_NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DfResult<DataType> {
        arg_types.first().cloned().ok_or_else(|| {
            DataFusionError::Internal("qw_terms requires 2 arguments: (field, hints)".into())
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        // Passthrough — R07a intercepts this before execution ever occurs on the
        // QwIndexProvider path. This fallback runs only on non-Quickwit tables.
        Ok(args.args[0].clone())
    }
}

pub fn register_qw_terms_udf(ctx: &SessionContext) {
    ctx.register_udf(ScalarUDF::from(QwTermsUdf::default()));
}

/// Parse `'size=N,min=M'` hint string → `(size, min_doc_count, missing)`.
/// Unknown keys are silently ignored; invalid values fall back to `None`.
pub fn parse_qw_terms_hints(hints: &str) -> (Option<i64>, Option<i64>, Option<String>) {
    let mut size: Option<i64> = None;
    let mut min_doc_count: Option<i64> = None;
    let mut missing: Option<String> = None;
    for part in hints.split(',') {
        let mut it = part.trim().splitn(2, '=');
        let key = it.next().unwrap_or("").trim();
        let val = it.next().unwrap_or("").trim();
        match key {
            "size" => size = val.parse::<i64>().ok().filter(|n| *n > 0),
            "min" => min_doc_count = val.parse::<i64>().ok().filter(|n| *n >= 0),
            "missing" => missing = Some(val.to_string()),
            _ => {}
        }
    }
    (size, min_doc_count, missing)
}
