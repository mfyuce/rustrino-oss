use datafusion::{
    common::tree_node::{TreeNode, TreeNodeRecursion},
    error::Result,
    logical_expr::Expr,
};

pub(super) fn expr_contains_subquery(expr: &Expr) -> Result<bool> {
    let mut contains_subquery = false;
    expr.apply(|expr| match expr {
        Expr::ScalarSubquery(_) | Expr::InSubquery(_) | Expr::Exists(_) => {
            contains_subquery = true;
            Ok(TreeNodeRecursion::Stop)
        }
        _ => Ok(TreeNodeRecursion::Continue),
    })?;
    Ok(contains_subquery)
}

// Rustrino patch: detect regex-related scalar functions in a filter expression
// so we can avoid pushing them down to the SQL backend. The DataFusion Unparser
// happily emits SQL like `regexp_match(col, '"x":"([^"]+)"')`, but tokio-postgres
// then re-parses the resulting text, and the `[^"]` character class is
// misinterpreted by the PG SQL parser, producing SQLSTATE 42601
// `syntax error at or near "["`. By treating any predicate that touches a
// regex function as Unsupported, DataFusion keeps the filter in its own plan
// and the regex extraction runs in-process — which is what works.
pub(super) fn expr_contains_regex_function(expr: &Expr) -> Result<bool> {
    let mut contains_regex = false;
    expr.apply(|expr| match expr {
        Expr::ScalarFunction(func) => {
            let name = func.func.name().to_lowercase();
            // Match regexp_match, regexp_replace, regexp_like, regex_match, etc.
            if name.contains("regex") {
                contains_regex = true;
                Ok(TreeNodeRecursion::Stop)
            } else {
                Ok(TreeNodeRecursion::Continue)
            }
        }
        _ => Ok(TreeNodeRecursion::Continue),
    })?;
    Ok(contains_regex)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::common::ScalarValue;
    use datafusion::logical_expr::{
        col, expr::InList, BinaryExpr, Expr, LogicalPlanBuilder, Operator,
    };
    use datafusion::prelude::scalar_subquery;

    #[test]
    fn test_literal_no_subquery() {
        let expr = Expr::Literal(ScalarValue::Int32(Some(1)), None);
        assert!(!expr_contains_subquery(&expr).expect("literal should not contain subquery"));
    }

    #[test]
    fn test_scalar_subquery() {
        let plan = LogicalPlanBuilder::empty(false).build().unwrap();
        let subquery = scalar_subquery(plan.into());
        assert!(expr_contains_subquery(&subquery).expect("subquery should contain subquery"));
    }

    #[test]
    fn test_binary_expr_with_subquery() {
        let plan = LogicalPlanBuilder::empty(false).build().unwrap();
        let left = scalar_subquery(plan.into());
        let right = Expr::Literal(ScalarValue::Int32(Some(2)), None);
        let expr = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(left),
            op: Operator::Eq,
            right: Box::new(right),
        });
        assert!(expr_contains_subquery(&expr).expect("binary expr should contain subquery"));
    }

    #[test]
    fn test_inlist_with_subquery() {
        let plan = LogicalPlanBuilder::empty(false).build().unwrap();
        let list = vec![
            Expr::Literal(ScalarValue::Int32(Some(1)), None),
            scalar_subquery(plan.into()),
        ];
        let expr = Expr::InList(InList {
            expr: Box::new(col("a")),
            list,
            negated: false,
        });
        assert!(expr_contains_subquery(&expr).expect("inlist should contain subquery"));
    }
}
