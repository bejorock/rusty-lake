#[allow(unused_imports)]
use super::*;
// Exclude UDFs, subqueries, aggregates and variables: prefilters cannot add
// inference, cross-table reads or side effects.
pub(crate) fn validate_filter(expr: &Expr, schema: &Schema) -> Result<()> {
    let schema = DFSchema::try_from(schema.clone())?;
    expr.apply(|node| {
        match node {
            Expr::Column(c) => { schema.field_from_column(c)?; }
            Expr::Literal(..) | Expr::BinaryExpr(..) | Expr::Not(..)
            | Expr::IsNull(..) | Expr::IsNotNull(..) | Expr::IsTrue(..)
            | Expr::IsFalse(..) | Expr::IsUnknown(..) | Expr::IsNotTrue(..)
            | Expr::IsNotFalse(..) | Expr::IsNotUnknown(..) | Expr::Negative(..)
            | Expr::Between(..) | Expr::InList(..) | Expr::Like(..)
            | Expr::Cast(..) | Expr::TryCast(..) => {}
            _ => return Err(invalid("Vector filter supports only row-local comparisons, boolean expressions, IN, BETWEEN, LIKE and casts; functions and subqueries are not supported")),
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    if expr.get_type(&schema)? != DataType::Boolean {
        return Err(invalid("Vector filter must be a boolean expression"));
    }
    Ok(())
}
pub(super) fn parse_filter(sql: &str, schema: &Schema) -> Result<Vec<u8>> {
    use datafusion_proto::bytes::Serializeable;
    if sql.trim().is_empty() || sql.len() > 16_384 {
        return Err(invalid(
            "Vector filter must be nonempty and at most 16384 bytes",
        ));
    }
    let expr = SessionContext::new().parse_sql_expr(sql, &DFSchema::try_from(schema.clone())?)?;
    validate_filter(&expr, schema)?;
    let bytes = expr.to_bytes()?.to_vec();
    if bytes.len() > 65_536 {
        return Err(invalid("Vector filter is too large"));
    }
    Ok(bytes)
}
pub(crate) fn text(expr: &Expr) -> Result<String> {
    match expr {
        Expr::Literal(ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)), _) => {
            Ok(s.clone())
        }
        _ => Err(invalid(
            "Vector table, column and metric must be string literals",
        )),
    }
}
fn numeric(value: &ScalarValue) -> Result<f32> {
    let n = match value {
        ScalarValue::Float32(Some(n)) => *n as f64,
        ScalarValue::Float64(Some(n)) => *n,
        ScalarValue::Int64(Some(n)) => *n as f64,
        ScalarValue::UInt64(Some(n)) => *n as f64,
        ScalarValue::Int32(Some(n)) => *n as f64,
        ScalarValue::Decimal128(Some(n), _, scale) => *n as f64 * 10f64.powi(-(*scale as i32)),
        _ => {
            return Err(invalid(
                "Query vector must be a constant numeric array without NULLs",
            ))
        }
    };
    let n = n as f32;
    if !n.is_finite() {
        return Err(invalid(
            "Query vector values must be finite Float32 numbers",
        ));
    }
    Ok(n)
}
pub(crate) fn query_vector(expr: &Expr) -> Result<Vec<f32>> {
    match expr {
        Expr::ScalarFunction(f) if f.name() == "make_array" => f
            .args
            .iter()
            .map(|e| match e {
                Expr::Literal(v, _) => numeric(v),
                _ => Err(invalid("Query vector must be a constant numeric array")),
            })
            .collect(),
        Expr::Literal(value, _) => {
            let array = match value {
                ScalarValue::List(a) if a.len() == 1 && !a.is_null(0) => a.value(0),
                ScalarValue::FixedSizeList(a) if a.len() == 1 && !a.is_null(0) => a.value(0),
                _ => return Err(invalid("Query vector must be a constant numeric array")),
            };
            (0..array.len())
                .map(|i| numeric(&ScalarValue::try_from_array(&array, i)?))
                .collect()
        }
        _ => Err(invalid(
            "Query vector must be a constant numeric array or embed('default', 'query text')",
        )),
    }
}
