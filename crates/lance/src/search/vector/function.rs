#[allow(unused_imports)]
use super::*;
#[derive(Debug)]
struct VectorFunction {
    defaults: (String, String),
    tables: HashMap<String, Arc<LanceTable>>,
    ann: bool,
}
impl TableFunctionImpl for VectorFunction {
    fn call_with_args(&self, args: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
        let session = &self.defaults;
        let args = args.exprs();
        let sql_bounded_ann = self.ann && args.len() == 5;
        let scored_relation =
            !self.ann && (args.len() == 3 || (args.len() == 4 && text(&args[3]).is_ok()));
        if !(if self.ann {
            matches!(args.len(), 5..=7)
        } else {
            matches!(args.len(), 3..=6)
        }) {
            return Err(invalid(
                "Use vector_search('table','column',query[,'metric']) for a SQL-composable exact relation; vector_search_ann('table','column',query,'metric',nprobes) requires SQL ORDER BY _distance ASC LIMIT; legacy vector_search(...,k[,'metric'[, 'filter']]) and vector_search_ann(...,k,'metric',nprobes[, 'filter']) retain bounded results",
            ));
        }
        let key = crate::catalog::search_path(&text(&args[0])?, session)?;
        let table = self
            .tables
            .get(&crate::quoted_path(&key))
            .ok_or_else(|| invalid("Vector table does not exist"))?;
        let k = if scored_relation || sql_bounded_ann {
            0
        } else {
            match &args[3] {
                Expr::Literal(ScalarValue::Int64(Some(k)), _) if (1..=10_000).contains(k) => {
                    *k as usize
                }
                Expr::Literal(ScalarValue::UInt64(Some(k)), _) if (1..=10_000).contains(k) => {
                    *k as usize
                }
                _ => {
                    return Err(invalid(
                        "Vector k must be an integer literal from 1 to 10000",
                    ))
                }
            }
        };
        let embedding = match &args[2] {
            Expr::ScalarFunction(f) if f.name() == "embed" => {
                if f.args.len() != 2 || text(&f.args[0])? != "default" {
                    return Err(invalid(
                        "Search embedding requires embed('default', 'query text')",
                    ));
                }
                let text = text(&f.args[1]).map_err(|_| invalid("Search embedding text must be a non-NULL string literal; document columns and subqueries are not supported"))?;
                rusty_lake_embedding::validate_text(&text)?;
                Some(QueryEmbedding {
                    profile: rusty_lake_embedding::bound_profile(&f.func)?,
                    text,
                })
            }
            _ => None,
        };
        let query = if embedding.is_some() {
            vec![]
        } else {
            query_vector(&args[2])?
        };
        let mut provider = VectorTable {
            snapshot: table.snapshot.clone(),
            scan_scope: table.scan_scope.clone(),
            column: text(&args[1])?,
            query,
            embedding,
            k,
            scored_relation,
            native_top_k: None,
            sql_bounded_ann,
            metric: args
                .get(if scored_relation || sql_bounded_ann {
                    3
                } else {
                    4
                })
                .map(text)
                .transpose()?
                .unwrap_or_else(|| "l2".into()),
            nprobes: None,
            prefilter: args
                .get(if self.ann { 6 } else { 5 })
                .map(|expr| {
                    let sql = text(expr)
                        .map_err(|_| invalid("Vector filter must be a non-NULL string literal"))?;
                    parse_filter(&sql, &table.snapshot.schema)
                })
                .transpose()?,
        };
        if self.ann {
            provider.nprobes = Some(match &args[if sql_bounded_ann { 4 } else { 5 }] {
                Expr::Literal(ScalarValue::Int64(Some(n)), _) if (1..=65_536).contains(n) => *n as usize,
                Expr::Literal(ScalarValue::UInt64(Some(n)), _) if (1..=65_536).contains(n) => *n as usize,
                _ => return Err(invalid("ANN nprobes must be an integer literal from 1 to 65536 (fifth argument for SQL-bounded ANN, sixth for legacy ANN)")),
            });
        }
        provider.validate()?;
        Ok(Arc::new(crate::LanceProvider::vector(provider)))
    }
}
pub fn register_vector(ctx: &SessionContext, tables: Vec<(String, Arc<LanceTable>)>) {
    ctx.add_optimizer_rule(Arc::new(crate::ExactVectorTopK));
    ctx.add_analyzer_rule(Arc::new(crate::vector_optimizer::SearchBoundaryAnalyzer));
    let defaults = crate::catalog::search_defaults(ctx);
    let tables: HashMap<_, _> = tables
        .into_iter()
        .map(|(name, table)| (crate::catalog::search_registration_key(&name), table))
        .collect();
    ctx.register_udtf(
        "vector_search_ann",
        Arc::new(VectorFunction {
            defaults: defaults.clone(),
            tables: tables.clone(),
            ann: true,
        }),
    );
    ctx.register_udtf(
        "vector_search",
        Arc::new(VectorFunction {
            tables,
            defaults,
            ann: false,
        }),
    );
}
