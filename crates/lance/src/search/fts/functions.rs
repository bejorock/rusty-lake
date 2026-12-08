#[allow(unused_imports)]
use super::*;
#[derive(Clone, Copy, Debug)]
pub(super) enum QueryMode {
    Search,
    List,
    ListScopedInverted,
    ListVector,
    ListScopedVector,
}

#[derive(Clone, Debug)]
pub(super) struct FtsFunction {
    defaults: (String, String),
    tables: HashMap<String, Arc<LanceTable>>,
    mode: QueryMode,
}
impl TableFunctionImpl for FtsFunction {
    fn call_with_args(&self, args: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
        let exprs = args.exprs();
        let search = matches!(self.mode, QueryMode::Search);
        if !(if search {
            matches!(exprs.len(), 3 | 4)
        } else {
            exprs.len() == 1
        }) {
            return Err(invalid(
                "Use fts_search('table','column','query'[, fuzziness]) or fts_indexes('table')",
            ));
        }
        let fuzziness = match exprs.get(3) {
            None => 0,
            Some(Expr::Literal(ScalarValue::Int64(Some(n)), _)) if (0..=2).contains(n) => *n as u32,
            Some(Expr::Literal(ScalarValue::UInt64(Some(n)), _)) if *n <= 2 => *n as u32,
            _ => {
                return Err(invalid(
                    "FTS fuzziness must be an integer literal from 0 to 2",
                ))
            }
        };
        let values = exprs
            .iter()
            .take(if search { 3 } else { 1 })
            .map(|e| match e {
                Expr::Literal(ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)), _) => {
                    Ok(s.clone())
                }
                _ => Err(invalid("FTS arguments must be string literals")),
            })
            .collect::<Result<Vec<_>>>()?;
        let key = crate::catalog::search_path(&values[0], &self.defaults)?;
        let source = self
            .tables
            .get(&crate::quoted_path(&key))
            .ok_or_else(|| invalid("FTS table does not exist"))?;
        let operation = match self.mode {
            QueryMode::Search => Operation::Search {
                column: values[1].clone(),
                query: values[2].clone(),
                fuzziness,
            },
            QueryMode::List => Operation::List,
            QueryMode::ListScopedInverted => Operation::ListScopedInverted,
            QueryMode::ListVector => Operation::ListVector,
            QueryMode::ListScopedVector => Operation::ListScopedVector,
        };
        let table = FtsTable::new(source.snapshot.clone(), operation)?
            .with_scan_scope(source.scan_scope.clone())?;
        if table.is_search() {
            Ok(Arc::new(crate::LanceProvider::fts(table)?))
        } else {
            Ok(Arc::new(table))
        }
    }
}
pub(super) fn function(
    ctx: &SessionContext,
    tables: Vec<(String, Arc<LanceTable>)>,
    mode: QueryMode,
) -> FtsFunction {
    FtsFunction {
        defaults: crate::catalog::search_defaults(ctx),
        tables: tables
            .into_iter()
            .map(|(name, table)| (crate::catalog::search_registration_key(&name), table))
            .collect(),
        mode,
    }
}

/// Register only `fts_search` over already admitted table snapshots.
pub fn register_fts_search(ctx: &SessionContext, tables: Vec<(String, Arc<LanceTable>)>) {
    ctx.register_udtf(
        "fts_search",
        Arc::new(function(ctx, tables, QueryMode::Search)),
    );
}

/// Register `fts_indexes` for inverted indexes over already admitted scoped tables.
/// Execution requires a read resolver for the table's bound storage scope.
pub fn register_scoped_fts_indexes(ctx: &SessionContext, tables: Vec<(String, Arc<LanceTable>)>) {
    ctx.register_udtf(
        "fts_indexes",
        Arc::new(function(ctx, tables, QueryMode::ListScopedInverted)),
    );
}

/// Register query-only functions over this session's pinned catalog snapshots.
pub fn register_fts(ctx: &SessionContext, tables: Vec<(String, Arc<LanceTable>)>) {
    let search = function(ctx, tables, QueryMode::Search);
    ctx.register_udtf(
        "fts_indexes",
        Arc::new(FtsFunction {
            mode: QueryMode::List,
            ..search.clone()
        }),
    );
    ctx.register_udtf(
        "vector_indexes",
        Arc::new(FtsFunction {
            mode: QueryMode::ListVector,
            ..search.clone()
        }),
    );
    ctx.register_udtf("fts_search", Arc::new(search));
}
