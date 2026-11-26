#[allow(unused_imports)]
use super::*;
#[derive(Debug)]
struct FtsFunction {
    defaults: (String, String),
    tables: HashMap<String, Snapshot>,
    list: bool,
}
impl TableFunctionImpl for FtsFunction {
    fn call_with_args(&self, args: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
        let exprs = args.exprs();
        if !(if self.list {
            exprs.len() == 1
        } else {
            matches!(exprs.len(), 3 | 4)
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
            .take(if self.list { 1 } else { 3 })
            .map(|e| match e {
                Expr::Literal(ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)), _) => {
                    Ok(s.clone())
                }
                _ => Err(invalid("FTS arguments must be string literals")),
            })
            .collect::<Result<Vec<_>>>()?;
        let key = crate::catalog::search_path(&values[0], &self.defaults)?;
        let snapshot = self
            .tables
            .get(&crate::quoted_path(&key))
            .ok_or_else(|| invalid("FTS table does not exist"))?
            .clone();
        let operation = if self.list {
            Operation::List
        } else {
            Operation::Search {
                column: values[1].clone(),
                query: values[2].clone(),
                fuzziness,
            }
        };
        let table = FtsTable::new(snapshot, operation)?;
        if table.is_search() {
            Ok(Arc::new(crate::LanceProvider::fts(table)?))
        } else {
            Ok(Arc::new(table))
        }
    }
}
#[derive(Debug)]
struct VectorIndexes {
    defaults: (String, String),
    tables: HashMap<String, Snapshot>,
}
impl TableFunctionImpl for VectorIndexes {
    fn call_with_args(&self, args: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
        let base = FtsFunction {
            defaults: self.defaults.clone(),
            tables: self.tables.clone(),
            list: true,
        }
        .call_with_args(args)?;
        let table = base
            .downcast_ref::<FtsTable>()
            .ok_or_else(|| invalid("Invalid vector index provider"))?;
        Ok(Arc::new(FtsTable::new(
            table.snapshot.clone(),
            Operation::ListVector,
        )?))
    }
}
/// Register query-only functions over this session's pinned catalog snapshots.
pub fn register_fts(ctx: &SessionContext, tables: Vec<(String, Arc<LanceTable>)>) {
    let defaults = crate::catalog::search_defaults(ctx);
    let tables: HashMap<_, _> = tables
        .into_iter()
        .map(|(name, table)| {
            (
                crate::catalog::search_registration_key(&name),
                table.snapshot.clone(),
            )
        })
        .collect();
    ctx.register_udtf(
        "fts_search",
        Arc::new(FtsFunction {
            defaults: defaults.clone(),
            tables: tables.clone(),
            list: false,
        }),
    );
    ctx.register_udtf(
        "fts_indexes",
        Arc::new(FtsFunction {
            defaults: defaults.clone(),
            tables: tables.clone(),
            list: true,
        }),
    );
    ctx.register_udtf(
        "vector_indexes",
        Arc::new(VectorIndexes { tables, defaults }),
    );
}
