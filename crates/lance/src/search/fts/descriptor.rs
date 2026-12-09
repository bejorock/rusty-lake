#[allow(unused_imports)]
use super::*;
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) enum Operation {
    Search {
        column: String,
        query: String,
        #[serde(default)]
        fuzziness: u32,
    },
    List,
    ListScopedInverted,
    ListVector,
    ListScopedVector,
    MaintenanceScoped(super::TableMaintenance),
    Compact {
        target_rows: u64,
    },
    SortedRewrite {
        column: String,
        target_rows: u64,
    },
    CreateVector {
        column: String,
        name: String,
        partitions: usize,
        metric: String,
    },
    Create {
        column: String,
        name: String,
    },
    CreateScoped {
        column: String,
        name: String,
    },
    OptimizeScoped {
        name: String,
    },
    DropScoped {
        name: String,
    },
    DropVector {
        name: String,
    },
    OptimizeVector {
        name: String,
    },
    Drop {
        name: String,
    },
    Optimize {
        name: String,
    },
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FtsTable {
    pub(crate) snapshot: Snapshot,
    pub(crate) operation: Operation,
    #[serde(default)]
    pub(crate) creation_transaction: Option<String>,
    // Scoped wire variants carry this separately; keep stock payloads unchanged.
    #[serde(skip)]
    pub(crate) scan_scope: Option<String>,
}
impl FtsTable {
    pub(super) fn new(snapshot: Snapshot, operation: Operation) -> Result<Self> {
        snapshot.validate()?;
        let intrinsic = match &operation {
            Operation::MaintenanceScoped(action) => Some(action.descriptor()),
            _ => None,
        };
        let check = intrinsic.as_ref().unwrap_or(&operation);
        match check {
            Operation::MaintenanceScoped(_) => {
                unreachable!("validated through the intrinsic action")
            }
            Operation::Search {
                column,
                query,
                fuzziness,
            } => {
                if *fuzziness > 2 {
                    return Err(invalid(
                        "FTS fuzziness must be an integer literal from 0 to 2",
                    ));
                }
                if query.trim().is_empty() {
                    return Err(invalid("FTS query must not be empty"));
                }
                Self::text_column(&snapshot, column)?;
                if snapshot
                    .schema
                    .fields()
                    .iter()
                    .any(|f| f.name() == "_score")
                {
                    return Err(invalid("FTS requires a table without an _score column"));
                }
            }
            Operation::CreateVector {
                column,
                name,
                partitions,
                metric,
            } => {
                Self::index_name(name)?;
                let field = snapshot.schema.field_with_name(column)?;
                if !matches!(field.data_type(), DataType::FixedSizeList(item, d) if item.data_type() == &DataType::Float32 && *d > 0)
                {
                    return Err(invalid(
                        "Vector index requires a FixedSizeList<Float32, D> column",
                    ));
                }
                if !(1..=65_536).contains(partitions)
                    || !matches!(metric.as_str(), "l2" | "cosine" | "dot")
                {
                    return Err(invalid("IVF_FLAT requires num_partitions from 1 to 65536 and metric l2, cosine or dot"));
                }
            }
            Operation::Create { column, name } | Operation::CreateScoped { column, name } => {
                Self::text_column(&snapshot, column)?;
                Self::index_name(name)?;
            }
            Operation::Drop { name }
            | Operation::Optimize { name }
            | Operation::OptimizeScoped { name }
            | Operation::DropScoped { name }
            | Operation::DropVector { name }
            | Operation::OptimizeVector { name } => Self::index_name(name)?,
            Operation::SortedRewrite { column, .. } => {
                if !matches!(
                    snapshot.schema.field_with_name(column)?.data_type(),
                    DataType::Int64
                        | DataType::Int32
                        | DataType::Float32
                        | DataType::Float64
                        | DataType::Utf8
                        | DataType::Boolean
                ) {
                    return Err(invalid("Sorted rewrite requires an Int32/Int64, Float32/Float64, Utf8 or Boolean column"));
                }
                if let Operation::SortedRewrite { target_rows, .. } = check {
                    if !(1..=100_000_000).contains(target_rows) {
                        return Err(invalid("Rewrite target rows must be from 1 to 100000000"));
                    }
                }
            }
            Operation::Compact { target_rows } => {
                if !(1..=100_000_000).contains(target_rows) {
                    return Err(invalid(
                        "Compaction target rows must be from 1 to 100000000",
                    ));
                }
            }
            Operation::List
            | Operation::ListScopedInverted
            | Operation::ListVector
            | Operation::ListScopedVector => {}
        }
        let mut snapshot = snapshot;
        if !snapshot.fixed_mutation_id {
            snapshot.mutation_id = uuid::Uuid::new_v4().to_string();
        }
        Ok(Self {
            snapshot,
            operation,
            creation_transaction: None,
            scan_scope: None,
        })
    }

    pub(crate) fn with_scan_scope(mut self, scope: Option<String>) -> Result<Self> {
        self.validate_read_scope(scope.as_deref())?;
        self.scan_scope = scope;
        Ok(self)
    }

    fn validate_read_scope(&self, scope: Option<&str>) -> Result<()> {
        self.snapshot.validate_scope(scope)?;
        match scope {
            Some(_) if self.supports_read_scope() => Ok(()),
            None if self.scoped_index_kind().is_none()
                && !matches!(
                    self.operation,
                    Operation::ListScopedInverted | Operation::ListScopedVector
                ) =>
            {
                Ok(())
            }
            _ => Err(invalid("FTS operation and storage binding do not match")),
        }
    }

    pub(crate) fn with_index_scope(mut self, scope: String) -> Result<Self> {
        self.index_intent()?;
        self.snapshot.validate_scope(Some(&scope))?;
        self.scan_scope = Some(scope);
        Ok(self)
    }

    pub(crate) fn scoped_index_kind(&self) -> Option<crate::WriteKind> {
        match self.operation {
            Operation::CreateScoped { .. } => Some(crate::WriteKind::ScopedFtsIndex),
            Operation::OptimizeScoped { .. } => Some(crate::WriteKind::ScopedFtsOptimize),
            Operation::DropScoped { .. } => Some(crate::WriteKind::ScopedFtsDrop),
            Operation::MaintenanceScoped(_) => Some(crate::WriteKind::ScopedMaintenance),
            _ => None,
        }
    }

    pub(super) fn index_intent(&self) -> Result<crate::WriteIntent> {
        let kind = self
            .scoped_index_kind()
            .ok_or_else(|| invalid("Expected scoped FTS index operation"))?;
        let valid_id = |id: &str| uuid::Uuid::parse_str(id).is_ok();
        let creation_transaction = self
            .creation_transaction
            .as_ref()
            .filter(|id| valid_id(id))
            .ok_or_else(|| invalid("Scoped FTS index requires a dataset identity"))?;
        if !self.snapshot.fixed_mutation_id
            || !valid_id(&self.snapshot.mutation_id)
            || self.snapshot.append_creation.is_some()
            || self.snapshot.version == 0
            || self.snapshot.version == u64::MAX
        {
            return Err(invalid("Invalid scoped FTS index target"));
        }
        Ok(crate::WriteIntent {
            kind,
            uri: self.snapshot.uri.clone(),
            read_version: self.snapshot.version,
            mutation_id: self.snapshot.mutation_id.clone(),
            creation_transaction: creation_transaction.clone(),
        })
    }

    pub(crate) fn create_scoped(
        table: LanceTable,
        column: String,
        name: String,
        creation: String,
    ) -> Result<Self> {
        Self::scoped_index(table, Operation::CreateScoped { column, name }, creation)
    }

    pub(crate) fn optimize_scoped(
        table: LanceTable,
        name: String,
        creation: String,
    ) -> Result<Self> {
        Self::scoped_index(table, Operation::OptimizeScoped { name }, creation)
    }

    pub(crate) fn drop_scoped(table: LanceTable, name: String, creation: String) -> Result<Self> {
        Self::scoped_index(table, Operation::DropScoped { name }, creation)
    }

    pub(crate) fn scoped_index(
        table: LanceTable,
        operation: Operation,
        creation: String,
    ) -> Result<Self> {
        let scope = table
            .scan_scope
            .ok_or_else(|| invalid("Expected scoped table"))?;
        let mut index = Self::new(table.snapshot, operation)?;
        index.creation_transaction = Some(creation);
        index.with_index_scope(scope)
    }

    fn require_unscoped(table: &LanceTable) -> Result<()> {
        if table.scan_scope.is_some() {
            return Err(invalid(
                "Scoped Lance storage does not support index administration",
            ));
        }
        Ok(())
    }

    fn for_admin(table: &LanceTable, operation: Operation) -> Result<Self> {
        Self::require_unscoped(table)?;
        Self::new(table.snapshot.clone(), operation)
    }

    fn text_column(snapshot: &Snapshot, name: &str) -> Result<()> {
        let field = snapshot.schema.field_with_name(name)?;
        if !matches!(field.data_type(), DataType::Utf8 | DataType::LargeUtf8) {
            return Err(invalid("FTS column must be a text column"));
        }
        Ok(())
    }
    fn index_name(name: &str) -> Result<()> {
        if name.is_empty() || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return Err(invalid(
                "Index name must contain letters, digits or underscores",
            ));
        }
        Ok(())
    }
    pub fn create(table: &LanceTable, column: String, name: String) -> Result<Self> {
        Self::for_admin(table, Operation::Create { column, name })
    }
    pub fn create_vector(
        table: &LanceTable,
        column: String,
        name: String,
        partitions: usize,
        metric: String,
    ) -> Result<Self> {
        Self::for_admin(
            table,
            Operation::CreateVector {
                column,
                name,
                partitions,
                metric,
            },
        )
    }
    pub fn drop_vector_index(table: &LanceTable, name: String) -> Result<Self> {
        Self::for_admin(table, Operation::DropVector { name })
    }
    pub fn optimize_vector_index(table: &LanceTable, name: String) -> Result<Self> {
        Self::for_admin(table, Operation::OptimizeVector { name })
    }
    pub fn drop_index(table: &LanceTable, name: String) -> Result<Self> {
        Self::for_admin(table, Operation::Drop { name })
    }
    /// Read-only preflight before the frontend records a durable intent.
    /// Execution repeats the check on the pinned dataset.
    pub async fn check_compaction(table: &LanceTable) -> Result<()> {
        Self::require_unscoped(table)?;
        let ds = DatasetBuilder::from_uri(&table.snapshot.uri)
            .with_version(table.snapshot.version)
            .with_storage_options(storage_options())
            .load()
            .await
            .map_err(external)?;
        if ds.manifest().uses_stable_row_ids() {
            return Err(invalid(
                "Compaction with stable row IDs is not yet supported",
            ));
        }
        if ds.manifest().index_section.is_some()
            || !ds.load_indices().await.map_err(external)?.is_empty()
        {
            return Err(invalid(
                "Compaction currently requires a table without indexes",
            ));
        }
        Ok(())
    }
    pub fn compact(table: &LanceTable, target_rows: u64) -> Result<Self> {
        Self::for_admin(table, Operation::Compact { target_rows })
    }
    pub fn rewrite(table: &LanceTable, column: String, target_rows: u64) -> Result<Self> {
        Self::for_admin(
            table,
            Operation::SortedRewrite {
                column,
                target_rows,
            },
        )
    }
    pub(crate) fn write_kind(&self) -> crate::WriteKind {
        if matches!(
            self.operation,
            Operation::Compact { .. } | Operation::SortedRewrite { .. }
        ) {
            crate::WriteKind::Compaction
        } else {
            crate::WriteKind::Index
        }
    }
    pub fn optimize(table: &LanceTable, name: String) -> Result<Self> {
        Self::for_admin(table, Operation::Optimize { name })
    }
    pub(crate) fn is_search(&self) -> bool {
        matches!(self.operation, Operation::Search { .. })
    }

    pub(super) fn supports_read_scope(&self) -> bool {
        self.is_search()
            || matches!(
                self.operation,
                Operation::ListScopedInverted | Operation::ListScopedVector
            )
    }

    pub(crate) fn is_write(&self) -> bool {
        matches!(
            self.operation,
            Operation::Compact { .. }
                | Operation::SortedRewrite { .. }
                | Operation::Create { .. }
                | Operation::CreateScoped { .. }
                | Operation::MaintenanceScoped(_)
                | Operation::OptimizeScoped { .. }
                | Operation::DropScoped { .. }
                | Operation::CreateVector { .. }
                | Operation::Drop { .. }
                | Operation::Optimize { .. }
                | Operation::DropVector { .. }
                | Operation::OptimizeVector { .. }
        )
    }
    pub(crate) fn validate(&self) -> Result<()> {
        Self::new(self.snapshot.clone(), self.operation.clone())?;
        if self.scoped_index_kind().is_some() {
            self.index_intent()?;
            let scope = self
                .scan_scope
                .as_deref()
                .ok_or_else(|| invalid("FTS operation and storage binding do not match"))?;
            self.snapshot.validate_scope(Some(scope))
        } else {
            self.validate_read_scope(self.scan_scope.as_deref())
        }
    }
}
#[async_trait]
impl TableProvider for FtsTable {
    fn schema(&self) -> SchemaRef {
        Arc::new(match &self.operation {
            Operation::Search { .. } => {
                let mut fields = self.snapshot.schema.fields().to_vec();
                fields.push(Arc::new(Field::new("_score", DataType::Float32, true)));
                Schema::new(fields)
            }
            Operation::List
            | Operation::ListScopedInverted
            | Operation::ListVector
            | Operation::ListScopedVector => Schema::new(vec![
                Field::new("index_name", DataType::Utf8, false),
                Field::new("columns", DataType::Utf8, false),
                Field::new("table_version", DataType::UInt64, false),
                Field::new("indexed_rows", DataType::UInt64, false),
                Field::new("unindexed_rows", DataType::UInt64, false),
                Field::new("indexed_fragments", DataType::UInt64, false),
                Field::new("unindexed_fragments", DataType::UInt64, false),
            ]),
            _ => Schema::new(vec![Field::new("count", DataType::UInt64, false)]),
        })
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(FtsExec::new(self.clone(), projection.cloned())?))
    }
}
