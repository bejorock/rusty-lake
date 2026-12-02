#[allow(unused_imports)]
use super::*;
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VectorTable {
    pub(crate) snapshot: Snapshot,
    // The scoped wire variant carries this separately from the stock payload.
    #[serde(skip)]
    pub(crate) scan_scope: Option<String>,
    pub(super) column: String,
    pub(super) query: Vec<f32>,
    #[serde(default)]
    pub(super) embedding: Option<QueryEmbedding>,
    pub(super) k: usize,
    #[serde(default)]
    pub(super) scored_relation: bool,
    #[serde(default)]
    pub(super) native_top_k: Option<usize>,
    #[serde(default)]
    pub(super) sql_bounded_ann: bool,
    pub(super) metric: String,
    #[serde(default)]
    pub(super) nprobes: Option<usize>,
    #[serde(default)]
    pub(super) prefilter: Option<Vec<u8>>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct QueryEmbedding {
    pub(super) profile: rusty_lake_embedding::provider::EmbeddingProfile,
    pub(super) text: String,
}
impl fmt::Debug for QueryEmbedding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueryEmbedding")
            .field("profile", &self.profile)
            .field("text", &"[redacted]")
            .finish()
    }
}
impl VectorTable {
    pub fn exact(
        table: &LanceTable,
        column: String,
        query: Vec<f32>,
        k: usize,
        metric: String,
    ) -> Result<Self> {
        let result = Self {
            snapshot: table.snapshot.clone(),
            scan_scope: table.scan_scope.clone(),
            column,
            query,
            embedding: None,
            k,
            scored_relation: false,
            native_top_k: None,
            sql_bounded_ann: false,
            metric,
            nprobes: None,
            prefilter: None,
        };
        result.validate()?;
        Ok(result)
    }
    pub(crate) fn is_sql_bounded_ann(&self) -> bool {
        self.sql_bounded_ann
    }

    pub(crate) fn is_scored_relation(&self) -> bool {
        self.scored_relation
    }

    pub(crate) fn fuse_native_top_k(&self, k: usize, filter: Option<Expr>) -> Result<Self> {
        use datafusion_proto::bytes::Serializeable;
        let mut result = self.clone();
        result.native_top_k = Some(k);
        result.prefilter = filter
            .map(|expr| expr.to_bytes().map(|bytes| bytes.to_vec()))
            .transpose()?;
        result.validate()?;
        Ok(result)
    }

    pub(crate) fn native_bound(&self) -> Option<usize> {
        self.native_top_k
    }

    pub(crate) fn has_native_top_k(&self) -> bool {
        self.native_top_k.is_some()
    }

    pub(crate) fn source_schema(&self) -> &Schema {
        &self.snapshot.schema
    }

    pub(crate) fn filter_expr(&self) -> Result<Option<Expr>> {
        use datafusion_proto::bytes::Serializeable;
        self.prefilter
            .as_ref()
            .map(|bytes| {
                if bytes.len() > 65_536 {
                    return Err(invalid("Vector filter is too large"));
                }
                let ctx = SessionContext::new();
                let expr = Expr::from_bytes_with_ctx(bytes, &ctx.task_ctx())?;
                validate_filter(&expr, &self.snapshot.schema)?;
                Ok(expr)
            })
            .transpose()
    }
    pub(crate) fn validate(&self) -> Result<()> {
        self.snapshot.validate()?;
        if let Some(scope) = &self.scan_scope {
            crate::storage::validate_scan_scope(scope)?;
        }
        self.filter_expr()?;
        if self.nprobes.is_some_and(|n| !(1..=65_536).contains(&n)) {
            return Err(invalid("ANN nprobes must be from 1 to 65536"));
        }
        let field = self.snapshot.schema.field_with_name(&self.column)?;
        let dimension = match field.data_type() {
            DataType::FixedSizeList(item, size)
                if item.data_type() == &DataType::Float32 && *size > 0 =>
            {
                *size as usize
            }
            _ => {
                return Err(invalid(
                    "Vector search requires a FixedSizeList<Float32, D> column",
                ))
            }
        };
        if let Some(embedding) = &self.embedding {
            embedding
                .profile
                .validate()
                .map_err(|_| invalid("Invalid query embedding profile"))?;
            rusty_lake_embedding::validate_text(&embedding.text)?;
            if !self.query.is_empty() || embedding.profile.dimensions != dimension {
                return Err(invalid("Query embedding profile dimensions must match the vector column; a literal vector and embedding cannot be combined"));
            }
        } else if self.query.len() != dimension || self.query.iter().any(|v| !v.is_finite()) {
            return Err(invalid("Query vector must match the column dimension and contain only finite Float32 values"));
        }
        if self.sql_bounded_ann {
            if self.scored_relation
                || self.k != 0
                || self.nprobes.is_none()
                || self
                    .native_top_k
                    .is_some_and(|k| !(1..=10_000).contains(&k))
                || (self.prefilter.is_some() && self.native_top_k.is_none())
            {
                return Err(invalid("Invalid SQL-bounded ANN settings"));
            }
        } else if self.scored_relation {
            if self.k != 0
                || self.nprobes.is_some()
                || (self.prefilter.is_some() && self.native_top_k.is_none())
                || self
                    .native_top_k
                    .is_some_and(|k| !(1..=10_000).contains(&k))
            {
                return Err(invalid("Exact vector relations cannot contain internal top-k, ANN or prefilter settings"));
            }
        } else if self.native_top_k.is_some() || !(1..=10_000).contains(&self.k) {
            return Err(invalid("Vector k must be an integer from 1 to 10000"));
        }
        if !matches!(self.metric.as_str(), "l2" | "cosine" | "dot") {
            return Err(invalid("Vector metric must be l2, cosine or dot"));
        }
        if self.embedding.is_none()
            && self.metric == "cosine"
            && self.query.iter().all(|v| *v == 0.0)
        {
            return Err(invalid("Cosine query vector must have nonzero norm"));
        }
        if self
            .snapshot
            .schema
            .fields()
            .iter()
            .any(|f| f.name() == "_distance")
        {
            return Err(invalid(
                "Vector search requires a table without an _distance column",
            ));
        }
        Ok(())
    }
}
